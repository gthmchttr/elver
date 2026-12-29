//! Avro as the tests read and write it, with the library and without any code of the connector.

// Each test program uses its own part of this.
#![allow(dead_code)]

use apache_avro::types::Value;
use apache_avro::{Reader, Schema, Writer};
use elver_sdk::protocol::{ColumnType, Error, Field, Result};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::files::Format;
use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;

fn fatal(e: impl std::fmt::Display) -> Error {
    Error::fatal(e.to_string())
}

fn plain_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn avro_name(name: &str) -> String {
    if plain_name(name) {
        return name.to_string();
    }
    let mut escaped = String::new();
    for c in name.chars() {
        if c.is_ascii_alphanumeric() || c == '_' {
            escaped.push(c);
        } else {
            escaped += &format!("_x{:x}_", c as u32);
        }
    }
    if !escaped.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_') {
        escaped.insert(0, '_');
    }
    escaped
}

fn type_of(field: &Field) -> serde_json::Value {
    use ColumnType::*;
    let one = match &field.ty {
        Bool => serde_json::json!("boolean"),
        Int16 | Int32 => serde_json::json!("int"),
        Int64 => serde_json::json!("long"),
        Float32 => serde_json::json!("float"),
        Float64 => serde_json::json!("double"),
        Decimal { precision, scale } => serde_json::json!({
            "type": "bytes", "logicalType": "decimal", "precision": precision, "scale": scale,
        }),
        NumericText | Text | Json => serde_json::json!("string"),
        Binary => serde_json::json!("bytes"),
        Date => serde_json::json!({"type": "int", "logicalType": "date"}),
        Time => serde_json::json!({"type": "long", "logicalType": "time-micros"}),
        Timestamp { utc: true } => {
            serde_json::json!({"type": "long", "logicalType": "timestamp-micros"})
        }
        Timestamp { utc: false } => {
            serde_json::json!({"type": "long", "logicalType": "local-timestamp-micros"})
        }
        Uuid => serde_json::json!({"type": "string", "logicalType": "uuid"}),
    };
    if field.nullable {
        serde_json::json!(["null", one])
    } else {
        one
    }
}

pub fn schema_of(table: &TableDef) -> Result<(String, Schema)> {
    let fields: Vec<_> = table
        .schema
        .fields
        .iter()
        .map(|field| {
            let mut one = serde_json::Map::new();
            one.insert("name".into(), avro_name(&field.name).into());
            one.insert("type".into(), type_of(field));
            if field.nullable {
                one.insert("default".into(), serde_json::Value::Null);
            }
            if !plain_name(&field.name) {
                one.insert("elver.name".into(), field.name.clone().into());
            }
            match field.ty {
                ColumnType::Json => {
                    one.insert("elver.type".into(), "json".into());
                }
                ColumnType::NumericText => {
                    one.insert("elver.type".into(), "numeric".into());
                }
                ColumnType::Int16 => {
                    one.insert("elver.type".into(), "smallint".into());
                }
                _ => {}
            }
            serde_json::Value::Object(one)
        })
        .collect();
    let text = serde_json::json!({
        "type": "record", "name": "row", "namespace": "elver", "fields": fields,
    })
    .to_string();
    let schema = Schema::parse_str(&text).map_err(fatal)?;
    Ok((text, schema))
}

fn value_of(field: &Field, cell: &Cell) -> Result<Value> {
    if matches!(cell, Cell::Null) {
        return Ok(if field.nullable {
            Value::Union(0, Box::new(Value::Null))
        } else {
            Value::Null
        });
    }
    let value = match (&field.ty, cell) {
        (ColumnType::Bool, Cell::Bool(v)) => Value::Boolean(*v),
        (ColumnType::Int16 | ColumnType::Int32, Cell::Int(v)) => {
            Value::Int(i32::try_from(*v).map_err(fatal)?)
        }
        (ColumnType::Int64, Cell::Int(v)) => Value::Long(*v),
        (ColumnType::Float32, Cell::Float(v)) => Value::Float(f64::from_bits(*v) as f32),
        (ColumnType::Float64, Cell::Float(v)) => Value::Double(f64::from_bits(*v)),
        (ColumnType::Decimal { .. }, Cell::Decimal(v)) => {
            let unscaled: i128 = v.parse().map_err(fatal)?;
            let bytes = unscaled.to_be_bytes();
            let mut start = 0;
            while start + 1 < bytes.len()
                && bytes[start] == if unscaled < 0 { 0xff } else { 0 }
                && (bytes[start + 1] & 0x80 != 0) == (unscaled < 0)
            {
                start += 1;
            }
            Value::Decimal(apache_avro::Decimal::new(&bytes[start..]).map_err(fatal)?)
        }
        (ColumnType::NumericText | ColumnType::Text | ColumnType::Json, Cell::Text(v)) => {
            Value::String(v.clone())
        }
        (ColumnType::Binary, Cell::Bytes(v)) => Value::Bytes(v.clone()),
        (ColumnType::Date, Cell::Int(v)) => Value::Date(i32::try_from(*v).map_err(fatal)?),
        (ColumnType::Time, Cell::Int(v)) => Value::TimeMicros(*v),
        (ColumnType::Timestamp { utc: true }, Cell::Int(v)) => Value::TimestampMicros(*v),
        (ColumnType::Timestamp { utc: false }, Cell::Int(v)) => Value::LocalTimestampMicros(*v),
        (ColumnType::Uuid, Cell::Bytes(v)) => {
            let bytes: [u8; 16] = v.as_slice().try_into().map_err(fatal)?;
            Value::Uuid(apache_avro::Uuid::from_bytes(bytes))
        }
        _ => return Err(fatal(format!("bad value for column {:?}", field.name))),
    };
    Ok(if field.nullable { Value::Union(1, Box::new(value)) } else { value })
}

/// A file of these rows, with this many rows in each block, as other programs write it.
pub fn encode_rows(table: &TableDef, rows: &[Row], block: usize) -> Result<Vec<u8>> {
    let (_, schema) = schema_of(table)?;
    let mut writer = Writer::builder()
        .schema(&schema)
        .writer(vec![])
        .block_size(64 << 20)
        .build()
        .map_err(fatal)?;
    for (i, row) in rows.iter().enumerate() {
        let fields = table
            .schema
            .fields
            .iter()
            .zip(row)
            .map(|(field, cell)| Ok((avro_name(&field.name), value_of(field, cell)?)))
            .collect::<Result<Vec<_>>>()?;
        writer.append_value_ref(&Value::Record(fields)).map_err(fatal)?;
        if (i + 1) % block.max(1) == 0 {
            writer.flush().map_err(fatal)?;
        }
    }
    writer.flush().map_err(fatal)?;
    writer.into_inner().map_err(fatal)
}

fn scale_of(schema: &Schema) -> Option<i32> {
    match schema {
        Schema::Decimal(d) => Some(d.scale as i32),
        Schema::Union(union) => union.variants().iter().find_map(scale_of),
        _ => None,
    }
}

fn cell_of(field: &Field, value: &Value, file_scale: Option<i32>) -> Result<Cell> {
    Ok(match value {
        Value::Null => Cell::Null,
        Value::Union(_, inner) => return cell_of(field, inner, file_scale),
        Value::Boolean(v) => Cell::Bool(*v),
        Value::Int(v) => Cell::Int(i64::from(*v)),
        Value::Long(v) => Cell::Int(*v),
        Value::Float(v) => Cell::float(f64::from(*v)),
        Value::Double(v) => Cell::float(*v),
        Value::Decimal(d) => {
            let bytes: Vec<u8> = Vec::try_from(d).map_err(fatal)?;
            let mut unscaled: i128 = if bytes[0] & 0x80 == 0 { 0 } else { -1 };
            for byte in &bytes {
                unscaled = (unscaled << 8) | i128::from(*byte);
            }
            let shift = match (&field.ty, file_scale) {
                (ColumnType::Decimal { scale, .. }, Some(from)) => i32::from(*scale) - from,
                _ => 0,
            };
            let unscaled = if shift >= 0 {
                unscaled * 10i128.pow(shift as u32)
            } else {
                unscaled / 10i128.pow((-shift) as u32)
            };
            Cell::decimal(unscaled)
        }
        Value::String(v) => Cell::Text(v.clone()),
        Value::Bytes(v) => Cell::Bytes(v.clone()),
        Value::Fixed(_, v) => Cell::Bytes(v.clone()),
        Value::Enum(_, symbol) => Cell::Text(symbol.clone()),
        Value::Date(v) => Cell::Int(i64::from(*v)),
        Value::TimeMillis(v) => Cell::Int(i64::from(*v) * 1_000),
        Value::TimeMicros(v) => Cell::Int(*v),
        Value::TimestampMillis(v) | Value::LocalTimestampMillis(v) => Cell::Int(v * 1_000),
        Value::TimestampMicros(v) | Value::LocalTimestampMicros(v) => Cell::Int(*v),
        Value::Uuid(v) => Cell::Bytes(v.as_bytes().to_vec()),
        other => return Err(fatal(format!("column {:?}: unexpected value {other:?}", field.name))),
    })
}

/// The rows of several files, as cells of `table`. A column that a file lacks is null there, but
/// some file must have it, and none may have others.
pub fn read_files(table: &TableDef, files: &[PathBuf]) -> Result<Vec<Row>> {
    let (mut rows, mut seen) = (vec![], HashSet::new());
    for path in files {
        let at = |e: Error| e.context(path.display());
        let file = fs::File::open(path)?;
        let reader = Reader::new(file).map_err(|e| at(fatal(e)))?;
        let Schema::Record(record) = reader.writer_schema() else {
            return Err(at(fatal("not a record")));
        };
        let names: Vec<String> = record
            .fields
            .iter()
            .map(|field| {
                field
                    .custom_attributes
                    .get("elver.name")
                    .and_then(|v| match v {
                        serde_json::Value::String(name) => Some(name.clone()),
                        _ => None,
                    })
                    .unwrap_or_else(|| field.name.clone())
            })
            .collect();
        for name in &names {
            if table.column(name).is_none() {
                return Err(at(fatal(format!("unexpected column {name:?}"))));
            }
            seen.insert(name.clone());
        }
        let scales: Vec<Option<i32>> = record.fields.iter().map(|f| scale_of(&f.schema)).collect();
        for value in reader {
            let value = value.map_err(|e| at(fatal(e)))?;
            let Value::Record(values) = &value else {
                return Err(at(fatal("not a record")));
            };
            let mut row = vec![Cell::Null; table.schema.fields.len()];
            for (at_field, ((_, value), name)) in values.iter().zip(&names).enumerate() {
                let i = table.column(name).expect("checked above");
                let scale = scales[at_field];
                row[i] = cell_of(&table.schema.fields[i], value, scale).map_err(at)?;
            }
            rows.push(row);
        }
    }
    match table.schema.fields.iter().find(|f| !files.is_empty() && !seen.contains(&f.name)) {
        Some(f) => Err(fatal(format!("column {:?} is missing", f.name))),
        None => Ok(rows),
    }
}

/// Files with this many rows in each block, which also is how many a file of the sink gets.
#[derive(Clone)]
pub struct Avro {
    pub block: usize,
}

impl Format for Avro {
    fn extension(&self) -> &'static str {
        "avro"
    }
    fn encode(&self, table: &TableDef, rows: &[Row]) -> Result<Vec<u8>> {
        encode_rows(table, rows, self.block)
    }
    fn read(&self, table: &TableDef, files: &[PathBuf]) -> Result<Vec<Row>> {
        read_files(table, files)
    }
    fn corrupt(&self, table: &TableDef) -> Result<Vec<u8>> {
        // A file has types, so a value can only be wrong in a way they do not say: a key of null.
        let mut loose = table.clone();
        loose.schema.fields.iter_mut().for_each(|f| f.nullable = true);
        self.encode(&loose, &[vec![Cell::Null; table.schema.fields.len()]])
    }
    fn sink_settings(&self) -> serde_json::Value {
        serde_json::json!({"block_rows": self.block, "max_file_rows": self.block})
    }
}
