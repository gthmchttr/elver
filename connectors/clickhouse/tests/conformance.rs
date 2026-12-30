//! The whole conformance suite, with the server prepared and read by another client.

mod support;

use elver_sdk::protocol::{ColumnType as T, Error, Field, Result, Role};
use elver_testkit::conformance::{self, Change, Harness, Options, Sandbox, Staged};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::text;
use std::path::Path;
use std::process::Command;
use support::{literal, quote, Database, PROGRAM};

const DAY: i64 = 86_400_000_000;
/// 1900-01-01 to 2299-12-31, in days since 1970: what Date32 and DateTime64 hold.
const DAYS: std::ops::RangeInclusive<i64> = -25_567..=120_529;

struct System;

impl Harness for System {
    fn command(&self) -> Command {
        Command::new(PROGRAM)
    }
    fn sandbox(&self, _: &Path) -> Result<Box<dyn Sandbox>> {
        Ok(Box::new(Sandboxed(Database::new())))
    }
    fn cannot_hold(&self, _: Role, ty: &T, value: &Cell) -> Option<String> {
        let years = || Some("ClickHouse holds dates and timestamps from 1900 to 2299".into());
        match (ty, value) {
            (T::Date, Cell::Int(days)) if !DAYS.contains(days) => years(),
            (T::Timestamp { .. }, Cell::Int(v)) if !DAYS.contains(&v.div_euclid(DAY)) => years(),
            _ => None,
        }
    }
}

/// What the column of each type is called, as the connector creates it.
fn name(ty: &T) -> String {
    match ty {
        T::Bool => "Bool".into(),
        T::Int16 => "Int16".into(),
        T::Int32 => "Int32".into(),
        T::Int64 => "Int64".into(),
        T::Float32 => "Float32".into(),
        T::Float64 => "Float64".into(),
        T::Decimal { precision, scale } => format!("Decimal({precision}, {scale})"),
        T::NumericText => "String COMMENT 'elver:numeric'".into(),
        T::Text => "String".into(),
        T::Binary => "String COMMENT 'elver:binary'".into(),
        T::Date => "Date32".into(),
        T::Time => "Time64(6)".into(),
        T::Timestamp { utc: true } => "DateTime64(6, 'UTC')".into(),
        T::Timestamp { utc: false } => "DateTime64(6)".into(),
        T::Uuid => "UUID".into(),
        T::Json => "String COMMENT 'elver:json'".into(),
    }
}

fn definition(field: &Field) -> String {
    let named = name(&field.ty);
    let (base, comment) = match named.split_once(" COMMENT") {
        Some((base, comment)) => (base.to_string(), format!(" COMMENT{comment}")),
        None => (named, String::new()),
    };
    let base = if field.nullable { format!("Nullable({base})") } else { base };
    format!("{} {base}{comment}", quote(&field.name))
}

fn literal_of(ty: &T, cell: &Cell) -> String {
    match cell {
        Cell::Null => "NULL".into(),
        Cell::Bool(v) => v.to_string(),
        Cell::Int(v) => match ty {
            T::Date => format!("CAST({v} AS Date32)"),
            T::Time => {
                let (seconds, micros) = (v.div_euclid(1_000_000), v.rem_euclid(1_000_000));
                let (hours, minutes) = (seconds / 3600, seconds / 60 % 60);
                format!(
                    "CAST('{hours:02}:{minutes:02}:{:02}.{micros:06}' AS Time64(6))",
                    seconds % 60
                )
            }
            T::Timestamp { .. } => format!("fromUnixTimestamp64Micro({v})"),
            _ => v.to_string(),
        },
        Cell::Float(bits) => {
            let v = f64::from_bits(*bits);
            if v.is_nan() {
                "CAST('nan' AS Float64)".into()
            } else if v.is_infinite() {
                format!("CAST('{}inf' AS Float64)", if v < 0.0 { "-" } else { "" })
            } else {
                format!("{v:e}")
            }
        }
        Cell::Decimal(v) => match ty {
            T::Decimal { scale, .. } => text::decimal(v, *scale),
            _ => v.clone(),
        },
        Cell::Text(v) => literal(v),
        Cell::Bytes(v) if *ty == T::Uuid => {
            let hex = text::hex(v);
            let part = |from: usize, to: usize| &hex[from..to];
            format!(
                "'{}-{}-{}-{}-{}'",
                part(0, 8),
                part(8, 12),
                part(12, 16),
                part(16, 20),
                part(20, 32)
            )
        }
        Cell::Bytes(v) => format!("unhex('{}')", text::hex(v)),
    }
}

fn insert(db: &Database, table: &TableDef, rows: &[Row]) {
    for rows in rows.chunks(500) {
        let row = |row: &Row| {
            let values = table.schema.fields.iter().zip(row).map(|(f, c)| literal_of(&f.ty, c));
            format!("({})", values.collect::<Vec<_>>().join(", "))
        };
        let rows: Vec<_> = rows.iter().map(row).collect();
        db.run(&format!("INSERT INTO {} VALUES {}", quote(&table.name), rows.join(", ")));
    }
}

fn matches(table: &TableDef, row: &Row) -> String {
    table
        .key
        .iter()
        .map(|key| {
            let i = table.column(key).expect("a key column");
            format!("{} = {}", quote(key), literal_of(&table.schema.fields[i].ty, &row[i]))
        })
        .collect::<Vec<_>>()
        .join(" AND ")
}

struct Sandboxed(Database);

impl Sandbox for Sandboxed {
    fn source_settings(&self) -> serde_json::Value {
        self.0.settings()
    }
    fn sink_settings(&self) -> serde_json::Value {
        self.0.settings()
    }

    fn seed(&self, table: &TableDef, rows: &[Row]) -> Result<()> {
        let definitions = table.schema.fields.iter().map(definition).collect::<Vec<_>>().join(", ");
        let order = if table.key.is_empty() {
            "tuple()".to_string()
        } else {
            format!("({})", table.key.iter().map(|k| quote(k)).collect::<Vec<_>>().join(", "))
        };
        // Only this engine makes the sorting key a key, but it is not read part by part.
        let engine = if table.name == "listed" { "ReplacingMergeTree" } else { "MergeTree" };
        self.0.run(&format!(
            "CREATE TABLE {} ({definitions}) ENGINE = {engine} ORDER BY {order}",
            quote(&table.name)
        ));
        // The one that is read while the connector is killed.
        if table.name == "victim" {
            // A part that goes while it is read ends the read. The runner then tries again, and the
            // suite does not.
            self.0.run(&format!("SYSTEM STOP MERGES {}", quote(&table.name)));
        }
        insert(&self.0, table, rows);
        Ok(())
    }

    fn apply(&self, table: &TableDef, changes: &[Change]) -> Result<()> {
        for change in changes {
            match change {
                Change::Insert(row) => insert(&self.0, table, std::slice::from_ref(row)),
                Change::Delete(row) => {
                    self.0.run(&format!(
                        "DELETE FROM {} WHERE {}",
                        quote(&table.name),
                        matches(table, row)
                    ));
                }
                Change::Update(row) | Change::Rekey { to: row, .. } => {
                    // ClickHouse cannot update a sorting-key column at all.
                    let from = match change {
                        Change::Rekey { from, .. } => from,
                        _ => row,
                    };
                    self.0.run(&format!(
                        "DELETE FROM {} WHERE {}",
                        quote(&table.name),
                        matches(table, from)
                    ));
                    insert(&self.0, table, std::slice::from_ref(row));
                }
            }
        }
        Ok(())
    }

    fn read_target(&self, table: &TableDef) -> Result<Option<Vec<Row>>> {
        // A replace may change the table between the two looks at it, so look again.
        for _ in 0..20 {
            let columns = self.0.rows(&format!(
                "SELECT name, type, comment FROM system.columns \
                 WHERE database = {} AND table = {} ORDER BY position",
                literal(&self.0.name),
                literal(&table.name)
            ));
            if columns.is_empty() {
                return Ok(None);
            }
            let found: Vec<(String, String, String)> = columns
                .into_iter()
                .map(|row| {
                    let cell = |i: usize| row.get(i).cloned().flatten().unwrap_or_default();
                    (cell(0), cell(1), cell(2))
                })
                .collect();
            if found.len() != table.schema.fields.len() {
                return Err(Error::fatal(format!("the target has other columns: {found:?}")));
            }
            for field in &table.schema.fields {
                let Some((name, ty, comment)) = found.iter().find(|(n, _, _)| n == &field.name)
                else {
                    return Err(Error::fatal(format!("the target has no column {:?}", field.name)));
                };
                let expected = definition(field);
                let actual = format!(
                    "{} {ty}{}",
                    quote(name),
                    if comment.is_empty() {
                        String::new()
                    } else {
                        format!(" COMMENT '{comment}'")
                    }
                );
                if name != &field.name || actual != expected {
                    return Err(Error::fatal(format!(
                        "column {:?} is {actual:?}, not {expected:?}",
                        field.name
                    )));
                }
            }
            let select: Vec<String> = table.schema.fields.iter().map(shown).collect();
            let rows = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                self.0.rows(&format!("SELECT {} FROM {}", select.join(", "), quote(&table.name)))
            }));
            match rows {
                Ok(rows) => {
                    let row = |row: Vec<Option<String>>| {
                        table
                            .schema
                            .fields
                            .iter()
                            .zip(row)
                            .map(|(f, v)| cell(&f.ty, v))
                            .collect::<Row>()
                    };
                    return Ok(Some(rows.into_iter().map(row).collect()));
                }
                Err(e) => {
                    if let Some(message) = e.downcast_ref::<String>() {
                        eprintln!("read_target retry: {message}");
                    }
                    continue;
                }
            }
        }
        Err(Error::fatal("the target kept changing while it was read"))
    }

    fn keeps_old_content(&self) -> bool {
        // Parts are named at open; if one goes away the read fails and is retried.
        false
    }

    fn corrupt(&self, table: &TableDef) -> Result<Staged> {
        // Text that is not UTF-8, in the text column the suite seeds.
        let column = table
            .schema
            .fields
            .iter()
            .find(|f| f.ty == T::Text)
            .map(|f| f.name.clone())
            .unwrap_or_else(|| "v".into());
        let id = table.key.first().cloned().unwrap_or_else(|| "id".into());
        self.0.run(&format!(
            "INSERT INTO {} ({}, {}) VALUES (424242, unhex('fffe'))",
            quote(&table.name),
            quote(&id),
            quote(&column)
        ));
        Ok(Staged::Done)
    }

    fn lose_position(&self, _: &TableDef) -> Result<Staged> {
        Err(Error::fatal("there are no positions"))
    }
}

/// A column as text that `cell` reads back exactly.
fn shown(field: &Field) -> String {
    let name = quote(&field.name);
    match &field.ty {
        T::Binary | T::Uuid => format!("hex({name})"),
        T::Date => format!("toInt32({name})"),
        T::Time => format!("toUnixTimestamp64Micro(CAST({name} AS Nullable(DateTime64(6))))"),
        T::Timestamp { .. } => format!("toUnixTimestamp64Micro({name})"),
        T::Bool => format!("toUInt8({name})"),
        _ => format!("toString({name})"),
    }
}

fn cell(ty: &T, value: Option<String>) -> Cell {
    let Some(value) = value else { return Cell::Null };
    match ty {
        T::Bool => Cell::Bool(value == "1" || value == "true"),
        T::Float32 => Cell::float(f64::from(value.parse::<f32>().unwrap_or(f32::NAN))),
        T::Float64 => Cell::float(value.parse().unwrap_or(f64::NAN)),
        T::Decimal { scale, .. } => Cell::Decimal(unscaled(&value, *scale)),
        T::Text | T::NumericText | T::Json => Cell::Text(value),
        T::Binary | T::Uuid => Cell::Bytes(unhex(&value)),
        T::Time => Cell::Int(value.parse::<i64>().unwrap_or(0).rem_euclid(DAY)),
        _ => Cell::Int(value.parse().unwrap_or(0)),
    }
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap_or(0))
        .collect()
}

#[test]
fn conformance() {
    conformance::run(&System, &Options::default()).assert();
}

/// A decimal as text, as the unscaled integer the suite compares.
fn unscaled(value: &str, scale: i8) -> String {
    let (sign, value) = match value.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", value),
    };
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    let mut digits = format!("{whole}{fraction:0<width$}", width = scale.max(0) as usize);
    if scale < 0 {
        digits.truncate(digits.len().saturating_sub((-scale) as usize));
    }
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        "0".into()
    } else {
        format!("{sign}{digits}")
    }
}
