//! Lists, structs and maps as JSON text.

use super::convert::{column_type, convert, Converted};
use super::Nanoseconds;
use crate::write::{Cells, Target};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::compute::cast;
use elver_sdk::arrow::datatypes::*;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::convert::to_arrow;
use elver_sdk::protocol::{ColumnType, Field as Column, Schema as Columns};
use elver_sdk::{Error, Result};
use std::collections::HashMap;
use std::sync::Arc;

enum Value {
    /// One column, in the lane's form, so that values look as they do everywhere in Elver.
    Plain {
        batch: RecordBatch,
        target: Target,
        bad: HashMap<usize, &'static str>,
    },
    List {
        array: LargeListArray,
        items: Box<Value>,
    },
    Struct {
        array: StructArray,
        fields: Vec<(Vec<u8>, Value)>,
    },
    Map {
        array: MapArray,
        keys: Box<Value>,
        values: Box<Value>,
    },
}

fn failed(e: impl std::fmt::Display) -> Error {
    Error::fatal(e.to_string())
}

fn quoted(text: &str) -> Result<Vec<u8>> {
    serde_json::to_vec(text).map_err(failed)
}

impl Value {
    fn new(array: &ArrayRef, field: &Field, nanoseconds: Nanoseconds) -> Result<Self> {
        let of = |a: &ArrayRef, f: &Field| Self::new(a, f, nanoseconds).map(Box::new);
        Ok(match array.data_type() {
            DataType::List(item)
            | DataType::LargeList(item)
            | DataType::ListView(item)
            | DataType::LargeListView(item)
            | DataType::FixedSizeList(item, _) => {
                let list = cast(array, &DataType::LargeList(item.clone())).map_err(failed)?;
                let list = list.as_list::<i64>().clone();
                Self::List { items: of(list.values(), item)?, array: list }
            }
            DataType::Struct(names) => {
                let array = array.as_struct().clone();
                let fields = names.iter().zip(array.columns());
                let fields = fields
                    .map(|(f, a)| Ok((quoted(f.name())?, Self::new(a, f, nanoseconds)?)))
                    .collect::<Result<_>>()?;
                Self::Struct { array, fields }
            }
            DataType::Map(..) => {
                let array = array.as_map().clone();
                let (key, value) = array.entries_fields();
                let (keys, values) = (of(array.keys(), key)?, of(array.values(), value)?);
                Self::Map { array, keys, values }
            }
            _ => {
                let ty = column_type(field, nanoseconds)?;
                let fields = vec![Column::new(field.name(), ty.clone(), true)];
                let schema = to_arrow(&Columns { fields });
                let Converted { array, bad } =
                    convert(array, field, schema.field(0).data_type(), nanoseconds)?;
                let batch = RecordBatch::try_new(schema, vec![array]).map_err(failed)?;
                let target = Target { from: Some(0), ty };
                Self::Plain { batch, target, bad: bad.into_iter().collect() }
            }
        })
    }

    /// Appends one value, or says why JSON cannot have it.
    fn write(&self, i: usize, out: &mut Vec<u8>) -> Result<Option<&'static str>> {
        match self {
            Self::Plain { batch, target, bad } => {
                if let Some(why) = bad.get(&i) {
                    return Ok(Some(why));
                }
                let cells = Cells::of(target, batch);
                if cells.is_null(i) {
                    out.extend(b"null");
                    return Ok(None);
                }
                let infinite = match &cells {
                    Cells::Float32(a) => !a.value(i).is_finite(),
                    Cells::Float64(a) => !a.value(i).is_finite(),
                    _ => false,
                };
                if infinite {
                    return Ok(Some("NaN or infinity inside a list or struct, which JSON lacks"));
                }
                use ColumnType::*;
                match (&target.ty, &cells) {
                    (Text, Cells::Text(a)) => out.extend(quoted(a.value(i))?),
                    (Json, Cells::Text(a)) if a.value(i).trim().is_empty() => out.extend(b"null"),
                    (Bool | Int16 | Int32 | Int64 | Float32 | Float64, _)
                    | (Decimal { .. } | NumericText | Json, _) => cells.show(i, b'T', out)?,
                    _ => {
                        out.push(b'"');
                        // Bytes are shown as `\x` and hex, and JSON escapes a backslash.
                        if matches!(cells, Cells::Binary(_)) {
                            out.push(b'\\');
                        }
                        cells.show(i, b'T', out)?;
                        out.push(b'"');
                    }
                }
            }
            Self::List { array, .. } if array.is_null(i) => out.extend(b"null"),
            Self::List { array, items } => {
                out.push(b'[');
                let range =
                    array.value_offsets()[i] as usize..array.value_offsets()[i + 1] as usize;
                for item in range.clone() {
                    if item > range.start {
                        out.push(b',');
                    }
                    if let Some(why) = items.write(item, out)? {
                        return Ok(Some(why));
                    }
                }
                out.push(b']');
            }
            Self::Struct { array, .. } if array.is_null(i) => out.extend(b"null"),
            Self::Struct { fields, .. } => {
                out.push(b'{');
                for (n, (name, value)) in fields.iter().enumerate() {
                    if n > 0 {
                        out.push(b',');
                    }
                    out.extend(name);
                    out.push(b':');
                    if let Some(why) = value.write(i, out)? {
                        return Ok(Some(why));
                    }
                }
                out.push(b'}');
            }
            Self::Map { array, .. } if array.is_null(i) => out.extend(b"null"),
            Self::Map { array, keys, values } => {
                out.push(b'{');
                let range =
                    array.value_offsets()[i] as usize..array.value_offsets()[i + 1] as usize;
                for entry in range.clone() {
                    if entry > range.start {
                        out.push(b',');
                    }
                    let start = out.len();
                    if let Some(why) = keys.write(entry, out)? {
                        return Ok(Some(why));
                    }
                    // Names are text in JSON.
                    if out.get(start) != Some(&b'"') {
                        let name = String::from_utf8_lossy(&out[start..]).into_owned();
                        out.truncate(start);
                        out.extend(quoted(&name)?);
                    }
                    out.push(b':');
                    if let Some(why) = values.write(entry, out)? {
                        return Ok(Some(why));
                    }
                }
                out.push(b'}');
            }
        }
        Ok(None)
    }
}

pub fn to_json(array: &ArrayRef, field: &Field, nanoseconds: Nanoseconds) -> Result<Converted> {
    let value = Value::new(array, field, nanoseconds)?;
    let (mut out, mut text, mut bad) = (StringBuilder::new(), vec![], vec![]);
    for i in 0..array.len() {
        if array.is_null(i) {
            out.append_null();
            continue;
        }
        text.clear();
        match value.write(i, &mut text)? {
            None => out.append_value(std::str::from_utf8(&text).map_err(failed)?),
            Some(why) => {
                bad.push((i, why));
                out.append_null();
            }
        }
    }
    Ok(Converted { array: Arc::new(out.finish()), bad })
}
