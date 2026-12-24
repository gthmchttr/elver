//! Rows as plain values, so the suite can say exactly what it expects, and their Arrow form.

use elver_protocol::{ColumnType, Error, Field, Result, Schema};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::datatypes::*;
use elver_sdk::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::sync::Arc;

/// One value. The column's type says what it means: dates, times and timestamps are `Int` (days or
/// microseconds), decimals are their unscaled integer, UUIDs are 16 `Bytes`, JSON is `Text`.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Cell {
    Null,
    Bool(bool),
    Int(i64),
    /// The bits of an `f64`, so that values compare exactly. Make with [`Cell::float`].
    Float(u64),
    Decimal(String),
    Text(String),
    Bytes(#[serde(with = "hex")] Vec<u8>),
}

mod hex {
    use serde::{de::Error, Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        let digits = bytes.iter().flat_map(|b| [b >> 4, b & 15]);
        s.serialize_str(&digits.map(|n| DIGITS[n as usize] as char).collect::<String>())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let text = String::deserialize(d)?;
        let byte = |i| u8::from_str_radix(text.get(i..i + 2).unwrap_or("?"), 16);
        (0..text.len()).step_by(2).map(|i| byte(i).map_err(D::Error::custom)).collect()
    }
}

impl std::fmt::Debug for Cell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let cut = |s: String| match s.char_indices().nth(60) {
            Some((at, _)) => format!("{}...({} bytes)", &s[..at], s.len()),
            None => s,
        };
        match self {
            Self::Null => f.write_str("null"),
            Self::Bool(v) => write!(f, "{v}"),
            Self::Int(v) => write!(f, "{v}"),
            Self::Float(bits) => write!(f, "{:?}", f64::from_bits(*bits)),
            Self::Decimal(v) => write!(f, "dec:{v}"),
            Self::Text(v) => f.write_str(&cut(format!("{v:?}"))),
            Self::Bytes(v) => f.write_str(&cut(format!("bytes:{v:?}"))),
        }
    }
}

impl Cell {
    /// All NaNs are the same value.
    pub fn float(v: f64) -> Self {
        Self::Float(if v.is_nan() { f64::NAN } else { v }.to_bits())
    }
    pub fn text(v: impl Into<String>) -> Self {
        Self::Text(v.into())
    }
    pub fn decimal(unscaled: i128) -> Self {
        Self::Decimal(unscaled.to_string())
    }

    /// Order of two values of one column, nulls first.
    pub fn order(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Float(a), Self::Float(b)) => f64::from_bits(*a).total_cmp(&f64::from_bits(*b)),
            (Self::Decimal(a), Self::Decimal(b)) => {
                let n = |s: &str| s.parse::<i128>().unwrap_or_default();
                n(a).cmp(&n(b))
            }
            _ => self.cmp(other),
        }
    }

    /// Equal values may be written differently: JSON is compared by meaning.
    pub(crate) fn canonical(&self, ty: &ColumnType) -> Self {
        match (self, ty) {
            (Self::Text(t), ColumnType::Json) => {
                match serde_json::from_str::<serde_json::Value>(t) {
                    Ok(v) => Self::Text(v.to_string()),
                    Err(_) => self.clone(),
                }
            }
            _ => self.clone(),
        }
    }
}

pub type Row = Vec<Cell>;

/// A table as the suite sees it, on either side.
#[derive(Debug, Clone)]
pub struct TableDef {
    pub name: String,
    pub schema: Schema,
    /// Column names. Empty for a table without a key.
    pub key: Vec<String>,
}

impl TableDef {
    /// Every column outside the key is nullable.
    pub fn new(name: &str, columns: &[(&str, ColumnType)], key: &[&str]) -> Self {
        let field = |(n, t): &(&str, ColumnType)| Field::new(*n, t.clone(), !key.contains(n));
        Self {
            name: name.into(),
            schema: Schema { fields: columns.iter().map(field).collect() },
            key: key.iter().map(|k| k.to_string()).collect(),
        }
    }
    pub fn column(&self, name: &str) -> Option<usize> {
        self.schema.fields.iter().position(|f| f.name == name)
    }
    pub fn key_of(&self, row: &Row) -> Row {
        self.key.iter().filter_map(|k| self.column(k)).map(|i| row[i].clone()).collect()
    }
}

/// Builds one batch in `schema`, which is the lane schema for change lanes.
pub fn to_batch(schema: &Schema, rows: &[Row]) -> Result<RecordBatch> {
    let arrow = elver_sdk::convert::to_arrow(schema);
    let columns = schema.fields.iter().enumerate().map(|(i, f)| {
        to_array(&f.ty, rows.iter().map(move |r| &r[i]))
            .ok_or_else(|| Error::fatal(format!("testkit: bad value for column {:?}", f.name)))
    });
    let columns = columns.collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    RecordBatch::try_new_with_options(arrow, columns, &options)
        .map_err(|e| Error::fatal(format!("testkit: {e}")))
}

fn to_array<'a>(ty: &ColumnType, cells: impl Iterator<Item = &'a Cell>) -> Option<ArrayRef> {
    macro_rules! gather {
        ($pattern:pat => $value:expr) => {{
            let mut out = vec![];
            for cell in cells {
                out.push(match cell {
                    Cell::Null => None,
                    $pattern => Some($value),
                    _ => return None,
                });
            }
            out
        }};
    }
    Some(match ty {
        ColumnType::Bool => Arc::new(BooleanArray::from(gather!(Cell::Bool(v) => *v))),
        ColumnType::Int16 => {
            Arc::new(Int16Array::from(gather!(Cell::Int(v) => i16::try_from(*v).ok()?)))
        }
        ColumnType::Int32 => {
            Arc::new(Int32Array::from(gather!(Cell::Int(v) => i32::try_from(*v).ok()?)))
        }
        ColumnType::Int64 => Arc::new(Int64Array::from(gather!(Cell::Int(v) => *v))),
        ColumnType::Float32 => {
            Arc::new(Float32Array::from(gather!(Cell::Float(v) => f64::from_bits(*v) as f32)))
        }
        ColumnType::Float64 => {
            Arc::new(Float64Array::from(gather!(Cell::Float(v) => f64::from_bits(*v))))
        }
        ColumnType::Decimal { precision, scale } => Arc::new(
            Decimal128Array::from(gather!(Cell::Decimal(v) => v.parse::<i128>().ok()?))
                .with_precision_and_scale(*precision, *scale)
                .ok()?,
        ),
        ColumnType::NumericText | ColumnType::Text | ColumnType::Json => {
            Arc::new(StringArray::from(gather!(Cell::Text(v) => v.as_str())))
        }
        ColumnType::Binary => Arc::new(BinaryArray::from(gather!(Cell::Bytes(v) => v.as_slice()))),
        ColumnType::Date => {
            Arc::new(Date32Array::from(gather!(Cell::Int(v) => i32::try_from(*v).ok()?)))
        }
        ColumnType::Time => Arc::new(Time64MicrosecondArray::from(gather!(Cell::Int(v) => *v))),
        ColumnType::Timestamp { utc } => {
            let array = TimestampMicrosecondArray::from(gather!(Cell::Int(v) => *v));
            Arc::new(if *utc { array.with_timezone("UTC") } else { array })
        }
        ColumnType::Uuid => {
            let values = gather!(Cell::Bytes(v) => v.as_slice());
            let array =
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(values.into_iter(), 16);
            Arc::new(array.ok()?)
        }
    })
}

/// Reads rows back out of a batch whose columns are `schema`'s, in order.
pub fn from_batch(schema: &Schema, batch: &RecordBatch) -> Vec<Row> {
    let mut rows = vec![Vec::with_capacity(schema.fields.len()); batch.num_rows()];
    for (field, array) in schema.fields.iter().zip(batch.columns()) {
        for (i, row) in rows.iter_mut().enumerate() {
            row.push(cell(&field.ty, array.as_ref(), i));
        }
    }
    rows
}

fn cell(ty: &ColumnType, a: &dyn Array, i: usize) -> Cell {
    if a.is_null(i) {
        return Cell::Null;
    }
    match ty {
        ColumnType::Bool => Cell::Bool(a.as_boolean().value(i)),
        ColumnType::Int16 => Cell::Int(a.as_primitive::<Int16Type>().value(i).into()),
        ColumnType::Int32 => Cell::Int(a.as_primitive::<Int32Type>().value(i).into()),
        ColumnType::Int64 => Cell::Int(a.as_primitive::<Int64Type>().value(i)),
        ColumnType::Float32 => Cell::float(a.as_primitive::<Float32Type>().value(i).into()),
        ColumnType::Float64 => Cell::float(a.as_primitive::<Float64Type>().value(i)),
        ColumnType::Decimal { .. } => Cell::decimal(a.as_primitive::<Decimal128Type>().value(i)),
        ColumnType::NumericText | ColumnType::Text | ColumnType::Json => {
            Cell::text(a.as_string::<i32>().value(i))
        }
        ColumnType::Binary => Cell::Bytes(a.as_binary::<i32>().value(i).to_vec()),
        ColumnType::Date => Cell::Int(a.as_primitive::<Date32Type>().value(i).into()),
        ColumnType::Time => Cell::Int(a.as_primitive::<Time64MicrosecondType>().value(i)),
        ColumnType::Timestamp { .. } => {
            Cell::Int(a.as_primitive::<TimestampMicrosecondType>().value(i))
        }
        ColumnType::Uuid => Cell::Bytes(a.as_fixed_size_binary().value(i).to_vec()),
    }
}
