//! Single values, as metadata has them: of partitions, and the bounds of files.

use crate::spec::Plain;
use elver_lake::fatal;
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::datatypes::*;
use elver_sdk::Result;
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::sync::Arc;

/// A value. Those of floats are their bits, so that any can be compared and written down.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Datum {
    Bool(bool),
    /// Also a date.
    Int(i32),
    /// Also a time.
    Long(i64),
    Float(u32),
    Double(u64),
    Decimal(i128),
    Text(String),
    Bytes(Vec<u8>),
}

/// The shortest bytes for a number, the highest first.
pub fn shortest(value: i128) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let fill = if value < 0 { 0xff } else { 0 };
    let same = |b: u8| (b & 0x80 != 0) == (value < 0);
    let mut start = 0;
    while start < 15 && bytes[start] == fill && same(bytes[start + 1]) {
        start += 1;
    }
    bytes[start..].to_vec()
}

fn number(bytes: &[u8]) -> Option<i128> {
    let fill = if bytes.first()? & 0x80 != 0 { 0xff } else { 0 };
    let mut out = [fill; 16];
    out[16usize.checked_sub(bytes.len())?..].copy_from_slice(bytes);
    Some(i128::from_be_bytes(out))
}

impl Datum {
    /// The order of values of the same type.
    pub fn order(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::Int(a), Self::Int(b)) => a.cmp(b),
            (Self::Long(a), Self::Long(b)) => a.cmp(b),
            (Self::Float(a), Self::Float(b)) => f32::from_bits(*a).total_cmp(&f32::from_bits(*b)),
            (Self::Double(a), Self::Double(b)) => f64::from_bits(*a).total_cmp(&f64::from_bits(*b)),
            (Self::Decimal(a), Self::Decimal(b)) => a.cmp(b),
            (Self::Text(a), Self::Text(b)) => a.cmp(b),
            (Self::Bytes(a), Self::Bytes(b)) => a.cmp(b),
            _ => Ordering::Equal,
        }
    }

    pub fn is_nan(&self) -> bool {
        match self {
            Self::Float(v) => f32::from_bits(*v).is_nan(),
            Self::Double(v) => f64::from_bits(*v).is_nan(),
            _ => false,
        }
    }

    /// As bounds are written.
    pub fn to_bytes(&self) -> Vec<u8> {
        match self {
            Self::Bool(v) => vec![u8::from(*v)],
            Self::Int(v) => v.to_le_bytes().into(),
            Self::Long(v) => v.to_le_bytes().into(),
            Self::Float(v) => v.to_le_bytes().into(),
            Self::Double(v) => v.to_le_bytes().into(),
            Self::Decimal(v) => shortest(*v),
            Self::Text(v) => v.as_bytes().into(),
            Self::Bytes(v) => v.clone(),
        }
    }

    /// `None` if these are not the bytes of such a value. The column may have been narrower when
    /// they were written.
    pub fn from_bytes(ty: Plain, bytes: &[u8]) -> Option<Self> {
        let four = || Some(i32::from_le_bytes(bytes.try_into().ok()?));
        let eight = || Some(i64::from_le_bytes(bytes.try_into().ok()?));
        let value = match ty {
            Plain::Bool => Self::Bool(*bytes.first()? != 0),
            Plain::Int | Plain::Date => Self::Int(four()?),
            Plain::Long if bytes.len() == 4 => Self::Int(four()?),
            Plain::Long | Plain::Time | Plain::Timestamp { .. } => Self::Long(eight()?),
            Plain::Float => Self::Float(four()? as u32),
            Plain::Double if bytes.len() == 4 => Self::Float(four()? as u32),
            Plain::Double => Self::Double(eight()? as u64),
            Plain::Decimal(..) => Self::Decimal(number(bytes)?),
            Plain::Text => Self::Text(std::str::from_utf8(bytes).ok()?.into()),
            Plain::Uuid | Plain::Fixed(_) | Plain::Binary => Self::Bytes(bytes.into()),
        };
        Some(value.widened(ty))
    }

    /// The value of a column whose type became wider.
    pub fn widened(self, ty: Plain) -> Self {
        match (ty, self) {
            (Plain::Long, Self::Int(v)) => Self::Long(v.into()),
            (Plain::Double, Self::Float(v)) => Self::Double(f64::from(f32::from_bits(v)).to_bits()),
            (Plain::Decimal(..), Self::Bytes(v)) if number(&v).is_some() => {
                Self::Decimal(number(&v).unwrap_or_default())
            }
            (_, value) => value,
        }
    }

    /// The value in one row of an array of the table.
    pub fn at(array: &ArrayRef, i: usize) -> Result<Option<Self>> {
        use DataType as D;
        if array.is_null(i) {
            return Ok(None);
        }
        Ok(Some(match array.data_type() {
            D::Boolean => Self::Bool(array.as_boolean().value(i)),
            D::Int32 => Self::Int(array.as_primitive::<Int32Type>().value(i)),
            D::Date32 => Self::Int(array.as_primitive::<Date32Type>().value(i)),
            D::Int64 => Self::Long(array.as_primitive::<Int64Type>().value(i)),
            D::Time64(_) => Self::Long(array.as_primitive::<Time64MicrosecondType>().value(i)),
            D::Timestamp(TimeUnit::Nanosecond, _) => {
                Self::Long(array.as_primitive::<TimestampNanosecondType>().value(i))
            }
            D::Timestamp(..) => {
                Self::Long(array.as_primitive::<TimestampMicrosecondType>().value(i))
            }
            D::Float32 => Self::Float(array.as_primitive::<Float32Type>().value(i).to_bits()),
            D::Float64 => Self::Double(array.as_primitive::<Float64Type>().value(i).to_bits()),
            D::Decimal128(..) => Self::Decimal(array.as_primitive::<Decimal128Type>().value(i)),
            D::Utf8 => Self::Text(array.as_string::<i32>().value(i).into()),
            D::Binary => Self::Bytes(array.as_binary::<i32>().value(i).into()),
            D::FixedSizeBinary(_) => Self::Bytes(array.as_fixed_size_binary().value(i).into()),
            other => return Err(fatal(format!("a value of {other} cannot be in metadata"))),
        }))
    }

    /// Values of one type as an array of the table.
    pub fn array(ty: Plain, values: &[Option<Self>]) -> Result<ArrayRef> {
        macro_rules! of {
            ($array:ty, $kind:ident) => {
                values
                    .iter()
                    .map(|v| match v {
                        Some(Self::$kind(v)) => Some(v.clone()),
                        _ => None,
                    })
                    .collect::<$array>()
            };
        }
        let bytes = |v: &Option<Self>| match v {
            Some(Self::Bytes(v)) => Some(v.clone()),
            _ => None,
        };
        let array: ArrayRef = match ty {
            Plain::Bool => Arc::new(of!(BooleanArray, Bool)),
            Plain::Int => Arc::new(of!(Int32Array, Int)),
            Plain::Date => Arc::new(of!(Date32Array, Int)),
            Plain::Long => Arc::new(of!(Int64Array, Long)),
            Plain::Time => Arc::new(of!(Time64MicrosecondArray, Long)),
            Plain::Timestamp { utc, nanos } => {
                let zone = utc.then_some("UTC");
                match nanos {
                    true => Arc::new(of!(TimestampNanosecondArray, Long).with_timezone_opt(zone)),
                    false => Arc::new(of!(TimestampMicrosecondArray, Long).with_timezone_opt(zone)),
                }
            }
            Plain::Float => {
                let bits = of!(UInt32Array, Float);
                Arc::new(bits.unary::<_, Float32Type>(f32::from_bits))
            }
            Plain::Double => {
                let bits = of!(UInt64Array, Double);
                Arc::new(bits.unary::<_, Float64Type>(f64::from_bits))
            }
            Plain::Decimal(p, s) => {
                let all = of!(Decimal128Array, Decimal).with_precision_and_scale(p, s);
                Arc::new(all.map_err(fatal)?)
            }
            Plain::Text => Arc::new(of!(StringArray, Text)),
            Plain::Binary => Arc::new(values.iter().map(bytes).collect::<BinaryArray>()),
            Plain::Uuid | Plain::Fixed(_) => {
                let DataType::FixedSizeBinary(n) = ty.arrow() else { unreachable!("see above") };
                let all = values.iter().map(bytes);
                let all = FixedSizeBinaryArray::try_from_sparse_iter_with_size(all, n);
                Arc::new(all.map_err(fatal)?)
            }
        };
        Ok(array)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_survive_every_way() {
        let zone = Plain::Timestamp { utc: true, nanos: false };
        let nanos = Plain::Timestamp { utc: false, nanos: true };
        for (ty, value) in [
            (Plain::Bool, Datum::Bool(true)),
            (Plain::Int, Datum::Int(-7)),
            (Plain::Date, Datum::Int(19_000)),
            (Plain::Long, Datum::Long(1 << 40)),
            (Plain::Time, Datum::Long(5)),
            (zone, Datum::Long(-1)),
            (nanos, Datum::Long(1)),
            (Plain::Float, Datum::Float(1.5f32.to_bits())),
            (Plain::Double, Datum::Double(f64::NAN.to_bits())),
            (Plain::Decimal(38, 2), Datum::Decimal(-(10i128.pow(37)))),
            (Plain::Text, Datum::Text("é".into())),
            (Plain::Uuid, Datum::Bytes(vec![3; 16])),
            (Plain::Fixed(2), Datum::Bytes(vec![1, 2])),
            (Plain::Binary, Datum::Bytes(vec![])),
        ] {
            assert_eq!(Datum::from_bytes(ty, &value.to_bytes()), Some(value.clone()));
            let array = Datum::array(ty, &[None, Some(value.clone())]).unwrap();
            assert_eq!(array.data_type(), &ty.arrow());
            assert_eq!(Datum::at(&array, 0).unwrap(), None);
            assert_eq!(Datum::at(&array, 1).unwrap(), Some(value.clone()));
            let text = serde_json::to_string(&value).unwrap();
            assert_eq!(serde_json::from_str::<Datum>(&text).unwrap(), value);
            assert_eq!(value.order(&value), Ordering::Equal);
        }
        assert!(Datum::Double(f64::NAN.to_bits()).is_nan());
        assert_eq!(Datum::from_bytes(Plain::Long, &[5, 0, 0, 0]), Some(Datum::Long(5)));
        let half = Datum::from_bytes(Plain::Double, &0.5f32.to_le_bytes());
        assert_eq!(half, Some(Datum::Double(0.5f64.to_bits())));
        assert_eq!(Datum::from_bytes(Plain::Int, &[1]), None);
    }

    #[test]
    fn numbers_are_as_short_as_they_can_be() {
        for (value, bytes) in [
            (0, vec![0]),
            (127, vec![127]),
            (128, vec![0, 128]),
            (-1, vec![255]),
            (-128, vec![128]),
            (-129, vec![255, 127]),
            (1420, vec![5, 140]),
        ] {
            assert_eq!(shortest(value), bytes);
            assert_eq!(number(&bytes), Some(value));
        }
        assert_eq!(number(&shortest(i128::MIN)), Some(i128::MIN));
    }
}
