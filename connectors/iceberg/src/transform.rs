//! How a value of a column says which partition its row belongs to.

use crate::spec::Plain;
use crate::values::shortest;
use elver_lake::fatal;
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::datatypes::*;
use elver_sdk::Result;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "String", into = "String")]
pub enum Transform {
    Identity,
    Bucket(u32),
    Truncate(u32),
    Year,
    Month,
    Day,
    Hour,
    /// Of a field that was dropped.
    Void,
    Other(String),
}

impl From<String> for Transform {
    fn from(text: String) -> Self {
        let number = |name: &str| {
            let n = text.strip_prefix(name)?.strip_prefix('[')?.strip_suffix(']')?.parse().ok()?;
            (1..=i32::MAX as u32).contains(&n).then_some(n)
        };
        match text.as_str() {
            "identity" => Self::Identity,
            "year" => Self::Year,
            "month" => Self::Month,
            "day" => Self::Day,
            "hour" => Self::Hour,
            "void" => Self::Void,
            _ => number("bucket")
                .map(Self::Bucket)
                .or_else(|| number("truncate").map(Self::Truncate))
                .unwrap_or(Self::Other(text)),
        }
    }
}

impl From<Transform> for String {
    fn from(transform: Transform) -> Self {
        match transform {
            Transform::Identity => "identity".into(),
            Transform::Bucket(n) => format!("bucket[{n}]"),
            Transform::Truncate(n) => format!("truncate[{n}]"),
            Transform::Year => "year".into(),
            Transform::Month => "month".into(),
            Transform::Day => "day".into(),
            Transform::Hour => "hour".into(),
            Transform::Void => "void".into(),
            Transform::Other(text) => text,
        }
    }
}

/// The hash of the specification, Murmur3 with 32 bits and the seed 0.
fn hash(bytes: &[u8]) -> i32 {
    let mix = |k: u32| k.wrapping_mul(0xcc9e_2d51).rotate_left(15).wrapping_mul(0x1b87_3593);
    let mut h = 0u32;
    let (fours, rest) = bytes.as_chunks::<4>();
    for four in fours {
        h = (h ^ mix(u32::from_le_bytes(*four))).rotate_left(13);
        h = h.wrapping_mul(5).wrapping_add(0xe654_6b64);
    }
    let rest = rest.iter().rev().fold(0u32, |k, b| k << 8 | u32::from(*b));
    h ^= mix(rest);
    h ^= bytes.len() as u32;
    h = (h ^ (h >> 16)).wrapping_mul(0x85eb_ca6b);
    h = (h ^ (h >> 13)).wrapping_mul(0xc2b2_ae35);
    (h ^ (h >> 16)) as i32
}

/// Months since January 1970 of a day since then.
fn month(day: i32) -> i32 {
    // Years begin in March here, so that a leap day is the last of one.
    let z = i64::from(day) + 719_468;
    let era = z.div_euclid(146_097);
    let of_era = z.rem_euclid(146_097);
    let year = (of_era - of_era / 1460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year + year / 4 - year / 100);
    let march = (5 * of_year + 2) / 153;
    ((year + era * 400 - 1970) * 12 + march + 2) as i32
}

impl Transform {
    /// The type of what it makes. `None` if it cannot be used with such a column.
    pub fn result(&self, ty: Plain) -> Option<Plain> {
        use Plain as P;
        let time = matches!(ty, P::Timestamp { .. });
        let fits = match self {
            Self::Identity | Self::Void => true,
            Self::Bucket(_) => !matches!(ty, P::Bool | P::Float | P::Double),
            Self::Truncate(_) => {
                matches!(ty, P::Int | P::Long | P::Decimal(..) | P::Text | P::Binary)
            }
            Self::Year | Self::Month | Self::Day => time || ty == P::Date,
            Self::Hour => time,
            Self::Other(_) => false,
        };
        fits.then_some(match self {
            Self::Identity | Self::Void | Self::Truncate(_) => ty,
            Self::Day => P::Date,
            _ => P::Int,
        })
    }

    /// What the names of fields end with.
    pub fn suffix(&self) -> &'static str {
        match self {
            Self::Bucket(_) => "_bucket",
            Self::Truncate(_) => "_trunc",
            Self::Year => "_year",
            Self::Month => "_month",
            Self::Day => "_day",
            Self::Hour => "_hour",
            _ => "",
        }
    }

    /// The values for a column of the table.
    pub fn apply(&self, array: &ArrayRef) -> Result<ArrayRef> {
        Ok(match self {
            Self::Identity => array.clone(),
            Self::Void => new_null_array(array.data_type(), array.len()),
            Self::Bucket(n) => Arc::new(bucket(array, *n)?),
            Self::Truncate(width) => truncate(array, *width)?,
            Self::Year => Arc::new(days(array)?.unary::<_, Int32Type>(|d| month(d).div_euclid(12))),
            Self::Month => Arc::new(days(array)?.unary::<_, Int32Type>(month)),
            Self::Day => Arc::new(days(array)?),
            Self::Hour => Arc::new(since(array, 3600)?.unary::<_, Int32Type>(|v| v as i32)),
            Self::Other(name) => return Err(fatal(format!("the transform {name} is unknown"))),
        })
    }
}

/// Times, in units of so many seconds since 1970.
fn since(array: &ArrayRef, seconds: i64) -> Result<Int64Array> {
    let every = |per: i64| move |v: i64| v.div_euclid(per * seconds);
    match array.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            Ok(array.as_primitive::<TimestampMicrosecondType>().unary(every(1_000_000)))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            Ok(array.as_primitive::<TimestampNanosecondType>().unary(every(1_000_000_000)))
        }
        other => Err(fatal(format!("{other} is no time"))),
    }
}

fn days(array: &ArrayRef) -> Result<Date32Array> {
    match array.data_type() {
        DataType::Date32 => Ok(array.as_primitive::<Date32Type>().clone()),
        _ => Ok(since(array, 86_400)?.unary(|v| v as i32)),
    }
}

fn bucket(array: &ArrayRef, n: u32) -> Result<Int32Array> {
    let of = |bytes: &[u8]| (hash(bytes) & i32::MAX) % n as i32;
    let long = |v: i64| of(&v.to_le_bytes());
    Ok(match array.data_type() {
        DataType::Int32 => array.as_primitive::<Int32Type>().unary(|v| long(v.into())),
        DataType::Date32 => array.as_primitive::<Date32Type>().unary(|v| long(v.into())),
        DataType::Int64 => array.as_primitive::<Int64Type>().unary(long),
        DataType::Time64(_) => array.as_primitive::<Time64MicrosecondType>().unary(long),
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            array.as_primitive::<TimestampMicrosecondType>().unary(long)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            array.as_primitive::<TimestampNanosecondType>().unary(|v| long(v.div_euclid(1000)))
        }
        DataType::Decimal128(..) => {
            array.as_primitive::<Decimal128Type>().unary(|v| of(&shortest(v)))
        }
        DataType::Utf8 => {
            array.as_string::<i32>().iter().map(|v| v.map(|v| of(v.as_bytes()))).collect()
        }
        DataType::Binary => array.as_binary::<i32>().iter().map(|v| v.map(of)).collect(),
        DataType::FixedSizeBinary(_) => {
            array.as_fixed_size_binary().iter().map(|v| v.map(of)).collect()
        }
        other => return Err(fatal(format!("{other} has no bucket"))),
    })
}

fn truncate(array: &ArrayRef, width: u32) -> Result<ArrayRef> {
    let n = width as usize;
    let text = |v: &str| {
        let end = v.char_indices().nth(n).map_or(v.len(), |(i, _)| i);
        v[..end].to_string()
    };
    Ok(match array.data_type() {
        DataType::Int32 => {
            let cut = |v: i32| v.wrapping_sub(v.rem_euclid(width as i32));
            Arc::new(array.as_primitive::<Int32Type>().unary::<_, Int32Type>(cut))
        }
        DataType::Int64 => {
            let cut = |v: i64| v.wrapping_sub(v.rem_euclid(width.into()));
            Arc::new(array.as_primitive::<Int64Type>().unary::<_, Int64Type>(cut))
        }
        DataType::Decimal128(p, s) => {
            let cut = |v: i128| v - v.rem_euclid(width.into());
            let cut = array.as_primitive::<Decimal128Type>().unary::<_, Decimal128Type>(cut);
            Arc::new(cut.with_data_type(DataType::Decimal128(*p, *s)))
        }
        DataType::Utf8 => {
            Arc::new(array.as_string::<i32>().iter().map(|v| v.map(text)).collect::<StringArray>())
        }
        DataType::Binary => {
            let cut = |v: Option<&[u8]>| v.map(|v| v[..v.len().min(n)].to_vec());
            Arc::new(array.as_binary::<i32>().iter().map(cut).collect::<BinaryArray>())
        }
        other => return Err(fatal(format!("{other} cannot be cut"))),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::values::Datum;

    /// The examples of the specification.
    #[test]
    fn hashes_are_those_of_the_specification() {
        let long = |v: i64| hash(&v.to_le_bytes());
        assert_eq!(long(34), 2_017_239_379);
        assert_eq!(hash(&shortest(1420)), -500_754_589);
        assert_eq!(long(17_486), -653_330_422);
        assert_eq!(long(81_068_000_000), -662_762_989);
        assert_eq!(long(1_510_871_468_000_000), -2_047_944_441);
        assert_eq!(hash(b"iceberg"), 1_210_000_089);
        assert_eq!(hash(&[0, 1, 2, 3]), -188_683_207);
        let id = 0xf79c_3e09_677c_4bbd_a479_3f34_9cb7_85e7u128;
        assert_eq!(hash(&id.to_be_bytes()), 1_488_055_340);
    }

    fn one(transform: &str, ty: Plain, value: Datum) -> Datum {
        let transform = Transform::from(transform.to_string());
        let made = transform.apply(&Datum::array(ty, &[Some(value), None]).unwrap()).unwrap();
        assert_eq!(made.data_type(), &transform.result(ty).unwrap().arrow());
        assert_eq!(Datum::at(&made, 1).unwrap(), None);
        Datum::at(&made, 0).unwrap().unwrap()
    }

    #[test]
    fn values_find_their_partition() {
        let time = Plain::Timestamp { utc: true, nanos: false };
        let nanos = Plain::Timestamp { utc: false, nanos: true };
        let at = 1_510_871_468_000_000; // 2017-11-16T22:31:08
        for (name, want) in [("year", 47), ("month", 574), ("day", 17_486), ("hour", 419_686)] {
            assert_eq!(one(name, time, Datum::Long(at)), Datum::Int(want), "{name}");
            assert_eq!(one(name, nanos, Datum::Long(at * 1000)), Datum::Int(want), "{name}");
        }
        let before = Datum::Long(-1);
        for name in ["year", "month", "day", "hour"] {
            assert_eq!(one(name, time, before.clone()), Datum::Int(-1), "{name}");
        }
        for (day, want) in [(0, 0), (30, 0), (31, 1), (-1, -1), (11_016, 361), (11_017, 362)] {
            assert_eq!(one("month", Plain::Date, Datum::Int(day)), Datum::Int(want), "{day}");
        }
        assert_eq!(one("truncate[10]", Plain::Int, Datum::Int(-1)), Datum::Int(-10));
        assert_eq!(one("truncate[10]", Plain::Long, Datum::Long(19)), Datum::Long(10));
        let decimal = Plain::Decimal(4, 2);
        assert_eq!(one("truncate[50]", decimal, Datum::Decimal(1065)), Datum::Decimal(1050));
        assert_eq!(
            one("truncate[2]", Plain::Text, Datum::Text("éèê".into())),
            Datum::Text("éè".into())
        );
        let bytes = |b: &[u8]| Datum::Bytes(b.into());
        assert_eq!(one("truncate[2]", Plain::Binary, bytes(&[1, 2, 3])), bytes(&[1, 2]));
        // All of these have the hash of the specification, whatever the type is.
        let bucket = |hash: i32| Datum::Int((hash & i32::MAX) % 16);
        assert_eq!(one("bucket[16]", Plain::Int, Datum::Int(34)), bucket(2_017_239_379));
        assert_eq!(one("bucket[16]", Plain::Date, Datum::Int(17_486)), bucket(-653_330_422));
        let noon = Datum::Long(81_068_000_000);
        assert_eq!(one("bucket[16]", Plain::Time, noon), bucket(-662_762_989));
        assert_eq!(one("bucket[16]", time, Datum::Long(at)), bucket(-2_047_944_441));
        assert_eq!(one("bucket[16]", nanos, Datum::Long(at * 1000)), bucket(-2_047_944_441));
        assert_eq!(one("bucket[16]", decimal, Datum::Decimal(1420)), bucket(-500_754_589));
        let fixed = Plain::Fixed(4);
        assert_eq!(one("bucket[16]", fixed, bytes(&[0, 1, 2, 3])), bucket(-188_683_207));
        assert_eq!(one("identity", Plain::Bool, Datum::Bool(true)), Datum::Bool(true));
        for (name, ty) in
            [("bucket[4]", Plain::Double), ("hour", Plain::Date), ("truncate[0]", Plain::Int)]
        {
            assert_eq!(Transform::from(name.to_string()).result(ty), None, "{name}");
        }
        for name in ["void", "bucket[7]", "zorder", "identity"] {
            assert_eq!(String::from(Transform::from(name.to_string())), name);
        }
    }
}
