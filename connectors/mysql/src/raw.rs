//! Rejected rows as JSON, with every value as MySQL prints it.

use crate::decode::{next, Moment, Raw as Value};
use crate::wire::{Sent, Values};
use elver_sdk::arrow::datatypes::FieldRef;
use elver_sdk::reject::json_object;
use elver_sdk::{Raw, Result};
use serde_json::Value as Json;
use std::fmt::Write;

/// A binary row, without its first byte.
pub fn row(fields: &[FieldRef], sent: &[Sent], row: &[u8]) -> Result<Raw<'static>> {
    let mut fields = fields.iter();
    let mut all = vec![];
    each(row, sent, |value| {
        let value = value.map_or(Json::Null, printed);
        all.extend(fields.next().map(|f| (f.name().as_str(), value)));
        Ok(true)
    })?;
    Ok(Raw { format: "json", bytes: json_object(all).into(), header: None })
}

/// Hands over each value of a row, until told to stop.
#[inline]
pub fn each<'a>(
    row: &'a [u8],
    sent: &[Sent],
    mut take: impl FnMut(Option<Value<'a>>) -> Result<bool>,
) -> Result<()> {
    let mut values = Values(row);
    // The first two bits mean something else in other places.
    let nulls = values.take((sent.len() + 9) / 8)?;
    for (i, sent) in sent.iter().enumerate() {
        let null = nulls[(i + 2) / 8] >> ((i + 2) % 8) & 1 == 1;
        let value = if null { None } else { Some(next(&mut values, *sent)?) };
        if !take(value)? {
            break;
        }
    }
    Ok(())
}

pub fn printed(value: Value) -> Json {
    match value {
        Value::Int(v) => v.into(),
        Value::Unsigned(v) => v.into(),
        Value::Float(v) => v.to_string().into(),
        Value::Double(v) => v.to_string().into(),
        Value::Bytes(v) => match std::str::from_utf8(v) {
            Ok(text) => text.into(),
            Err(_) => {
                let mut out = String::from("0x");
                v.iter().for_each(|b| _ = write!(out, "{b:02x}"));
                out.into()
            }
        },
        Value::Moment(Moment { year, month, day, micros }) => {
            let date = format!("{year:04}-{month:02}-{day:02}");
            match micros {
                0 => date.into(),
                _ => format!("{date} {}", clock(micros)).into(),
            }
        }
        Value::Time(v) => clock(v).into(),
        Value::Decimal(v, scale) => {
            let digits = format!("{:0length$}", v.unsigned_abs(), length = usize::from(scale) + 1);
            let (whole, fraction) = digits.split_at(digits.len() - usize::from(scale));
            let (sign, point) = (if v < 0 { "-" } else { "" }, if scale > 0 { "." } else { "" });
            format!("{sign}{whole}{point}{fraction}").into()
        }
    }
}

fn clock(micros: i64) -> String {
    let (sign, micros) = (if micros < 0 { "-" } else { "" }, micros.unsigned_abs());
    let seconds = micros / 1_000_000;
    let mut out =
        format!("{sign}{:02}:{:02}:{:02}", seconds / 3600, seconds / 60 % 60, seconds % 60);
    if micros % 1_000_000 != 0 {
        let _ = write!(out, ".{:06}", micros % 1_000_000);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_look_as_mysql_prints_them() {
        assert_eq!(printed(Value::Time(-90_000_000_000)), "-25:00:00");
        assert_eq!(printed(Value::Moment(Moment::default())), "0000-00-00");
        let moment = Moment { year: 2024, month: 5, day: 6, micros: 1 };
        assert_eq!(printed(Value::Moment(moment)), "2024-05-06 00:00:00.000001");
        assert_eq!(printed(Value::Bytes(b"a\xff")), "0x61ff");
        assert_eq!(printed(Value::Unsigned(u64::MAX)), u64::MAX);
        assert_eq!(printed(Value::Decimal(-5, 2)), "-0.05");
        assert_eq!(printed(Value::Decimal(120, 0)), "120");
        assert_eq!(printed(Value::Float(0.1)), "0.1");
        assert_eq!(printed(Value::Double(1e300)), 1e300f64.to_string());
    }
}
