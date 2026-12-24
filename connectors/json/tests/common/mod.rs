//! JSON as the tests read and write it, without any code of the connector.

// Each test program uses its own part of this.
#![allow(dead_code)]

use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, TimeDelta};
use elver_sdk::protocol::{ColumnType as T, Error, Result};
use elver_testkit::data::{Cell, Row, TableDef};
use serde_json::json;
use serde_json::value::RawValue;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

fn epoch() -> NaiveDate {
    NaiveDate::from_ymd_opt(1970, 1, 1).unwrap()
}

/// A value as JSON text.
pub fn write_cell(ty: &T, cell: &Cell) -> String {
    let text = |s: String| json!(s).to_string();
    let hex = |b: &[u8]| b.iter().map(|b| format!("{b:02x}")).collect::<String>();
    match (ty, cell) {
        (_, Cell::Null) => "null".into(),
        (T::Bool, Cell::Bool(v)) => v.to_string(),
        (T::Date, Cell::Int(v)) => {
            text((epoch() + TimeDelta::days(*v)).format("%Y-%m-%d").to_string())
        }
        (T::Time, Cell::Int(v)) => {
            let time = NaiveTime::MIN.overflowing_add_signed(TimeDelta::microseconds(*v)).0;
            text(time.format("%H:%M:%S%.6f").to_string())
        }
        (T::Timestamp { utc }, Cell::Int(v)) => {
            let time = DateTime::from_timestamp_micros(*v).unwrap().naive_utc();
            let zone = if *utc { "+00:00" } else { "" };
            text(time.format("%Y-%m-%d %H:%M:%S%.6f").to_string() + zone)
        }
        (_, Cell::Int(v)) => v.to_string(),
        (_, Cell::Float(v)) if !f64::from_bits(*v).is_finite() => {
            text(f64::from_bits(*v).to_string().replace("inf", "Infinity"))
        }
        (T::Float32, Cell::Float(v)) => (f64::from_bits(*v) as f32).to_string(),
        (_, Cell::Float(v)) => f64::from_bits(*v).to_string(),
        (T::Decimal { scale, .. }, Cell::Decimal(v)) => {
            let (sign, digits) = v.strip_prefix('-').map_or(("", &v[..]), |d| ("-", d));
            let digits = format!("{digits:0>width$}", width = *scale as usize + 1);
            let (whole, part) = digits.split_at(digits.len() - *scale as usize);
            format!("{sign}{whole}{}{part}", if part.is_empty() { "" } else { "." })
        }
        (T::Uuid, Cell::Bytes(b)) => text(hex(b)),
        (_, Cell::Bytes(b)) => text(format!("\\x{}", hex(b))),
        (T::NumericText | T::Json, Cell::Text(v)) => v.clone(),
        (_, Cell::Text(v)) => text(v.clone()),
        other => panic!("{other:?}"),
    }
}

fn bytes_of(hex: &str) -> Option<Vec<u8>> {
    (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok()).collect()
}

fn read_text(ty: &T, raw: &str) -> Option<Cell> {
    let text = serde_json::from_str::<String>(raw).ok();
    let text = text.as_deref();
    let micros = |t: NaiveDateTime| Cell::Int(t.and_utc().timestamp_micros());
    Some(match ty {
        T::Bool => Cell::Bool(raw.parse().ok()?),
        T::Int16 | T::Int32 | T::Int64 => Cell::Int(raw.parse().ok()?),
        T::Float32 => Cell::float(text.unwrap_or(raw).parse::<f32>().ok()?.into()),
        T::Float64 => Cell::float(text.unwrap_or(raw).parse().ok()?),
        T::Decimal { scale, .. } => {
            let (whole, part) = raw.split_once('.').unwrap_or((raw, ""));
            if part.len() > *scale as usize {
                return None;
            }
            Cell::decimal(format!("{whole}{part:0<width$}", width = *scale as usize).parse().ok()?)
        }
        T::NumericText => Cell::text(text.unwrap_or(raw)),
        T::Json => Cell::text(raw),
        T::Text => Cell::text(text?),
        T::Binary => Cell::Bytes(bytes_of(text?.strip_prefix("\\x")?)?),
        T::Uuid => Cell::Bytes(bytes_of(&text?.replace('-', ""))?),
        T::Date => {
            Cell::Int((NaiveDate::parse_from_str(text?, "%Y-%m-%d").ok()? - epoch()).num_days())
        }
        T::Time => {
            let time = NaiveTime::parse_from_str(text?, "%H:%M:%S%.f").ok()?;
            Cell::Int((time - NaiveTime::MIN).num_microseconds()?)
        }
        T::Timestamp { utc } => {
            let v = if *utc { text?.strip_suffix('Z')? } else { text? };
            micros(NaiveDateTime::parse_from_str(v, "%Y-%m-%dT%H:%M:%S%.f").ok()?)
        }
    })
}

pub fn read_cell(ty: &T, raw: &str) -> Result<Cell> {
    // A json column has no key where there is no value.
    if raw == "null" && *ty != T::Json {
        return Ok(Cell::Null);
    }
    // The value itself would make the message useless when it is large.
    read_text(ty, raw).ok_or_else(|| Error::fatal(format!("the file has a bad {ty:?}")))
}

pub fn to_line(table: &TableDef, row: &Row) -> String {
    let pair = |(f, c): (&elver_sdk::protocol::Field, &Cell)| {
        format!("{}: {}", json!(f.name), write_cell(&f.ty, c))
    };
    let there =
        |(f, c): &(&elver_sdk::protocol::Field, &Cell)| f.ty != T::Json || **c != Cell::Null;
    let pairs: Vec<_> = table.schema.fields.iter().zip(row).filter(there).map(pair).collect();
    format!("{{{}}}\n", pairs.join(", "))
}

/// The content, whatever it is compressed with, by the system's own rules for names.
pub fn content(path: &Path) -> std::io::Result<String> {
    let mut out = String::new();
    let file = fs::File::open(path)?;
    match path.extension().and_then(|e| e.to_str()) {
        Some("gz") => flate2::read::MultiGzDecoder::new(file).read_to_string(&mut out)?,
        Some("zst") => zstd::Decoder::new(file)?.read_to_string(&mut out)?,
        _ => std::io::BufReader::new(file).read_to_string(&mut out)?,
    };
    Ok(out)
}

/// The visible files in a folder, by name.
pub fn visible(folder: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut out = vec![];
    for entry in fs::read_dir(folder)? {
        let path = entry?.path();
        if !path.file_name().unwrap().to_string_lossy().starts_with('.') {
            out.push(path);
        }
    }
    out.sort();
    Ok(out)
}

type Object = HashMap<String, Box<RawValue>>;

/// The rows of several files, as cells of `table`. A key that a file lacks is null there, but some
/// file must have it, and none may have others.
pub fn read_files(table: &TableDef, files: &[PathBuf]) -> Result<Vec<Row>> {
    let (mut rows, mut seen) = (vec![], HashSet::new());
    for path in files {
        let text = content(path)?;
        let not = |e: serde_json::Error| Error::fatal(format!("{}: {e}", path.display()));
        let objects: Vec<Object> = if text.starts_with('[') {
            serde_json::from_str(&text).map_err(not)?
        } else {
            assert!(text.is_empty() || text.ends_with('\n'));
            text.lines().map(|l| serde_json::from_str(l).map_err(not)).collect::<Result<_>>()?
        };
        for object in objects {
            if let Some(name) = object.keys().find(|n| table.column(n).is_none()) {
                return Err(Error::fatal(format!("unexpected key {name:?}")));
            }
            let cell = |f: &elver_sdk::protocol::Field| {
                object.get(&f.name).map_or(Ok(Cell::Null), |v| read_cell(&f.ty, v.get()))
            };
            rows.push(table.schema.fields.iter().map(cell).collect::<Result<Row>>()?);
            seen.extend(object.into_keys());
        }
    }
    match table.schema.fields.iter().find(|f| !rows.is_empty() && !seen.contains(&f.name)) {
        Some(f) => Err(Error::fatal(format!("key {:?} is missing", f.name))),
        None => Ok(rows),
    }
}

/// Writes a whole file and makes it visible at once, as a careful program does.
pub fn put(path: &Path, content: &[u8]) -> Result<()> {
    let new = path.with_file_name(".unfinished");
    fs::create_dir_all(path.parent().unwrap())?;
    fs::write(&new, content)?;
    Ok(fs::rename(new, path)?)
}
