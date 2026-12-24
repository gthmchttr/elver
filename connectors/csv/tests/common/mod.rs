//! CSV as the tests read and write it, without any code of the connector.

// Each test program uses its own part of this.
#![allow(dead_code)]

use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, TimeDelta};
use elver_sdk::protocol::{ColumnType as T, Error, Result};
use elver_testkit::data::{Cell, Row, TableDef};
use std::collections::HashSet;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

/// A field: null is empty, and empty text is `""`.
pub type Raw = Option<String>;

fn epoch() -> NaiveDate {
    NaiveDate::from_ymd_opt(1970, 1, 1).unwrap()
}

fn moment(micros: i64) -> NaiveDateTime {
    DateTime::from_timestamp_micros(micros).unwrap().naive_utc()
}

pub fn write_cell(ty: &T, cell: &Cell) -> Raw {
    Some(match (ty, cell) {
        (_, Cell::Null) => return None,
        (T::Bool, Cell::Bool(v)) => v.to_string(),
        (T::Date, Cell::Int(v)) => (epoch() + TimeDelta::days(*v)).format("%Y-%m-%d").to_string(),
        (T::Time, Cell::Int(v)) => {
            let time = NaiveTime::MIN.overflowing_add_signed(TimeDelta::microseconds(*v)).0;
            time.format("%H:%M:%S%.6f").to_string()
        }
        (T::Timestamp { utc }, Cell::Int(v)) => {
            moment(*v).format("%Y-%m-%dT%H:%M:%S%.6f").to_string()
                + if *utc { "+00:00" } else { "" }
        }
        (_, Cell::Int(v)) => v.to_string(),
        (T::Float32, Cell::Float(v)) => (f64::from_bits(*v) as f32).to_string(),
        (_, Cell::Float(v)) => f64::from_bits(*v).to_string(),
        (T::Decimal { scale, .. }, Cell::Decimal(v)) => {
            let (sign, digits) = v.strip_prefix('-').map_or(("", &v[..]), |d| ("-", d));
            let digits = format!("{digits:0>width$}", width = *scale as usize + 1);
            let (whole, part) = digits.split_at(digits.len() - *scale as usize);
            format!("{sign}{whole}{}{part}", if part.is_empty() { "" } else { "." })
        }
        (T::Uuid, Cell::Bytes(b)) => {
            let hex: String = b.iter().map(|b| format!("{b:02x}")).collect();
            format!(
                "{}-{}-{}-{}-{}",
                &hex[..8],
                &hex[8..12],
                &hex[12..16],
                &hex[16..20],
                &hex[20..]
            )
        }
        (_, Cell::Bytes(b)) => "\\x"
            .chars()
            .chain(b.iter().flat_map(|b| format!("{b:02x}").into_bytes()).map(char::from))
            .collect(),
        (_, Cell::Text(v)) => v.clone(),
        other => panic!("{other:?}"),
    })
}

fn bytes_of(hex: &str) -> Option<Vec<u8>> {
    (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok()).collect()
}

fn read_text(ty: &T, v: &str) -> Option<Cell> {
    let micros = |t: NaiveDateTime| t.and_utc().timestamp_micros();
    Some(match ty {
        T::Bool => Cell::Bool(v.parse().ok()?),
        T::Int16 | T::Int32 | T::Int64 => Cell::Int(v.parse().ok()?),
        T::Float32 => Cell::float(v.parse::<f32>().ok()?.into()),
        T::Float64 => Cell::float(v.parse().ok()?),
        T::Decimal { scale, .. } => {
            let (whole, part) = v.split_once('.').unwrap_or((v, ""));
            if part.len() > *scale as usize {
                return None;
            }
            Cell::decimal(format!("{whole}{part:0<width$}", width = *scale as usize).parse().ok()?)
        }
        T::Text | T::NumericText | T::Json => Cell::text(v),
        T::Binary => Cell::Bytes(bytes_of(v.strip_prefix("\\x")?)?),
        T::Uuid => Cell::Bytes(bytes_of(&v.replace('-', ""))?),
        T::Date => Cell::Int((NaiveDate::parse_from_str(v, "%Y-%m-%d").ok()? - epoch()).num_days()),
        T::Time => {
            let time = NaiveTime::parse_from_str(v, "%H:%M:%S%.f").ok()?;
            Cell::Int((time - NaiveTime::MIN).num_microseconds()?)
        }
        T::Timestamp { utc } => {
            let v = if *utc { v.strip_suffix('Z')? } else { v };
            Cell::Int(micros(NaiveDateTime::parse_from_str(v, "%Y-%m-%d %H:%M:%S%.f").ok()?))
        }
    })
}

pub fn read_cell(ty: &T, raw: &Raw) -> Result<Cell> {
    let Some(v) = raw else { return Ok(Cell::Null) };
    // The value itself would make the message useless when it is large.
    read_text(ty, v).ok_or_else(|| Error::fatal(format!("the file has a bad {ty:?}")))
}

pub fn to_line(fields: &[Raw]) -> String {
    let field = |f: &Raw| match f {
        None => String::new(),
        Some(v) if !v.is_empty() && v.bytes().all(|b| b.is_ascii_alphanumeric()) => v.clone(),
        Some(v) => format!("\"{}\"", v.replace('"', "\"\"")),
    };
    fields.iter().map(field).collect::<Vec<_>>().join(",") + "\n"
}

/// One character at a time, as simple as can be, and checked against another parser.
pub fn from_text(text: &str) -> Vec<Vec<Raw>> {
    let mut rows: Vec<Vec<Raw>> = vec![];
    let mut chars = text.chars().peekable();
    while chars.peek().is_some() {
        let mut row = vec![];
        loop {
            let mut field = String::new();
            let quoted = chars.next_if_eq(&'"').is_some();
            if quoted {
                loop {
                    match chars.next().expect("a quote is never closed") {
                        '"' if chars.next_if_eq(&'"').is_some() => field.push('"'),
                        '"' => break,
                        c => field.push(c),
                    }
                }
            }
            while let Some(c) = chars.next_if(|c| !matches!(c, ',' | '\n')) {
                assert!(!quoted, "text after a closing quote");
                field.push(c);
            }
            row.push((quoted || !field.is_empty()).then_some(field));
            if chars.next().is_none_or(|c| c == '\n') {
                break;
            }
        }
        rows.push(row);
    }
    let mut other = csv::ReaderBuilder::new().has_headers(false).from_reader(text.as_bytes());
    let other: Vec<Vec<String>> =
        other.records().map(|r| r.unwrap().iter().map(String::from).collect()).collect();
    let plain = |r: &Vec<Raw>| r.iter().map(|f| f.clone().unwrap_or_default()).collect();
    assert_eq!(rows.iter().map(plain).collect::<Vec<Vec<_>>>(), other, "the parsers disagree");
    rows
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

/// The rows of several files with headers, as cells of `table`. A column that a file lacks is null
/// there, but some file must have it, and none may have others.
pub fn read_files(table: &TableDef, files: &[PathBuf]) -> Result<Vec<Row>> {
    let (mut rows, mut seen) = (vec![], HashSet::new());
    for path in files {
        let mut all = from_text(&content(path)?).into_iter();
        let header = all.next().ok_or_else(|| Error::fatal("no header"))?;
        let header: Vec<String> = header.into_iter().map(Option::unwrap_or_default).collect();
        if let Some(name) = header.iter().find(|n| table.column(n).is_none()) {
            return Err(Error::fatal(format!("unexpected column {name:?}")));
        }
        for row in all {
            assert_eq!(row.len(), header.len(), "a torn row in {}", path.display());
            let cell = |f: &elver_sdk::protocol::Field| {
                let at = header.iter().position(|n| *n == f.name);
                at.map_or(Ok(Cell::Null), |i| read_cell(&f.ty, &row[i]))
            };
            rows.push(table.schema.fields.iter().map(cell).collect::<Result<Row>>()?);
        }
        seen.extend(header);
    }
    match table.schema.fields.iter().find(|f| !seen.contains(&f.name)) {
        Some(f) => Err(Error::fatal(format!("column {:?} is missing", f.name))),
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
