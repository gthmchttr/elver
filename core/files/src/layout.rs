//! Where files go: names in paths, and folders like `country=IN` for the rows that have a value in
//! common.

use crate::settings::uncompressed;
use elver_cloud::Address;
use elver_sdk::protocol::{ColumnType, Field, StreamId};
use elver_sdk::{Error, Result};
use std::path::PathBuf;

/// What Hive, Spark and DuckDB call the folder of rows without a value.
pub const NULL: &str = "__HIVE_DEFAULT_PARTITION__";

/// `None` for a path on this machine. Anything else would silently become a folder called `s3:`.
pub fn address(path: &str) -> Result<Option<Address>> {
    let Some((scheme, _)) = path.split_once("://") else { return Ok(None) };
    let plain = |c: char| c.is_ascii_alphanumeric() || "+-.".contains(c);
    if scheme.len() < 2 || !scheme.chars().all(plain) {
        return Ok(None);
    }
    if scheme == "file" {
        return Err(Error::config("leave file:// out of the path"));
    }
    Address::parse(path).map(Some).map_err(|e| e.context("path"))
}

/// A name as one file name. Different names must stay different.
fn safe(part: &str, dot: bool) -> String {
    let mut out = String::new();
    for (i, c) in part.chars().enumerate() {
        if c == '/' || c == '%' || c.is_control() || (c == '.' && (dot || i == 0)) {
            out += &format!("%{:02X}", u32::from(c));
        } else {
            out.push(c);
        }
    }
    out
}

/// The name of a stream in file names.
pub fn file_name(stream: &StreamId) -> String {
    match &stream.namespace {
        Some(space) => format!("{}.{}", safe(space, true), safe(&stream.name, false)),
        None => safe(&stream.name, false),
    }
}

/// A path with names to fill in.
#[derive(Debug, Clone)]
pub struct Template(String);

impl Template {
    pub const NAMES: [&'static str; 3] = ["{stream}", "{schema}", "{table}"];

    pub fn new(path: &str) -> Result<Self> {
        let mut rest = path;
        while let Some(start) = rest.find('{') {
            rest = &rest[start..];
            let Some(end) = rest.find('}') else { break };
            if !Self::NAMES.contains(&&rest[..=end]) {
                return Err(Error::config(format!(
                    "path has {}, which is not one of {}",
                    &rest[..=end],
                    Self::NAMES.join(", ")
                )));
            }
            rest = &rest[end + 1..];
        }
        Ok(Self(path.into()))
    }

    /// A path that finds the files of all streams.
    pub fn pattern(&self) -> String {
        Self::NAMES.iter().fold(self.0.clone(), |path, name| path.replace(name, "*"))
    }

    /// The same for a file of another stream, which is put into the same folder.
    pub fn beside(&self) -> Self {
        let path = &self.0;
        let folder = path.rfind('/').map_or(0, |i| i + 1);
        let plain = uncompressed(path).len();
        let ending = path[folder..plain].rfind('.').map_or(plain, |i| folder + i);
        Self(format!("{}{{stream}}{}", &path[..folder], &path[ending..]))
    }

    /// Each stream gets a path of its own: without the schema, two could share one.
    pub fn has_names(&self) -> bool {
        Self::NAMES.iter().any(|n| self.0.contains(n))
    }

    pub fn fill(&self, stream: &StreamId) -> Result<PathBuf> {
        let schema = match &stream.namespace {
            Some(space) => safe(space, false),
            None if self.0.contains("{schema}") => {
                let why = format!("path has {{schema}}, but stream {:?} has none", stream.name);
                return Err(Error::config(why));
            }
            None => String::new(),
        };
        // In one pass, as a name may itself look like `{table}`.
        let (mut out, mut rest) = (String::new(), self.0.as_str());
        while let Some(start) = rest.find('{') {
            out += &rest[..start];
            rest = &rest[start..];
            let Some(name) = Self::NAMES.iter().find(|n| rest.starts_with(**n)) else {
                out.push('{');
                rest = &rest[1..];
                continue;
            };
            out += &match *name {
                "{stream}" => file_name(stream),
                "{schema}" => schema.clone(),
                _ => safe(&stream.name, false),
            };
            rest = &rest[name.len()..];
        }
        Ok((out + rest).into())
    }
}

/// What of a value decides the folder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Part {
    Value,
    Year,
    Month,
    Day,
    Hour,
}

/// One level of folders.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct By {
    pub column: String,
    pub part: Part,
}

impl By {
    /// `country`, or `month(day)`.
    pub fn parse(text: &str) -> Result<Self> {
        let whole = || Self { column: text.into(), part: Part::Value };
        let Some((name, column)) = text.strip_suffix(')').and_then(|t| t.split_once('(')) else {
            return if text.is_empty() {
                Err(Error::config("partition_by has an empty name"))
            } else {
                Ok(whole())
            };
        };
        let part = match name {
            "year" => Part::Year,
            "month" => Part::Month,
            "day" => Part::Day,
            "hour" => Part::Hour,
            _ => return Ok(whole()), // a column may be called that
        };
        Ok(Self { column: column.trim().into(), part })
    }

    /// The name in front of the `=`.
    pub fn name(&self) -> String {
        let part = match self.part {
            Part::Value => return self.column.clone(),
            Part::Year => "year",
            Part::Month => "month",
            Part::Day => "day",
            Part::Hour => "hour",
        };
        format!("{}_{part}", self.column)
    }

    /// Whether rows can be divided by this column, which must be one of `fields`.
    pub fn check(&self, fields: &[Field]) -> Result<()> {
        let Some(field) = fields.iter().find(|f| f.name == self.column) else {
            let why = format!("partition_by names {:?}, which is no column", self.column);
            return Err(Error::config(why));
        };
        let time = matches!(field.ty, ColumnType::Timestamp { .. });
        let fits = match self.part {
            Part::Value => !matches!(
                field.ty,
                ColumnType::Float32 | ColumnType::Float64 | ColumnType::Binary | ColumnType::Json
            ),
            Part::Hour => time,
            _ => time || field.ty == ColumnType::Date,
        };
        if fits {
            return Ok(());
        }
        Err(Error::config(format!(
            "partition_by cannot use column {:?} like this, as it is {:?}",
            self.column, field.ty
        )))
    }
}

/// The folder of a value, `None` for null.
pub fn folder(name: &str, value: Option<&str>) -> String {
    format!("{}={}", escape(name), value.map_or(NULL.into(), escape))
}

/// The name and the value of a folder that was made for one.
pub fn unfold(folder: &str) -> Option<(String, Option<String>)> {
    let (name, value) = folder.split_once('=')?;
    if name.is_empty() {
        return None;
    }
    let value = if value == NULL { None } else { Some(unescape(value)?) };
    Some((unescape(name)?, value))
}

/// As Hive does it. A value that looks like null is escaped too, so that it stays a value.
fn escape(text: &str) -> String {
    let mut out = String::new();
    for (i, c) in text.chars().enumerate() {
        let special = c.is_control() || "\"#%'*/:=?\\{}[]^".contains(c);
        if special || (i == 0 && (c == '.' || text == NULL)) {
            let mut bytes = [0; 4];
            c.encode_utf8(&mut bytes).bytes().for_each(|b| out += &format!("%{b:02X}"));
        } else {
            out.push(c);
        }
    }
    out
}

pub(crate) fn unescape(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let (mut out, mut i) = (Vec::with_capacity(bytes.len()), 0);
    while i < bytes.len() {
        let hex = |b: &u8| char::from(*b).to_digit(16);
        let code = (bytes[i] == b'%')
            .then(|| Some(hex(bytes.get(i + 1)?)? * 16 + hex(bytes.get(i + 2)?)?))
            .flatten();
        match code {
            Some(code) => {
                out.push(code as u8);
                i += 3;
            }
            None => {
                out.push(bytes[i]);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stream(space: Option<&str>, name: &str) -> StreamId {
        StreamId { namespace: space.map(Into::into), name: name.into() }
    }

    #[test]
    fn paths_are_filled_in() {
        let fill = |path: &str, s: &StreamId| Template::new(path).unwrap().fill(s);
        let orders = stream(Some("eu.north"), "or/ders");
        let filled = |path| fill(path, &orders).unwrap().to_str().unwrap().to_string();
        assert_eq!(filled("lake/{schema}/{table}"), "lake/eu.north/or%2Fders");
        assert_eq!(filled("{stream}.csv"), "eu%2Enorth.or%2Fders.csv");
        let odd = fill("{table}-{table}", &stream(None, "{schema}")).unwrap();
        assert_eq!(odd.to_str(), Some("{schema}-{schema}"));
        let e = fill("{schema}/x", &stream(None, "t")).unwrap_err();
        assert!(e.message.contains("has none"), "{e}");
    }

    #[test]
    fn paths_that_mean_something_else_are_refused() {
        for (path, why) in [
            ("out/{date}/x", "path has {date}, which is not one of {stream}"),
            ("file:///tmp/x", "leave file:// out"),
            ("ftp://host/x", "path: unknown kind of address"),
        ] {
            let e = address(path).and_then(|_| Template::new(path)).unwrap_err();
            assert!(e.message.contains(why), "{e}");
        }
        for path in ["out/a{b", "C://x", "a b://c", "out"] {
            assert!(Template::new(path).is_ok(), "{path}");
            assert_eq!(address(path).unwrap(), None);
        }
        let s3 = address("s3://bucket/lake/").unwrap().unwrap();
        assert_eq!((&*s3.bucket, &*s3.key), ("bucket", "lake"));
    }

    #[test]
    fn folders_tell_their_value_exactly() {
        let values = ["IN", "", "a/b=c", "100%", "%2F", NULL, "..", "é\n", "2026-01-31 10:00"];
        for value in values.map(Some).into_iter().chain([None]) {
            let made = folder("a=b", value);
            assert!(!made.contains('/'), "{made}");
            let (name, found) = unfold(&made).unwrap();
            assert_eq!((name.as_str(), found.as_deref()), ("a=b", value), "{made}");
        }
        assert_eq!(folder("country", Some("IN")), "country=IN");
        assert_eq!(unfold("orders"), None);
        assert_eq!(unfold("=x"), None);
    }

    #[test]
    fn what_to_divide_by() {
        let by = |text| By::parse(text).unwrap();
        assert_eq!(by("country"), By { column: "country".into(), part: Part::Value });
        assert_eq!(by("month(day)"), By { column: "day".into(), part: Part::Month });
        assert_eq!(by("month(day)").name(), "day_month");
        assert_eq!(by("sum(x)").name(), "sum(x)");
        assert!(By::parse("").is_err());
        let fields = [
            Field::new("day", ColumnType::Date, true),
            Field::new("price", ColumnType::Float64, true),
        ];
        assert!(by("month(day)").check(&fields).is_ok());
        for wrong in ["hour(day)", "price", "year(price)", "other"] {
            assert!(by(wrong).check(&fields).is_err(), "{wrong}");
        }
    }
}
