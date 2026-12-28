//! The settings, as users write them. Names and defaults follow the csv and json
//! connectors where the same idea exists, so a pipeline can move between a file and a
//! pipe by changing only the connector.

use elver_files::settings::{names, parse};
use elver_sdk::protocol::{ColumnType, Setting, SettingKind};
use elver_sdk::{Error, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    Csv,
    Json,
    Arrow,
}

impl Format {
    pub fn name(self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::Json => "json",
            Self::Arrow => "arrow",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JsonShape {
    Lines,
    Array,
}

pub fn source_settings() -> Vec<Setting> {
    use SettingKind::*;
    let on = |name, kind, help| Setting::optional(name, kind, help);
    let formats = ["csv", "json", "arrow"].map(String::from).to_vec();
    vec![
        on("path", Text, "a named pipe to read instead of stdin; created if it does not exist")
            .shared(),
        on("stream", Text, "the name of the one stream stdin holds").default("stdin").shared(),
        on("format", Choice { options: formats }, "what stdin holds").default("csv"),
        on("delimiter", Text, "between CSV fields; a comma unless set"),
        on("quote", Text, "around CSV fields; empty if quotes have no meaning").default("\""),
        on("header", Bool, "the first CSV row holds the column names").default(true),
        on("columns", List, "column names, for CSV without a header"),
        on("skip_rows", Int, "lines to leave out at the top of stdin").default(0).at_least(0),
        on("null", Json, "what stands for null in CSV: a text, or a list of them").default(""),
        on("quoted_null", Bool, "treat it as null inside quotes too").default(false),
        on(
            "short_rows",
            Choice { options: ["reject", "null"].map(String::from).to_vec() },
            "what to do with CSV rows that end too early: they are bad rows, or the rest is null",
        )
        .default("reject"),
        on("records", Text, "for JSON, the keys that lead to the list of records, like data.items"),
        on("types", Json, "column types, like {price: \"decimal(12,2)\"}"),
        on("infer_types", Bool, "work out the other types; if false they are text").default(true),
        on("sample_rows", Int, "rows looked at for that; 0 for all").default(10_000).at_least(0),
        on("key", Json, "columns that identify a row"),
    ]
}

pub fn sink_settings() -> Vec<Setting> {
    use SettingKind::*;
    let on = |name, kind, help| Setting::optional(name, kind, help);
    let formats = ["csv", "json", "arrow"].map(String::from).to_vec();
    vec![
        on("path", Text, "a named pipe to write instead of stdout; created if it does not exist")
            .shared(),
        on("format", Choice { options: formats }, "what stdout holds").default("csv"),
        on(
            "json_format",
            Choice { options: ["lines", "array"].map(String::from).to_vec() },
            "for JSON: an object on each line, or one array of objects",
        )
        .default("lines"),
        on("delimiter", Text, "between CSV fields; a comma unless set"),
        on("quote", Text, "around CSV fields that need it").default("\""),
        on("header", Bool, "write the column names first").default(true),
        on("null", Text, "what to write for null in CSV; by default nothing").default(""),
    ]
}

fn path(raw: Option<String>) -> Result<Option<String>> {
    match raw {
        Some(p) if p.trim().is_empty() => {
            Err(Error::config("path must name a named pipe, such as /tmp/orders.pipe"))
        }
        other => Ok(other),
    }
}

/// One character, or the usual names of those that are hard to type.
fn single(name: &str, text: &str) -> Result<u8> {
    let text = match text {
        "\\t" | "tab" => "\t",
        other => other,
    };
    match text.as_bytes() {
        [b] if b.is_ascii() && !matches!(b, b'\n' | b'\r') => Ok(*b),
        _ => Err(Error::config(format!("{name} must be one character, such as , ; | or \\t"))),
    }
}

fn dialect(delimiter: Option<&str>, quote: &str) -> Result<(Option<u8>, Option<u8>)> {
    let delimiter = delimiter.map(|d| single("delimiter", d)).transpose()?;
    let quote = Some(quote).filter(|q| !q.is_empty()).map(|q| single("quote", q)).transpose()?;
    if quote.is_some_and(|q| Some(q) == delimiter || (delimiter.is_none() && q == b',')) {
        return Err(Error::config("delimiter and quote must differ"));
    }
    Ok((delimiter, quote))
}

/// Column types for this stream, from either `{column: type}` or
/// `{stream: {column: type}}`, as the file connectors take them.
fn types(value: Option<&Value>, stream: &str) -> Result<BTreeMap<String, ColumnType>> {
    let shape = || Error::config("types must look like {price: \"decimal(12,2)\"}");
    let Some(value) = value else { return Ok(BTreeMap::new()) };
    let object = value.as_object().ok_or_else(shape)?;
    let columns = match object.get(stream) {
        Some(Value::Object(columns)) => columns,
        _ if object.values().all(Value::is_object) && !object.is_empty() => {
            // Types for other streams only: none of them is this one.
            return Ok(BTreeMap::new());
        }
        _ => object,
    };
    columns
        .iter()
        .map(|(column, name)| {
            let ty = ColumnType::parse(name.as_str().ok_or_else(shape)?)
                .map_err(|e| e.context(format!("type of {column:?}")))?;
            Ok((column.clone(), ty))
        })
        .collect()
}

/// The key for this stream, from a name, a list, or `{stream: [column]}`.
fn key(value: Option<&Value>, stream: &str) -> Result<Vec<String>> {
    let shape = || Error::config("key must be a column, a list of columns, or {stream: [column]}");
    let Some(value) = value else { return Ok(vec![]) };
    let value = match value {
        Value::Object(streams) => match streams.get(stream) {
            Some(one) => one,
            None => return Ok(vec![]),
        },
        other => other,
    };
    names(value).ok_or_else(shape)
}

#[derive(Deserialize)]
struct RawSource {
    path: Option<String>,
    stream: String,
    format: Format,
    delimiter: Option<String>,
    quote: String,
    header: bool,
    columns: Option<Vec<Value>>,
    skip_rows: u64,
    null: Value,
    quoted_null: bool,
    short_rows: Short,
    records: Option<String>,
    types: Option<Value>,
    infer_types: bool,
    sample_rows: u64,
    key: Option<Value>,
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Short {
    Reject,
    Null,
}

/// How stdin is read, checked and in the form it is used in.
#[derive(Debug, Clone)]
pub struct Read {
    pub path: Option<String>,
    pub format: Format,
    pub delimiter: u8,
    pub quote: Option<u8>,
    pub header: bool,
    pub columns: Option<Vec<String>>,
    pub skip_rows: u64,
    pub nulls: Vec<Vec<u8>>,
    pub quoted_null: bool,
    pub short_rows_null: bool,
    pub records: Vec<String>,
    pub types: BTreeMap<String, ColumnType>,
    pub infer_types: bool,
    pub sample_rows: u64,
    pub key: Vec<String>,
}

impl Read {
    pub fn new(config: &Value) -> Result<Self> {
        let raw: RawSource = parse(config)?;
        if raw.stream.is_empty() || raw.stream == "*" {
            return Err(Error::config("stream must be a name, such as orders"));
        }
        let (delimiter, quote) = dialect(raw.delimiter.as_deref(), &raw.quote)?;
        let columns = match &raw.columns {
            Some(_) if raw.header => {
                let why = "columns is for CSV without a header; set header: false as well";
                return Err(Error::config(why));
            }
            Some(list) => {
                let names = names(&json!(list)).filter(|n| !n.is_empty());
                Some(names.ok_or_else(|| Error::config("columns must be a list of names"))?)
            }
            None => None,
        };
        let nulls = names(&raw.null)
            .ok_or_else(|| Error::config("null must be a text or a list of texts"))?;
        let records = match raw.records.as_deref() {
            None | Some("") => vec![],
            Some(path) => path.split('.').map(String::from).collect::<Vec<_>>(),
        };
        if records.iter().any(String::is_empty) {
            return Err(Error::config("records must be keys with dots between them: data.items"));
        }
        Ok(Self {
            path: path(raw.path)?,
            types: types(raw.types.as_ref(), &raw.stream)?,
            key: key(raw.key.as_ref(), &raw.stream)?,
            format: raw.format,
            delimiter: delimiter.unwrap_or(b','),
            quote,
            header: raw.header,
            columns,
            skip_rows: raw.skip_rows,
            nulls: nulls.into_iter().map(String::into_bytes).collect(),
            quoted_null: raw.quoted_null,
            short_rows_null: raw.short_rows == Short::Null,
            records,
            infer_types: raw.infer_types,
            sample_rows: if raw.sample_rows == 0 { u64::MAX } else { raw.sample_rows },
        })
    }
}

#[derive(Deserialize)]
struct RawSink {
    path: Option<String>,
    format: Format,
    json_format: JsonShape,
    delimiter: Option<String>,
    quote: String,
    header: bool,
    null: String,
}

/// How stdout is written.
#[derive(Debug, Clone)]
pub struct Write {
    pub path: Option<String>,
    pub format: Format,
    pub json_shape: JsonShape,
    pub delimiter: u8,
    pub quote: u8,
    pub header: bool,
    pub null: String,
}

impl Write {
    pub fn new(config: &Value) -> Result<Self> {
        let raw: RawSink = parse(config)?;
        let (delimiter, quote) = dialect(raw.delimiter.as_deref(), &raw.quote)?;
        let quote = quote.ok_or_else(|| {
            Error::config("quote cannot be empty: values containing a delimiter need it")
        })?;
        let delimiter = delimiter.unwrap_or(b',');
        let special = [delimiter, quote, b'\n', b'\r'];
        if raw.null.bytes().any(|b| special.contains(&b)) {
            let why = "null cannot contain a delimiter, a quote or a line break";
            return Err(Error::config(why));
        }
        Ok(Self {
            path: path(raw.path)?,
            format: raw.format,
            json_shape: raw.json_format,
            delimiter,
            quote,
            header: raw.header,
            null: raw.null,
        })
    }
}
