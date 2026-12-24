//! The settings, as users write them.

use crate::token::Dialect;
use crate::value::{parse_type, Nulls};
use elver_sdk::protocol::{ColumnType, Setting, SettingKind};
use elver_sdk::{Error, Result};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub fn source_settings() -> Vec<Setting> {
    use SettingKind::*;
    let on = |name, kind, help| Setting::optional(name, kind, help);
    vec![
        Setting::required(
            "path",
            Text,
            "a file, a folder, or a pattern like data/orders-*.csv; .gz and .zst files work too",
        ),
        on("stream", Text, "load everything `path` finds as one stream with this name"),
        on("delimiter", Text, "between fields; a comma unless set, and a tab for .tsv files"),
        on("quote", Text, "around fields; empty if quotes have no meaning").default("\""),
        on("header", Bool, "the first row holds the column names").default(true),
        on("columns", List, "column names, for files without a header"),
        on("skip_rows", Int, "lines to leave out at the top of each file").default(0),
        on("null", Json, "what stands for null: a text, or a list of them").default(""),
        on("quoted_null", Bool, "treat it as null inside quotes too").default(false),
        on(
            "types",
            Json,
            "column types, like {price: \"decimal(12,2)\"}, or the same for each stream",
        ),
        on("infer_types", Bool, "work out the other types; if false they are text").default(true),
        on("sample_rows", Int, "rows of each stream looked at for that; 0 for all").default(10_000),
        on("key", Json, "columns that identify a row, or the same for each stream"),
    ]
}

pub fn sink_settings() -> Vec<Setting> {
    use SettingKind::*;
    let on = |name, kind, help| Setting::optional(name, kind, help);
    let compressions = ["none", "gzip", "zstd"].map(String::from).to_vec();
    vec![
        Setting::required(
            "path",
            Text,
            "a folder, where each stream gets its own, or a file like out/{stream}.csv",
        ),
        on("delimiter", Text, "between fields; a comma unless set, and a tab for .tsv files"),
        on("quote", Text, "around fields that need it").default("\""),
        on("header", Bool, "write the column names first").default(true),
        on("null", Text, "what to write for null; by default nothing").default(""),
        on(
            "compression",
            Choice { options: compressions },
            "of the files; from the file name unless set",
        ),
    ]
}

#[derive(Debug, Clone, Deserialize)]
pub struct Source {
    pub path: String,
    pub stream: Option<String>,
    delimiter: Option<String>,
    quote: String,
    pub header: bool,
    columns: Option<Vec<Value>>,
    skip_rows: i64,
    null: Value,
    quoted_null: bool,
    types: Option<Value>,
    pub infer_types: bool,
    sample_rows: i64,
    key: Option<Value>,
}

/// The source settings, checked and in the form they are used in.
#[derive(Debug, Clone)]
pub struct Read {
    pub path: String,
    pub stream: Option<String>,
    /// `None` means by file name.
    pub delimiter: Option<u8>,
    pub quote: Option<u8>,
    pub header: bool,
    pub columns: Option<Vec<String>>,
    pub skip_rows: u64,
    pub nulls: Nulls,
    pub types: PerStream<ColumnType>,
    pub infer_types: bool,
    pub sample_rows: u64,
    pub key: PerStream<()>,
}

/// Something said about columns, for every stream or for one of them.
#[derive(Debug, Clone)]
pub struct PerStream<T> {
    pub all: Vec<(String, T)>,
    pub one: BTreeMap<String, Vec<(String, T)>>,
}

impl<T> Default for PerStream<T> {
    fn default() -> Self {
        Self { all: vec![], one: BTreeMap::new() }
    }
}

impl<T> PerStream<T> {
    /// The columns this says something about in `stream`, those for the stream itself first.
    pub fn of<'a>(&'a self, stream: &str) -> impl Iterator<Item = &'a (String, T)> {
        self.one.get(stream).into_iter().flatten().chain(&self.all)
    }
}

fn parse<T: DeserializeOwned>(config: Value) -> Result<T> {
    // The error could quote a value, so it is not repeated.
    serde_json::from_value(config).map_err(|_| Error::config("the settings do not fit together"))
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

fn usual_delimiter(name: &str) -> u8 {
    let name = name.trim_end_matches(".gz").trim_end_matches(".zst");
    if name.ends_with(".tsv") {
        b'\t'
    } else {
        b','
    }
}

fn names(value: &Value) -> Option<Vec<String>> {
    match value {
        Value::String(name) => Some(vec![name.clone()]),
        Value::Array(list) => list.iter().map(|v| v.as_str().map(String::from)).collect(),
        _ => None,
    }
}

fn types(value: &Value) -> Result<PerStream<ColumnType>> {
    let shape = || Error::config("types must look like {price: \"decimal(12,2)\"}");
    let ty = |column: &str, name: &Value| {
        let ty = parse_type(name.as_str().ok_or_else(shape)?);
        ty.map(|t| (column.to_string(), t)).map_err(|e| e.context(format!("type of {column:?}")))
    };
    let mut out = PerStream::default();
    for (name, value) in value.as_object().ok_or_else(shape)? {
        match value {
            Value::Object(columns) => {
                let columns = columns.iter().map(|(c, t)| ty(c, t)).collect::<Result<_>>()?;
                out.one.insert(name.clone(), columns);
            }
            _ => out.all.push(ty(name, value)?),
        }
    }
    Ok(out)
}

fn key(value: &Value) -> Result<PerStream<()>> {
    let shape = || Error::config("key must be a column, a list of columns, or {stream: [column]}");
    let columns = |v: &Value| -> Result<Vec<(String, ())>> {
        Ok(names(v).ok_or_else(shape)?.into_iter().map(|n| (n, ())).collect())
    };
    let Value::Object(streams) = value else {
        return Ok(PerStream { all: columns(value)?, ..Default::default() });
    };
    let one = streams.iter().map(|(s, v)| Ok((s.clone(), columns(v)?))).collect::<Result<_>>()?;
    Ok(PerStream { all: vec![], one })
}

impl Read {
    pub fn new(config: Value) -> Result<Self> {
        let raw: Source = parse(config)?;
        let (delimiter, quote) = dialect(raw.delimiter.as_deref(), &raw.quote)?;
        let columns = match &raw.columns {
            Some(_) if raw.header => {
                let why = "columns is for files without a header; set header: false as well";
                return Err(Error::config(why));
            }
            Some(list) => {
                let names = names(&json!(list)).filter(|n| !n.is_empty());
                Some(names.ok_or_else(|| Error::config("columns must be a list of names"))?)
            }
            None => None,
        };
        let count = |name: &str, n: i64| {
            u64::try_from(n).map_err(|_| Error::config(format!("{name} cannot be negative")))
        };
        let nulls = names(&raw.null)
            .ok_or_else(|| Error::config("null must be a text or a list of texts"))?;
        Ok(Self {
            path: raw.path,
            stream: raw.stream,
            delimiter,
            quote,
            header: raw.header,
            columns,
            skip_rows: count("skip_rows", raw.skip_rows)?,
            nulls: Nulls {
                texts: nulls.into_iter().map(String::into_bytes).collect(),
                quoted: raw.quoted_null,
            },
            types: raw.types.as_ref().map(types).transpose()?.unwrap_or_default(),
            infer_types: raw.infer_types,
            sample_rows: match count("sample_rows", raw.sample_rows)? {
                0 => u64::MAX,
                n => n,
            },
            key: raw.key.as_ref().map(key).transpose()?.unwrap_or_default(),
        })
    }

    pub fn dialect(&self, file: &str) -> Dialect {
        let delimiter = self.delimiter.unwrap_or_else(|| usual_delimiter(file));
        Dialect { delimiter, quote: self.quote }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Compress {
    None,
    Gzip,
    Zstd,
}

#[derive(Debug, Clone, Deserialize)]
struct Sink {
    path: String,
    delimiter: Option<String>,
    quote: String,
    header: bool,
    null: String,
    compression: Option<Compress>,
}

#[derive(Debug, Clone)]
pub struct Write {
    pub path: String,
    /// `path` names a file rather than a folder.
    pub one_file: bool,
    pub delimiter: u8,
    pub quote: u8,
    pub header: bool,
    pub null: String,
    pub compression: Compress,
}

const STREAM: &str = "{stream}";

impl Write {
    pub fn new(config: Value) -> Result<Self> {
        let raw: Sink = parse(config)?;
        let (plain, by_name) = match raw.path.strip_suffix(".gz") {
            Some(rest) => (rest, Compress::Gzip),
            None => match raw.path.strip_suffix(".zst") {
                Some(rest) => (rest, Compress::Zstd),
                None => (raw.path.as_str(), Compress::None),
            },
        };
        let one_file = [".csv", ".tsv", ".txt"].iter().any(|e| plain.ends_with(e));
        let compression = match raw.compression {
            Some(c) if one_file && c != by_name => {
                let why = "compression does not match the file name; end it in .gz or .zst";
                return Err(Error::config(why));
            }
            Some(c) => c,
            None if one_file => by_name,
            None => Compress::None,
        };
        if !one_file && raw.path.contains(STREAM) {
            let why = "a path with {stream} must end in .csv, .tsv or .txt, or .gz or .zst after \
                       that; for a folder leave {stream} out, each stream gets its own";
            return Err(Error::config(why));
        }
        let (delimiter, quote) = dialect(raw.delimiter.as_deref(), &raw.quote)?;
        let delimiter = delimiter.unwrap_or_else(|| usual_delimiter(&raw.path));
        let quote = quote.ok_or_else(|| {
            Error::config("quote cannot be empty: values containing a delimiter need it")
        })?;
        let special = [delimiter, quote, b'\n', b'\r'];
        if raw.null.bytes().any(|b| special.contains(&b)) {
            let why = "null cannot contain a delimiter, a quote or a line break";
            return Err(Error::config(why));
        }
        let (header, null) = (raw.header, raw.null);
        Ok(Self { path: raw.path, one_file, delimiter, quote, header, null, compression })
    }

    /// The file or folder of a stream, given the name it has in file names.
    pub fn target(&self, stream: &str) -> std::path::PathBuf {
        if self.one_file {
            self.path.replace(STREAM, stream).into()
        } else {
            std::path::Path::new(&self.path).join(stream)
        }
    }
}
