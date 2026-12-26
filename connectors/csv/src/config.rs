//! The settings, as users write them.

use crate::token::Dialect;
use crate::value::Nulls;
use elver_files::settings::{count, names, parse, uncompressed, Find, Place};
use elver_sdk::protocol::{Setting, SettingKind};
use elver_sdk::{Error, Result};
use serde::Deserialize;
use serde_json::{json, Value};

pub const ENDINGS: [&str; 3] = [".csv", ".tsv", ".txt"];

pub fn source_settings() -> Vec<Setting> {
    use SettingKind::*;
    let on = |name, kind, help| Setting::optional(name, kind, help);
    let own = [
        on("delimiter", Text, "between fields; a comma unless set, and a tab for .tsv files"),
        on("quote", Text, "around fields; empty if quotes have no meaning").default("\""),
        on("header", Bool, "the first row holds the column names").default(true),
        on("columns", List, "column names, for files without a header"),
        on("skip_rows", Int, "lines to leave out at the top of each file").default(0),
        on("null", Json, "what stands for null: a text, or a list of them").default(""),
        on("quoted_null", Bool, "treat it as null inside quotes too").default(false),
        on(
            "short_rows",
            Choice { options: ["reject", "null"].map(String::from).to_vec() },
            "what to do with rows that end too early: they are bad rows, or the rest is null",
        )
        .default("reject"),
    ];
    [Find::which("data/orders-*.csv"), own.into(), Find::typing(true)].concat()
}

pub fn sink_settings() -> Vec<Setting> {
    use SettingKind::*;
    let on = |name, kind, help| Setting::optional(name, kind, help);
    let own = vec![
        Place::path(".csv"),
        on("delimiter", Text, "between fields; a comma unless set, and a tab for .tsv files"),
        on("quote", Text, "around fields that need it").default("\""),
        on("header", Bool, "write the column names first").default(true),
        on("null", Text, "what to write for null; by default nothing").default(""),
        Place::compression(),
    ];
    [own, Place::layout()].concat()
}

#[derive(Deserialize)]
struct Source {
    delimiter: Option<String>,
    quote: String,
    header: bool,
    columns: Option<Vec<Value>>,
    skip_rows: i64,
    null: Value,
    quoted_null: bool,
    short_rows: Short,
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Short {
    Reject,
    Null,
}

/// How files are read, checked and in the form it is used in.
#[derive(Debug, Clone)]
pub struct Read {
    /// `None` means by file name.
    pub delimiter: Option<u8>,
    pub quote: Option<u8>,
    pub header: bool,
    pub columns: Option<Vec<String>>,
    pub skip_rows: u64,
    pub nulls: Nulls,
    /// Columns missing at the end of a row are null.
    pub short_rows: bool,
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
    if uncompressed(name).ends_with(".tsv") {
        b'\t'
    } else {
        b','
    }
}

impl Read {
    pub fn new(config: &Value) -> Result<Self> {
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
        let nulls = names(&raw.null)
            .ok_or_else(|| Error::config("null must be a text or a list of texts"))?;
        Ok(Self {
            delimiter,
            quote,
            header: raw.header,
            columns,
            skip_rows: count("skip_rows", raw.skip_rows)?,
            nulls: Nulls {
                texts: nulls.into_iter().map(String::into_bytes).collect(),
                quoted: raw.quoted_null,
            },
            short_rows: raw.short_rows == Short::Null,
        })
    }

    pub fn dialect(&self, file: &str) -> Dialect {
        let delimiter = self.delimiter.unwrap_or_else(|| usual_delimiter(file));
        Dialect { delimiter, quote: self.quote }
    }
}

#[derive(Deserialize)]
struct Sink {
    path: String,
    delimiter: Option<String>,
    quote: String,
    header: bool,
    null: String,
}

/// How files are written.
#[derive(Debug, Clone)]
pub struct Write {
    pub delimiter: u8,
    pub quote: u8,
    pub header: bool,
    pub null: String,
}

impl Write {
    pub fn new(config: &Value) -> Result<Self> {
        let raw: Sink = parse(config)?;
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
        Ok(Self { delimiter, quote, header: raw.header, null: raw.null })
    }
}
