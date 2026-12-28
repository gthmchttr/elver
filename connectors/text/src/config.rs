//! The settings, as users write them.

use crate::token::Dialect;
use crate::value::Nulls;
use elver_files::settings::{names, parse, uncompressed, Find, Place};
use elver_sdk::protocol::{Setting, SettingKind};
use elver_sdk::{Error, Result};
use serde::Deserialize;
use serde_json::{json, Value};

pub const ENDINGS: [&str; 4] = [".csv", ".tsv", ".txt", ".logfmt"];

/// Which text format a stream is in. `csv` is the connector as it always was; the others are
/// line formats CSV cannot express.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Csv,
    Tsv,
    Fixed,
    Logfmt,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Kind::Csv => "csv",
            Kind::Tsv => "tsv",
            Kind::Fixed => "fixed",
            Kind::Logfmt => "logfmt",
        }
    }
}

fn format_setting() -> Setting {
    Setting::optional(
        "format",
        SettingKind::Choice {
            options: ["csv", "tsv", "fixed", "logfmt"].map(String::from).to_vec(),
        },
        "csv, tsv (tab-separated, no quoting unless quote is set), fixed (columns at fixed \
         widths, see widths) or logfmt (key=value pairs); the file ending decides unless set, \
         and .txt is csv",
    )
}

fn widths_setting() -> Setting {
    Setting::optional(
        "widths",
        SettingKind::List,
        "for format: fixed, the width of each column in characters, like [10, 5, 20]; \
         the last column runs to the end of the line",
    )
}

/// The format a path names, if it names one.
fn by_path(path: &str) -> Option<Kind> {
    let path = uncompressed(path);
    if path.ends_with(".logfmt") {
        Some(Kind::Logfmt)
    } else if path.ends_with(".tsv") {
        Some(Kind::Tsv)
    } else if path.ends_with(".csv") {
        Some(Kind::Csv)
    } else {
        None
    }
}

fn widths(raw: &Option<Vec<Value>>, kind: Kind) -> Result<Vec<usize>> {
    match (kind, raw) {
        (Kind::Fixed, None) => Err(Error::config("format: fixed needs widths, like [10, 5, 20]")),
        (Kind::Fixed, Some(list)) => {
            let mut out = vec![];
            for v in list {
                match v.as_u64() {
                    Some(n) if (1..=100_000).contains(&n) => out.push(n as usize),
                    _ => return Err(Error::config("widths must be whole numbers from 1 on")),
                }
            }
            if out.is_empty() {
                return Err(Error::config("widths must name at least one column"));
            }
            Ok(out)
        }
        (_, Some(_)) => Err(Error::config("widths is only for format: fixed")),
        (_, None) => Ok(vec![]),
    }
}

/// Settings that only mean something in delimited formats, refused rather than ignored.
fn csv_only(kind: Kind, delimiter: &Option<String>, quote: &Option<String>) -> Result<()> {
    if !matches!(kind, Kind::Csv | Kind::Tsv) && delimiter.is_some() {
        return Err(Error::config(format!(
            "delimiter is only for format: csv or tsv, not {}",
            kind.name()
        )));
    }
    if !matches!(kind, Kind::Csv | Kind::Tsv) && quote.is_some() {
        return Err(Error::config(format!(
            "quote is only for format: csv or tsv, not {}",
            kind.name()
        )));
    }
    Ok(())
}

/// The quote character a format has unless set: CSV quotes, TSV traditionally does not.
fn usual_quote(kind: Kind, quote: &Option<String>) -> String {
    match quote {
        Some(quote) => quote.clone(),
        None if kind == Kind::Tsv => String::new(),
        None => "\"".into(),
    }
}

pub fn source_settings() -> Vec<Setting> {
    use SettingKind::*;
    let on = |name, kind, help| Setting::optional(name, kind, help);
    let own = [
        format_setting(),
        widths_setting(),
        on("delimiter", Text, "between fields; a comma for csv and a tab for tsv unless set"),
        on(
            "quote",
            Text,
            "around fields; a double quote for csv, none for tsv, empty if quotes have no meaning",
        ),
        on("header", Bool, "the first row holds the column names").default(true),
        on("columns", List, "column names, for files without a header"),
        on("skip_rows", Int, "lines to leave out at the top of each file").default(0).at_least(0),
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
        format_setting(),
        widths_setting(),
        on(
            "align",
            Choice { options: ["left", "right"].map(String::from).to_vec() },
            "for format: fixed, pad values on the right (left) or on the left (right)",
        )
        .default("left"),
        on("delimiter", Text, "between fields; a comma for csv and a tab for tsv unless set"),
        on("quote", Text, "around fields that need it; a double quote for csv, none for tsv"),
        on("header", Bool, "write the column names first").default(true),
        on("null", Text, "what to write for null; by default nothing").default(""),
        Place::compression(),
    ];
    [own, Place::layout()].concat()
}

#[derive(Deserialize)]
struct Source {
    path: Option<String>,
    format: Option<Kind>,
    widths: Option<Vec<Value>>,
    delimiter: Option<String>,
    quote: Option<String>,
    header: bool,
    columns: Option<Vec<Value>>,
    skip_rows: u64,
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
    pub kind: Kind,
    /// For `fixed`: the width of each column in characters.
    pub widths: Vec<usize>,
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
        let kind =
            raw.format.or_else(|| raw.path.as_deref().and_then(by_path)).unwrap_or(Kind::Csv);
        let widths = widths(&raw.widths, kind)?;
        csv_only(kind, &raw.delimiter, &raw.quote)?;
        if kind == Kind::Logfmt && raw.columns.is_some() {
            return Err(Error::config(
                "columns is not for format: logfmt; the keys are the columns",
            ));
        }
        let (delimiter, quote) = dialect(raw.delimiter.as_deref(), &usual_quote(kind, &raw.quote))?;
        let columns = match &raw.columns {
            Some(_) if raw.header && matches!(kind, Kind::Csv | Kind::Tsv) => {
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
        if let Some(columns) = &columns {
            if kind == Kind::Fixed && columns.len() != widths.len() {
                return Err(Error::config(format!(
                    "columns has {} names but widths has {} columns",
                    columns.len(),
                    widths.len()
                )));
            }
        }
        Ok(Self {
            kind,
            widths,
            delimiter,
            quote,
            header: raw.header,
            columns,
            skip_rows: raw.skip_rows,
            nulls: Nulls {
                texts: nulls.into_iter().map(String::into_bytes).collect(),
                quoted: raw.quoted_null,
            },
            short_rows: raw.short_rows == Short::Null,
        })
    }

    pub fn dialect(&self, file: &str) -> Dialect {
        let delimiter = self.delimiter.unwrap_or(match self.kind {
            Kind::Tsv => b'\t',
            _ => usual_delimiter(file),
        });
        Dialect { delimiter, quote: self.quote }
    }
}

#[derive(Deserialize)]
struct Sink {
    path: String,
    format: Option<Kind>,
    widths: Option<Vec<Value>>,
    align: Align,
    delimiter: Option<String>,
    quote: Option<String>,
    header: bool,
    null: String,
}

#[derive(Debug, Deserialize, PartialEq, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub enum Align {
    Left,
    Right,
}

/// How files are written.
#[derive(Debug, Clone)]
pub struct Write {
    pub kind: Kind,
    pub widths: Vec<usize>,
    pub align: Align,
    pub delimiter: u8,
    pub quote: Option<u8>,
    pub header: bool,
    pub null: String,
}

impl Write {
    pub fn new(config: &Value) -> Result<Self> {
        let raw: Sink = parse(config)?;
        let kind = raw.format.or_else(|| by_path(&raw.path)).unwrap_or(Kind::Csv);
        let widths = widths(&raw.widths, kind)?;
        csv_only(kind, &raw.delimiter, &raw.quote)?;
        if kind != Kind::Fixed && raw.align == Align::Right {
            return Err(Error::config("align is only for format: fixed"));
        }
        let (delimiter, quote) = dialect(raw.delimiter.as_deref(), &usual_quote(kind, &raw.quote))?;
        let delimiter = delimiter.unwrap_or(match kind {
            Kind::Tsv => b'\t',
            _ => usual_delimiter(&raw.path),
        });
        if kind == Kind::Csv && quote.is_none() {
            return Err(Error::config(
                "quote cannot be empty: values containing a delimiter need it",
            ));
        }
        let special = [delimiter, quote.unwrap_or(b'\n'), b'\n', b'\r'];
        if matches!(kind, Kind::Csv | Kind::Tsv) && raw.null.bytes().any(|b| special.contains(&b)) {
            let why = "null cannot contain a delimiter, a quote or a line break";
            return Err(Error::config(why));
        }
        if kind != Kind::Csv && raw.null.bytes().any(|b| matches!(b, b'\n' | b'\r')) {
            return Err(Error::config("null cannot contain a line break"));
        }
        if kind == Kind::Logfmt
            && raw.null.bytes().any(|b| matches!(b, b' ' | b'\t' | b'=' | b'"' | b'\\'))
        {
            return Err(Error::config("for format: logfmt, null must be one bare word, like NULL"));
        }
        Ok(Self {
            kind,
            widths,
            align: raw.align,
            delimiter,
            quote,
            header: raw.header,
            null: raw.null,
        })
    }
}
