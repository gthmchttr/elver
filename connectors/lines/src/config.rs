//! The settings, as users write them.

use elver_files::settings::{names, parse, uncompressed, Find, Place};
use elver_files::value::Nulls;
use elver_sdk::protocol::{Setting, SettingKind};
use elver_sdk::{Config, Error, Result};
use serde::Deserialize;
use serde_json::{json, Map, Value};

/// The first is what new files end in.
pub const FIXED: [&str; 3] = [".fwf", ".txt", ".dat"];
pub const LOGFMT: [&str; 3] = [".logfmt", ".log", ".txt"];

/// Columns that would make lines this long are a mistake.
const MAX_WIDTH: u64 = 1 << 24;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Fixed,
    Logfmt,
}

#[derive(Deserialize)]
struct Named {
    path: String,
    format: Option<Kind>,
}

impl Kind {
    /// As `format` says, or else the name in `path`. Not what is found there, so that a folder is
    /// read the same way as each of its files.
    fn of(config: &Value) -> Result<Self> {
        let Named { path, format } = parse(config)?;
        let name = uncompressed(&path);
        match format {
            Some(format) => Ok(format),
            None if name.ends_with(FIXED[0]) => Ok(Self::Fixed),
            None if name.ends_with(LOGFMT[0]) => Ok(Self::Logfmt),
            None => Err(Error::config(
                "set format: fixed or logfmt; only the endings .fwf and .logfmt say it",
            )),
        }
    }

    /// One pipeline side reads or writes one format.
    pub fn of_all(config: &Config) -> Result<Self> {
        let kinds = config.each(Self::of)?;
        let mut kinds = kinds.iter().map(|(_, kind)| *kind);
        let first = kinds.next().ok_or_else(|| Error::config("path is missing"))?;
        if kinds.any(|k| k != first) {
            return Err(Error::config("all streams must have the same format"));
        }
        Ok(first)
    }
}

fn format_setting() -> Setting {
    let options = ["fixed", "logfmt"].map(String::from).to_vec();
    let help = "fixed-width columns or logfmt; needed unless path ends in .fwf or .logfmt";
    Setting::optional("format", SettingKind::Choice { options }, help)
}

fn columns_setting() -> Setting {
    let help = "for fixed: the names and widths in characters, in order, like \
                [id: 8, _: 1, name: 20]; _ leaves a gap";
    Setting::optional("columns", SettingKind::List, help)
}

fn choice(name: &str, options: [&str; 2], help: &str) -> Setting {
    let kind = SettingKind::Choice { options: options.map(String::from).to_vec() };
    Setting::optional(name, kind, help).default(options[0])
}

pub fn source_settings() -> Vec<Setting> {
    use SettingKind::*;
    let on = |name, kind, help| Setting::optional(name, kind, help);
    let own = [
        format_setting(),
        columns_setting(),
        on("header", Bool, "for fixed: the first line names the columns and is left out")
            .default(false),
        on("skip_rows", Int, "lines to leave out at the top of each file").default(0).at_least(0),
        on("trim", Bool, "for fixed: leave out spaces and tabs around text").default(true),
        on("null", Json, "what stands for null: a text, or a list of them").default(""),
        choice(
            "short_rows",
            ["reject", "keep"],
            "for fixed: a line that ends inside a column is a bad row, or keeps what is there",
        ),
        choice(
            "long_rows",
            ["reject", "ignore"],
            "for fixed: text after the last column makes a bad row, or is ignored",
        ),
        choice(
            "duplicate_keys",
            ["reject", "last"],
            "for logfmt: a key that is there twice makes a bad row, or the last one counts",
        ),
    ];
    [Find::which("data/orders-*.fwf"), own.into(), Find::typing(true)].concat()
}

pub fn sink_settings() -> Vec<Setting> {
    use SettingKind::*;
    let on = |name, kind, help| Setting::optional(name, kind, help);
    let own = vec![
        Place::path(".fwf"),
        format_setting(),
        columns_setting(),
        on("header", Bool, "for fixed: write the column names first").default(false),
        on("null", Text, "for fixed: what to write for null; by default blanks").default(""),
        Place::compression(),
    ];
    [own, Place::layout()].concat()
}

/// The columns of a line, each with its width in characters. `None` is a gap.
pub type Layout = Vec<(Option<String>, usize)>;

fn layout(columns: &[Value]) -> Result<Layout> {
    let wrong = || {
        Error::config(
            "columns must be a list of names with their widths, like [id: 8, _: 1, name: 20]",
        )
    };
    let mut out: Layout = vec![];
    let mut total = 0;
    for column in columns {
        let one = column.as_object().filter(|o| o.len() == 1).ok_or_else(wrong)?;
        let (name, width) = one.iter().next().ok_or_else(wrong)?;
        let width = width.as_u64().filter(|w| (1..=MAX_WIDTH).contains(w)).ok_or_else(wrong)?;
        total += width;
        let name = (name != "_").then(|| name.clone());
        if name.as_deref() == Some("") {
            return Err(wrong());
        }
        if name.is_some() && out.iter().any(|(n, _)| *n == name) {
            return Err(Error::config(format!(
                "columns names {:?} twice",
                name.unwrap_or_default()
            )));
        }
        out.push((name, width as usize));
    }
    if total > MAX_WIDTH || out.iter().all(|(name, _)| name.is_none()) {
        return Err(wrong());
    }
    Ok(out)
}

#[derive(Deserialize)]
struct Source {
    columns: Option<Vec<Value>>,
    header: bool,
    skip_rows: u64,
    trim: bool,
    null: Value,
    short_rows: String,
    long_rows: String,
    duplicate_keys: String,
}

fn nulls(value: &Value) -> Result<Nulls> {
    let texts =
        names(value).ok_or_else(|| Error::config("null must be a text or a list of texts"))?;
    let texts = texts.into_iter().map(String::into_bytes).collect();
    Ok(Nulls { texts, quoted: false })
}

/// How fixed-width files are read.
#[derive(Debug, Clone)]
pub struct Fixed {
    pub names: Vec<String>,
    /// Where each begins and ends, in characters.
    pub spans: Vec<(usize, usize)>,
    pub header: bool,
    /// Lines before the first row, with the header.
    pub skip: u64,
    pub trim: bool,
    pub nulls: Nulls,
    pub keep_short: bool,
    pub ignore_long: bool,
}

impl Fixed {
    pub fn new(config: &Value) -> Result<Self> {
        let raw: Source = parse(config)?;
        if raw.duplicate_keys != "reject" {
            return Err(Error::config("duplicate_keys is for format: logfmt"));
        }
        let Some(columns) = &raw.columns else {
            let why = "format: fixed needs columns, like [id: 8, name: 20]";
            return Err(Error::config(why));
        };
        let (mut names, mut spans, mut at) = (vec![], vec![], 0);
        for (name, width) in layout(columns)? {
            if let Some(name) = name {
                names.push(name);
                spans.push((at, at + width));
            }
            at += width;
        }
        Ok(Self {
            names,
            spans,
            header: raw.header,
            skip: raw.skip_rows.saturating_add(u64::from(raw.header)),
            trim: raw.trim,
            nulls: nulls(&raw.null)?,
            keep_short: raw.short_rows == "keep",
            ignore_long: raw.long_rows == "ignore",
        })
    }
}

/// How logfmt files are read.
#[derive(Debug, Clone)]
pub struct Logfmt {
    pub skip: u64,
    pub nulls: Nulls,
    /// The last of a key that is there twice counts.
    pub keep_last: bool,
}

impl Logfmt {
    pub fn new(config: &Value) -> Result<Self> {
        let raw: Source = parse(config)?;
        let fixed = [
            ("columns", raw.columns.is_some()),
            ("header", raw.header),
            ("trim", !raw.trim),
            ("short_rows", raw.short_rows != "reject"),
            ("long_rows", raw.long_rows != "reject"),
        ];
        if let Some((name, _)) = fixed.iter().find(|(_, set)| *set) {
            return Err(Error::config(format!("{name} is for format: fixed")));
        }
        let keep_last = raw.duplicate_keys == "last";
        Ok(Self { skip: raw.skip_rows, nulls: nulls(&raw.null)?, keep_last })
    }
}

#[derive(Deserialize)]
struct Sink {
    columns: Option<Vec<Value>>,
    header: bool,
    null: String,
}

/// How fixed-width files are written.
#[derive(Debug, Clone)]
pub struct FixedOut {
    /// Without it, widths come from the types.
    pub layout: Option<Layout>,
    pub header: bool,
    pub null: String,
}

impl FixedOut {
    pub fn new(config: &Value) -> Result<Self> {
        let raw: Sink = parse(config)?;
        // A reader trims the blanks around it, and a line break would end the row.
        if raw.null.starts_with([' ', '\t']) || raw.null.ends_with([' ', '\t']) {
            return Err(Error::config("null cannot begin or end with a blank"));
        }
        if raw.null.contains(['\n', '\r']) {
            return Err(Error::config("null cannot contain a line break"));
        }
        let layout = raw.columns.as_deref().map(layout).transpose()?;
        Ok(Self { layout, header: raw.header, null: raw.null })
    }
}

/// Settings of the logfmt sink: only what is for fixed is refused.
pub fn check_logfmt_sink(config: &Value) -> Result<()> {
    let raw: Sink = parse(config)?;
    let fixed = [
        ("columns", raw.columns.is_some()),
        ("header", raw.header),
        ("null", !raw.null.is_empty()),
    ];
    match fixed.iter().find(|(_, set)| *set) {
        Some((name, _)) => Err(Error::config(format!("{name} is for format: fixed"))),
        None => Ok(()),
    }
}

/// The settings for the logfmt files that keep the bad rows of a fixed-width load.
pub fn as_logfmt(config: &Value) -> Value {
    let mut out: Map<String, Value> = config.as_object().cloned().unwrap_or_default();
    out.insert("format".into(), json!("logfmt"));
    out.insert("header".into(), json!(false));
    out.insert("null".into(), json!(""));
    out.remove("columns");
    if let Some(path) = out.get("path").and_then(Value::as_str) {
        let plain = uncompressed(path);
        if let Some(ending) = FIXED.iter().find(|e| plain.ends_with(*e)) {
            let stem = &plain[..plain.len() - ending.len()];
            let renamed = format!("{stem}{}{}", LOGFMT[0], &path[plain.len()..]);
            out.insert("path".into(), renamed.into());
        }
    }
    out.into()
}
