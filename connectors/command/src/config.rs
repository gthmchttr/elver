//! The settings, as users write them, and the placeholders a command may use.
//!
//! A pipeline file that names a command is code execution: whoever can write the pipeline can run
//! that program as the user running Elver. That is the point of this connector, and it is why the
//! program is an argument list by default and never goes through a shell unless asked.

use elver_files::settings::{names, parse, Find, PerStream};
use elver_sdk::protocol::{ColumnType, Setting, SettingKind};
use elver_sdk::{Error, Result};
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::PathBuf;

/// Placeholders that may appear in any argument of `run`. Each is replaced inside that one
/// argument, so a value with spaces or shell characters stays one argument. `{{` and `}}` are a
/// literal brace. The same values are in the environment as `ELVER_STREAM` and so on.
pub const PLACEHOLDERS: [&str; 9] =
    ["stream", "position", "lower", "upper", "max_rows", "mode", "run_id", "chunk", "rows"];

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
pub enum Shape {
    Lines,
    Array,
}

/// What both roles share: the program and how it is run.
#[derive(Debug, Clone)]
pub struct Program {
    pub run: Vec<String>,
    pub shell: bool,
    pub cwd: Option<PathBuf>,
    pub env: Vec<(String, String)>,
    /// Seconds. Zero is no limit, and only when the user wrote it.
    pub timeout: u64,
    pub format: Format,
}

impl Program {
    /// Whether any argument uses this placeholder, so `{lower}` can ask for a second run.
    pub fn uses(&self, placeholder: &str) -> bool {
        let needle = format!("{{{placeholder}}}");
        self.run.iter().any(|arg| arg.contains(&needle))
    }

    /// The arguments with placeholders filled in from `values`. A placeholder with no value in
    /// this role is empty text, never left as it was written.
    pub fn argv(&self, values: &BTreeMap<&str, String>) -> Vec<String> {
        self.run.iter().map(|arg| fill(arg, values)).collect()
    }
}

fn fill(arg: &str, values: &BTreeMap<&str, String>) -> String {
    let mut out = String::with_capacity(arg.len());
    let mut rest = arg;
    while let Some(at) = rest.find('{') {
        out.push_str(&rest[..at].replace("}}", "}"));
        rest = &rest[at..];
        if let Some(after) = rest.strip_prefix("{{") {
            out.push('{');
            rest = after;
            continue;
        }
        match placeholder(rest) {
            Some((name, after)) => {
                if let Some(value) = values.get(name) {
                    out.push_str(value);
                }
                rest = after;
            }
            None => {
                out.push('{');
                rest = &rest[1..];
            }
        }
    }
    out.push_str(&rest.replace("}}", "}"));
    out
}

/// The placeholder at the start of `rest`, if it is one: a name of letters and underscores in
/// braces. Other braces are literal, so a shell script or a JSON argument can hold them.
fn placeholder(rest: &str) -> Option<(&str, &str)> {
    let inner = rest.strip_prefix('{')?;
    let end = inner.find('}')?;
    let name = &inner[..end];
    let named = !name.is_empty() && name.bytes().all(|b| b.is_ascii_lowercase() || b == b'_');
    named.then(|| (name, &inner[end + 1..]))
}

/// Refuses a placeholder nobody fills, at configure time rather than in the middle of a load.
fn check_placeholders(run: &[String]) -> Result<()> {
    for arg in run {
        let mut rest = arg.as_str();
        while let Some(at) = rest.find('{') {
            rest = &rest[at..];
            if let Some(after) = rest.strip_prefix("{{") {
                rest = after;
                continue;
            }
            match placeholder(rest) {
                Some((name, after)) => {
                    if !PLACEHOLDERS.contains(&name) {
                        return Err(Error::config(format!(
                            "run uses {{{name}}}, which is not a placeholder; write {{{{{name}}}}}                              for those braces literally, or use one of: {}",
                            PLACEHOLDERS.map(|p| format!("{{{p}}}")).join(", ")
                        )));
                    }
                    rest = after;
                }
                None => rest = &rest[1..],
            }
        }
    }
    Ok(())
}

fn common_settings() -> Vec<Setting> {
    use SettingKind::*;
    let on = |name, kind, help| Setting::optional(name, kind, help);
    vec![
        Setting::required(
            "run",
            List,
            "the program and its arguments, like [\"./export\", \"--since\", \"{position}\"]; \
             placeholders {stream} {position} {lower} {upper} {max_rows} {mode} {run_id} \
             {chunk} {rows} are filled in inside one argument. This runs code: only use \
             pipelines you trust",
        ),
        on(
            "shell",
            Bool,
            "run the first argument through sh -c, with the rest as $0, $1, ...; off by default, \
             so arguments are never split or expanded by a shell",
        )
        .default(false),
        on("cwd", Text, "the folder the program runs in; where Elver runs unless set"),
        on(
            "env",
            Json,
            "extra environment variables for the program, like {TOKEN: \"${TOKEN}\"}; values are \
             never logged",
        )
        .secret(),
        on("timeout", Int, "seconds the program may run before it is stopped; 0 is no limit")
            .default(3600)
            .at_least(0),
        on(
            "format",
            Choice { options: ["csv", "json", "arrow"].map(String::from).to_vec() },
            "what crosses the pipe: csv rows, json objects, or an Arrow IPC stream, which keeps \
             every type exactly",
        )
        .default("json"),
    ]
}

pub fn source_settings() -> Vec<Setting> {
    use SettingKind::*;
    let on = |name, kind, help| Setting::optional(name, kind, help);
    let own = vec![
        on("stream", Text, "the name of the one stream this command reads").shared(),
        on(
            "streams",
            List,
            "names of the streams this command reads, one run each, told apart by {stream} or \
             ELVER_STREAM; without it there is one stream, named by stream or \"command\"",
        )
        .shared(),
        on("records", Text, "for json: the keys that lead to the list of records, like data.items"),
        on("delimiter", Text, "for csv: between fields; a comma unless set"),
        on("quote", Text, "for csv: around fields; empty if quotes have no meaning").default("\""),
        on("header", Bool, "for csv: the first row holds the column names").default(true),
        on("columns", List, "for csv: column names, for output without a header"),
        on("skip_rows", Int, "for csv: lines to leave out at the top").default(0).at_least(0),
        on("null", Json, "for csv: what stands for null: a text, or a list of them").default(""),
        on("quoted_null", Bool, "for csv: treat it as null inside quotes too").default(false),
        on(
            "short_rows",
            Choice { options: ["reject", "null"].map(String::from).to_vec() },
            "for csv: what to do with rows that end too early: they are bad rows, or the rest \
             is null",
        )
        .default("reject"),
    ];
    [common_settings(), own, Find::typing(true)].concat()
}

pub fn sink_settings() -> Vec<Setting> {
    use SettingKind::*;
    let on = |name, kind, help| Setting::optional(name, kind, help);
    let mut own = vec![
        on(
            "state",
            Text,
            "where receipts and target schemas are kept between runs; \"none\" keeps them only \
             while this process lives, so a rerun may apply the same rows again",
        )
        .default(".elver-command.json")
        .shared(),
        on(
            "json_format",
            Choice { options: ["lines", "array"].map(String::from).to_vec() },
            "for json: an object on each line, or one array of objects",
        )
        .default("lines"),
        on("delimiter", Text, "for csv: between fields; a comma unless set"),
        on("quote", Text, "for csv: around fields that need it").default("\""),
        on("header", Bool, "for csv: write the column names first").default(true),
        on("null", Text, "for csv: what to write for null; by default nothing").default(""),
    ];
    // A saved source is configured from the sink settings it shares with the source, so the
    // typing settings are here too even though a sink does not use them.
    own.extend(Find::typing(true));
    [common_settings(), own].concat()
}

#[derive(Deserialize)]
struct RawProgram {
    run: Vec<Value>,
    shell: bool,
    cwd: Option<String>,
    env: Option<Value>,
    timeout: u64,
    format: Format,
}

fn program(config: &Value) -> Result<Program> {
    let raw: RawProgram = parse(config)?;
    let mut run = Vec::with_capacity(raw.run.len());
    for arg in &raw.run {
        match arg {
            Value::String(text) => run.push(text.clone()),
            Value::Number(n) => run.push(n.to_string()),
            Value::Bool(b) => run.push(b.to_string()),
            _ => return Err(Error::config(
                "run must be a list of arguments, like [\"./export\", \"--since\", \"{position}\"]",
            )),
        }
    }
    if run.is_empty() || run[0].is_empty() {
        return Err(Error::config("run must name a program, like [\"./export\"]"));
    }
    check_placeholders(&run)?;
    let mut env = vec![];
    if let Some(value) = &raw.env {
        let map = value
            .as_object()
            .ok_or_else(|| Error::config("env must be a mapping of names to values"))?;
        for (name, value) in map {
            if name.is_empty() || name.contains('=') || name.contains('\0') {
                return Err(Error::config("env names must be environment variable names"));
            }
            let value = match value {
                Value::String(text) => text.clone(),
                Value::Number(n) => n.to_string(),
                Value::Bool(b) => b.to_string(),
                _ => return Err(Error::config("env values must be text")),
            };
            env.push((name.clone(), value));
        }
    }
    Ok(Program {
        run,
        shell: raw.shell,
        cwd: raw.cwd.filter(|c| !c.is_empty()).map(PathBuf::from),
        env,
        timeout: raw.timeout,
        format: raw.format,
    })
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

fn dialect(delimiter: Option<&str>, quote: &str) -> Result<(u8, Option<u8>)> {
    let delimiter = delimiter.map(|d| single("delimiter", d)).transpose()?.unwrap_or(b',');
    let quote = Some(quote).filter(|q| !q.is_empty()).map(|q| single("quote", q)).transpose()?;
    if quote == Some(delimiter) {
        return Err(Error::config("delimiter and quote must differ"));
    }
    Ok((delimiter, quote))
}

/// How a stream's output is read.
#[derive(Debug, Clone)]
pub struct Read {
    pub program: Program,
    pub records: Vec<String>,
    pub delimiter: u8,
    pub quote: Option<u8>,
    pub header: bool,
    pub columns: Option<Vec<String>>,
    pub skip_rows: u64,
    pub nulls: Vec<Vec<u8>>,
    pub quoted_null: bool,
    pub short_rows_null: bool,
    pub types: PerStream<ColumnType>,
    pub infer_types: bool,
    pub sample_rows: u64,
    pub key: PerStream<()>,
    /// `key` was set for this stream itself, so it must name columns that exist.
    pub own_key: bool,
}

#[derive(Deserialize)]
struct RawRead {
    records: Option<String>,
    delimiter: Option<String>,
    quote: String,
    header: bool,
    columns: Option<Vec<Value>>,
    skip_rows: u64,
    null: Value,
    quoted_null: bool,
    short_rows: String,
}

impl Read {
    pub fn new(config: &Value) -> Result<Self> {
        let raw: RawRead = parse(config)?;
        let find = Find::new(&with_path(config))?;
        let (delimiter, quote) = dialect(raw.delimiter.as_deref(), &raw.quote)?;
        let columns = match &raw.columns {
            Some(_) if raw.header => {
                let why = "columns is for output without a header; set header: false as well";
                return Err(Error::config(why));
            }
            Some(list) => {
                let names = names(&Value::Array(list.clone())).filter(|n| !n.is_empty());
                Some(names.ok_or_else(|| Error::config("columns must be a list of names"))?)
            }
            None => None,
        };
        let nulls = names(&raw.null)
            .ok_or_else(|| Error::config("null must be a text or a list of texts"))?;
        let path = raw.records.filter(|p| !p.is_empty()).unwrap_or_default();
        let records: Vec<String> = match path.as_str() {
            "" => vec![],
            path => path.split('.').map(String::from).collect(),
        };
        if records.iter().any(String::is_empty) {
            return Err(Error::config("records must be keys with dots between them: data.items"));
        }
        Ok(Self {
            program: program(config)?,
            records,
            delimiter,
            quote,
            header: raw.header,
            columns,
            skip_rows: raw.skip_rows,
            nulls: nulls.into_iter().map(String::into_bytes).collect(),
            quoted_null: raw.quoted_null,
            short_rows_null: raw.short_rows == "null",
            types: find.types,
            infer_types: find.infer_types,
            sample_rows: find.sample_rows,
            key: find.key,
            own_key: false,
        })
    }
}

/// `Find` also wants a path, which a command does not have. The typing settings are the same
/// ones file connectors take, so they are read the same way.
fn with_path(config: &Value) -> Value {
    let mut config = config.clone();
    if let Some(map) = config.as_object_mut() {
        map.entry("path".to_string()).or_insert_with(|| Value::from("command"));
    }
    config
}

/// How rows are written to a stream's command.
#[derive(Debug, Clone)]
pub struct Write {
    pub program: Program,
    pub json_format: Shape,
    pub delimiter: u8,
    pub quote: u8,
    pub header: bool,
    pub null: String,
    /// Where receipts live, or `None` for this process only.
    pub state: Option<PathBuf>,
}

#[derive(Deserialize)]
struct RawWrite {
    state: String,
    json_format: Shape,
    delimiter: Option<String>,
    quote: String,
    header: bool,
    null: String,
}

impl Write {
    pub fn new(config: &Value) -> Result<Self> {
        let raw: RawWrite = parse(config)?;
        let (delimiter, quote) = dialect(raw.delimiter.as_deref(), &raw.quote)?;
        let quote = quote.ok_or_else(|| {
            Error::config("quote cannot be empty: values containing a delimiter need it")
        })?;
        let special = [delimiter, quote, b'\n', b'\r'];
        if raw.null.bytes().any(|b| special.contains(&b)) {
            let why = "null cannot contain a delimiter, a quote or a line break";
            return Err(Error::config(why));
        }
        Ok(Self {
            program: program(config)?,
            json_format: raw.json_format,
            delimiter,
            quote,
            header: raw.header,
            null: raw.null,
            state: (raw.state != "none").then(|| PathBuf::from(raw.state)),
        })
    }
}

/// The stream names a source serves, from its shared settings.
pub fn stream_names(config: &Value) -> Result<Vec<String>> {
    #[derive(Deserialize)]
    struct Raw {
        stream: Option<String>,
        streams: Option<Vec<Value>>,
    }
    let raw: Raw = parse(config)?;
    if let Some(list) = &raw.streams {
        if list.is_empty() {
            return Ok(vec![]);
        }
        let names =
            names(&Value::Array(list.clone())).filter(|n| n.iter().all(|name| !name.is_empty()));
        let mut names = names.ok_or_else(|| {
            Error::config("streams must be a list of stream names, like [orders, customers]")
        })?;
        names.sort();
        names.dedup();
        return Ok(names);
    }
    Ok(vec![raw.stream.filter(|s| !s.is_empty()).unwrap_or_else(|| "command".into())])
}
