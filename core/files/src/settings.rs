//! The settings all file connectors share, checked and in the form they are used in.

use crate::value::parse_type;
use elver_sdk::protocol::{ColumnType, Setting, SettingKind};
use elver_sdk::{Error, Result};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Reads a connector's own settings, or some of them.
pub fn parse<T: DeserializeOwned>(config: &Value) -> Result<T> {
    // The error could quote a value, so it is not repeated.
    T::deserialize(config).map_err(|_| Error::config("the settings do not fit together"))
}

/// What to read, and as which types.
#[derive(Debug, Clone)]
pub struct Find {
    pub path: String,
    pub stream: Option<String>,
    pub types: PerStream<ColumnType>,
    pub infer_types: bool,
    pub sample_rows: u64,
    pub key: PerStream<()>,
}

#[derive(Deserialize)]
struct RawFind {
    path: String,
    stream: Option<String>,
    types: Option<Value>,
    #[serde(default = "yes")]
    infer_types: bool,
    #[serde(default)]
    sample_rows: i64,
    key: Option<Value>,
}

fn yes() -> bool {
    true
}

impl Find {
    /// `example` is a pattern, for the help.
    pub fn which(example: &str) -> Vec<Setting> {
        let help = format!("a file, a folder, or a pattern like {example}");
        let help = format!("{help}; .gz and .zst files work too");
        let stream = "load everything `path` finds as one stream with this name";
        vec![
            Setting::required("path", SettingKind::Text, &help),
            Setting::optional("stream", SettingKind::Text, stream),
        ]
    }

    /// `optional`: inference can be turned off, and everything read as text.
    pub fn typing(optional: bool) -> Vec<Setting> {
        use SettingKind::*;
        let on = |name, kind, help| Setting::optional(name, kind, help);
        let mut out = vec![
            on(
                "types",
                Json,
                "column types, like {price: \"decimal(12,2)\"}, or the same for each stream",
            ),
            on("infer_types", Bool, "work out the other types; if false they are text")
                .default(true),
            on("sample_rows", Int, "rows of each stream looked at for that; 0 for all")
                .default(10_000),
            on("key", Json, "columns that identify a row, or the same for each stream"),
        ];
        out.retain(|s| optional || s.name != "infer_types");
        out
    }

    pub fn new(config: &Value) -> Result<Self> {
        let raw: RawFind = parse(config)?;
        Ok(Self {
            path: raw.path,
            stream: raw.stream,
            types: raw.types.as_ref().map(types).transpose()?.unwrap_or_default(),
            infer_types: raw.infer_types,
            sample_rows: match count("sample_rows", raw.sample_rows)? {
                0 => u64::MAX,
                n => n,
            },
            key: raw.key.as_ref().map(key).transpose()?.unwrap_or_default(),
        })
    }
}

pub fn count(name: &str, n: i64) -> Result<u64> {
    u64::try_from(n).map_err(|_| Error::config(format!("{name} cannot be negative")))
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

/// A text, or a list of them.
pub fn names(value: &Value) -> Option<Vec<String>> {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Compress {
    None,
    Gzip,
    Zstd,
}

/// Where to write.
#[derive(Debug, Clone)]
pub struct Place {
    pub path: String,
    /// `path` names a file rather than a folder.
    pub one_file: bool,
    pub compression: Compress,
}

#[derive(Deserialize)]
struct RawPlace {
    path: String,
    compression: Option<Compress>,
}

const STREAM: &str = "{stream}";

/// The name without the ending of a compressed file.
pub fn uncompressed(name: &str) -> &str {
    name.strip_suffix(".gz").or(name.strip_suffix(".zst")).unwrap_or(name)
}

impl Place {
    /// `ending` is for the example in the help.
    pub fn path(ending: &str) -> Setting {
        let help = format!(
            "a folder, where each stream gets its own, or a file like out/{{stream}}{ending}"
        );
        Setting::required("path", SettingKind::Text, &help)
    }

    pub fn compression() -> Setting {
        let options = ["none", "gzip", "zstd"].map(String::from).to_vec();
        let help = "of the files; from the file name unless set";
        Setting::optional("compression", SettingKind::Choice { options }, help)
    }

    /// A path with one of `endings` is a file.
    pub fn new(config: &Value, endings: &[&str]) -> Result<Self> {
        let RawPlace { path, compression } = parse(config)?;
        let plain = uncompressed(&path);
        let by_name = match &path[plain.len()..] {
            ".gz" => Compress::Gzip,
            ".zst" => Compress::Zstd,
            _ => Compress::None,
        };
        let one_file = endings.iter().any(|e| plain.ends_with(e));
        let compression = match compression {
            Some(c) if one_file && c != by_name => {
                let why = "compression does not match the file name; end it in .gz or .zst";
                return Err(Error::config(why));
            }
            Some(c) => c,
            None if one_file => by_name,
            None => Compress::None,
        };
        if !one_file && path.contains(STREAM) {
            let (last, first) = endings.split_last().unwrap_or((&"", &[]));
            return Err(Error::config(format!(
                "a path with {{stream}} must end in {} or {last}, or .gz or .zst after that; for \
                 a folder leave {{stream}} out, each stream gets its own",
                first.join(", ")
            )));
        }
        Ok(Self { path, one_file, compression })
    }

    /// For bad rows. A path that is just one file belongs to the data, so they go into a file of
    /// their own beside it.
    pub fn for_errors(mut self) -> Self {
        if self.one_file && !self.path.contains(STREAM) {
            let folder = self.path.rfind('/').map_or(0, |i| i + 1);
            let plain = uncompressed(&self.path).len();
            let ending = self.path[folder..plain].rfind('.').map_or(plain, |i| folder + i);
            self.path = format!("{}{STREAM}{}", &self.path[..folder], &self.path[ending..]);
        }
        self
    }

    /// The settings to read saved bad rows with, from what a source knows of the sink's.
    pub fn saved(mut config: Value, endings: &[&str]) -> Result<Value> {
        let place = Self::new(&config, endings)?.for_errors();
        // Nothing is guessed: a content that looks like a number or a date is still text.
        let text = ["id", "source", "column_name", "reason", "raw", "format", "header"];
        let types = text.map(|c| (c.to_string(), Value::from("text"))).into_iter();
        config["path"] = place.path.replace(STREAM, "*").into();
        config["types"] = types.collect::<serde_json::Map<_, _>>().into();
        Ok(config)
    }

    /// The file or folder of a stream, given the name it has in file names.
    pub fn target(&self, stream: &str) -> PathBuf {
        if self.one_file {
            self.path.replace(STREAM, stream).into()
        } else {
            Path::new(&self.path).join(stream)
        }
    }
}
