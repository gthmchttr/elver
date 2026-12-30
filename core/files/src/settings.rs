//! The settings all file connectors share, checked and in the form they are used in.

use crate::layout::{self, By, Template};
use crate::run::Run;
use crate::sink::{Files, Format};
use elver_cloud::{web, Address, Stores, Target};
use elver_sdk::protocol::{ColumnType, Setting, SettingKind, StreamId, RUN, STDIO};
use elver_sdk::{ByStream, Cancel, Config, Error, Own, Result, Sink};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;

/// Reads a connector's own settings, or some of them.
pub fn parse<T: DeserializeOwned>(config: &Value) -> Result<T> {
    // The error could quote a value, so it is not repeated.
    T::deserialize(config).map_err(|_| Error::config("the settings do not fit together"))
}

/// What to read, and as which types.
#[derive(Debug, Clone)]
pub struct Find {
    pub path: String,
    /// Of `path`, if it is not on this machine.
    pub(crate) address: Option<Address>,
    pub(crate) stores: Arc<Stores>,
    /// If `path` means that, or the file for the output of `run`.
    pub(crate) stdin: Option<Arc<File>>,
    pub(crate) run: Option<Run>,
    pub stream: Option<String>,
    /// Folders like `country=IN` are a column.
    pub partitions: bool,
    pub types: PerStream<ColumnType>,
    pub infer_types: bool,
    pub sample_rows: u64,
    pub key: PerStream<()>,
    /// `types` or `key` is for just one stream, so it must have all of these columns.
    pub own_types: bool,
    pub own_key: bool,
}

/// How to read a stream.
#[derive(Debug, Clone)]
pub struct Reading<F> {
    pub find: Find,
    pub format: F,
}

/// How to write a stream.
#[derive(Debug, Clone)]
pub struct Writing<F> {
    pub place: Place,
    pub format: F,
}

#[derive(Deserialize)]
struct RawFind {
    path: String,
    stream: Option<String>,
    #[serde(default = "yes")]
    partitions: bool,
    types: Option<Value>,
    #[serde(default = "yes")]
    infer_types: bool,
    #[serde(default)]
    sample_rows: u64,
    key: Option<Value>,
}

/// A program has no path. Where its rows are, everything is as for standard input or output, so
/// that is what the settings of a format get to see.
fn stand_in(config: &Value) -> Result<Value> {
    let mut config = config.clone();
    if Run::parse(&config)?.is_some() {
        config["path"] = STDIO.into();
    }
    Ok(config)
}

/// Standard input or output, if that is what `path` means.
fn stdio(path: &str, config: &Config) -> Result<Option<Arc<File>>> {
    if path != STDIO {
        return Ok(None);
    }
    // An older runner does not know that `path` can mean this, nor what follows from it.
    let file = config.stdio().ok_or_else(|| {
        Error::config(
            "this needs a newer elver: `run`, or `path: \"-\"` for standard input and output",
        )
    })?;
    Ok(Some(file.clone()))
}

fn yes() -> bool {
    true
}

impl Find {
    /// `example` is a pattern, for the help.
    pub fn which(example: &str) -> Vec<Setting> {
        let help = format!("a file, a folder, or a pattern like {example}");
        let help = format!(
            "{help}; .gz and .zst files work too. Also s3://, gs:// and az:// or one file at \
             https:// (beta, except RustFS and MinIO), and - for standard input"
        );
        let stream = "load everything `path` finds as one stream with this name; standard input \
                      is called stdin unless set";
        vec![
            Setting::required("path", SettingKind::Text, &help),
            Setting::optional("stream", SettingKind::Text, stream).shared(),
            Setting::optional(
                "partitions",
                SettingKind::Bool,
                "folders like country=IN are parts of one stream, with a column for the country",
            )
            .default(true),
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
                .default(10_000)
                .at_least(0),
            on("key", Json, "columns that identify a row, or the same for each stream"),
        ];
        out.retain(|s| optional || s.name != "infer_types");
        out
    }

    /// How to read each stream. A stream with a path of its own is everything found there.
    pub fn each<F>(
        config: &Config,
        format: impl Fn(&Value) -> Result<F>,
    ) -> Result<ByStream<Reading<F>>> {
        Self::each_with(config, format, |_, _| false)
    }

    /// As [`each`](Self::each), and `own_stream` says whether a stream with settings of its
    /// own is everything its path finds, as a stream with a path of its own is. A spreadsheet
    /// stream that names its sheet is: two sheets of one workbook are two streams.
    pub fn each_with<F>(
        config: &Config,
        format: impl Fn(&Value) -> Result<F>,
        own_stream: impl Fn(Option<Own<'_>>, &Value) -> bool,
    ) -> Result<ByStream<Reading<F>>> {
        let config = &config.map(stand_in)?;
        let all = config.each(|c| Ok(c.clone()))?;
        let stores = Arc::new(Stores::new(config.storage().clone()));
        let whole = config;
        let reads = config.each_own(|own, config| {
            let mut read = Reading { find: Self::new(config)?, format: format(config)? };
            read.find.stores = stores.clone();
            read.find.run = Run::parse(config)?;
            read.find.stdin = stdio(&read.find.path, whole)?;
            if let Some(own) = own.filter(|o| o.stream.name != "*") {
                let find = &mut read.find;
                let differs =
                    |all: &Value| [RUN, "path"].iter().any(|s| all.get(s) != config.get(s));
                if all.all().is_none_or(differs) || own_stream(Some(own), config) {
                    find.stream = Some(own.stream.name.clone());
                }
                (find.own_types, find.own_key) = (own.sets("types"), own.sets("key"));
            }
            Ok(read)
        })?;
        let finds = reads.iter().map(|(_, read)| &read.find).filter(|f| f.stdin.is_some());
        let finds: HashSet<_> = finds.map(|f| (&f.stream, &f.run)).collect();
        if finds.len() > 1 && finds.iter().any(|(_, run)| run.is_some()) {
            return Err(Error::config(
                "a source runs one program, and its output is one stream, but several have `run`; \
                 load the others with a pipeline of their own",
            ));
        }
        if finds.len() > 1 {
            return Err(Error::config(
                "standard input is one stream, but several have `path: \"-\"`; give the others \
                 files",
            ));
        }
        Ok(reads)
    }

    /// The path in messages, without what may be a login.
    pub(crate) fn shown(&self) -> String {
        self.address.as_ref().map_or_else(|| self.path.clone(), Address::to_string)
    }

    pub fn new(config: &Value) -> Result<Self> {
        let raw: RawFind = parse(config)?;
        Ok(Self {
            address: layout::address(&raw.path)?,
            stores: Arc::new(Stores::new(Arc::default())),
            path: raw.path,
            stdin: None,
            run: None,
            stream: raw.stream,
            partitions: raw.partitions,
            types: raw.types.as_ref().map(types).transpose()?.unwrap_or_default(),
            infer_types: raw.infer_types,
            sample_rows: match raw.sample_rows {
                0 => u64::MAX,
                n => n,
            },
            key: raw.key.as_ref().map(key).transpose()?.unwrap_or_default(),
            own_types: false,
            own_key: false,
        })
    }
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

/// The setting `types`.
pub fn types(value: &Value) -> Result<PerStream<ColumnType>> {
    let shape = || Error::config("types must look like {price: \"decimal(12,2)\"}");
    let ty = |column: &str, name: &Value| {
        let ty = ColumnType::parse(name.as_str().ok_or_else(shape)?);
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

/// The setting `key`.
pub fn key(value: &Value) -> Result<PerStream<()>> {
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

/// What gets all rows at once and keeps no record of them.
#[derive(Debug, Clone)]
pub(crate) enum End {
    Stdout(Arc<File>),
    Program(Run),
}

/// Where to write.
#[derive(Debug, Clone)]
pub struct Place {
    path: Template,
    stores: Arc<Stores>,
    /// If there is no file.
    pub(crate) end: Option<End>,
    /// `path` names a file rather than a folder.
    pub one_file: bool,
    pub compression: Compress,
    pub partition_by: Vec<By>,
    /// A file that has this many rows or bytes is followed by another one.
    pub max_rows: u64,
    pub max_bytes: u64,
}

#[derive(Deserialize)]
struct RawPlace {
    path: String,
    run: Option<Value>,
    compression: Option<Compress>,
    partition_by: Option<Value>,
    max_file_rows: Option<u64>,
    max_file_size: Option<Value>,
}

/// The name without the ending of a compressed file.
pub fn uncompressed(name: &str) -> &str {
    name.strip_suffix(".gz").or(name.strip_suffix(".zst")).unwrap_or(name)
}

/// `256MB`, or a number of bytes. Units are powers of 1000, those with an i of 1024. The
/// setting is `max_file_size`.
pub fn size(value: &Value) -> Result<u64> {
    let wrong = || Error::config("max_file_size must be a size like 256MB");
    if let Some(n) = value.as_u64() {
        return if n > 0 { Ok(n) } else { Err(wrong()) };
    }
    let text = value.as_str().ok_or_else(wrong)?.trim();
    let digits = text.find(|c: char| !c.is_ascii_digit()).unwrap_or(text.len());
    let unit: u64 = match text[digits..].trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "kb" => 1000,
        "mb" => 1_000_000,
        "gb" => 1_000_000_000,
        "kib" => 1 << 10,
        "mib" => 1 << 20,
        "gib" => 1 << 30,
        _ => return Err(wrong()),
    };
    let n = text[..digits].parse::<u64>().ok().and_then(|n| n.checked_mul(unit));
    n.filter(|n| *n > 0).ok_or_else(wrong)
}

impl<F: Format> Writing<F> {
    /// The sink of a connector. `read` takes the settings of one stream.
    pub fn sink(config: &Config, read: impl Fn(&Value) -> Result<Self>) -> Result<Box<dyn Sink>> {
        let stores = Arc::new(Stores::new(config.storage().clone()));
        let config = &config.map(stand_in)?;
        let whole = config;
        Ok(Box::new(Files(config.each(|config| {
            let mut write = read(config)?;
            write.place.end = match Run::parse(config)? {
                Some(run) => Some(End::Program(run)),
                None => stdio(&write.place.path.pattern(), whole)?.map(End::Stdout),
            };
            write.place.stores = stores.clone();
            Ok(write)
        })?)))
    }

    /// The same for bad rows.
    pub fn errors(config: &Config, read: impl Fn(&Value) -> Result<Self>) -> Result<Box<dyn Sink>> {
        Self::sink(config, |config| {
            let Self { place, format } = read(config)?;
            Ok(Self { place: place.for_errors(), format })
        })
    }
}

impl Place {
    /// `ending` is for the example in the help.
    pub fn path(ending: &str) -> Setting {
        let help = format!(
            "a folder, where each stream gets its own, or a file like out/{{stream}}{ending}; \
             {{schema}} and {{table}} work too. Also s3://, gs:// and az:// (beta, except RustFS and \
             MinIO), and - for standard output"
        );
        Setting::required("path", SettingKind::Text, &help)
    }

    pub fn compression() -> Setting {
        let options = ["none", "gzip", "zstd"].map(String::from).to_vec();
        let help = "of the files; from the file name unless set";
        Setting::optional("compression", SettingKind::Choice { options }, help)
    }

    /// How a folder is divided.
    pub fn layout() -> Vec<Setting> {
        use SettingKind::*;
        vec![
            Setting::optional(
                "partition_by",
                Json,
                "columns that get folders like country=IN; year(c), month(c), day(c) and hour(c) \
                 divide by time",
            ),
            Setting::optional("max_file_rows", Int, "begin a new file after this many rows")
                .at_least(1),
            Setting::optional(
                "max_file_size",
                Json,
                "begin a new file at about this size, like 256MB",
            ),
        ]
    }

    /// A path with one of `endings` is a file.
    pub fn new(config: &Value, endings: &[&str]) -> Result<Self> {
        let raw: RawPlace = parse(config)?;
        let template = Template::new(&raw.path)?;
        if let Some(address) = layout::address(&raw.path)? {
            web::writable(&address)?;
        }
        let plain = uncompressed(&raw.path);
        let by_name = match &raw.path[plain.len()..] {
            ".gz" => Compress::Gzip,
            ".zst" => Compress::Zstd,
            _ => Compress::None,
        };
        let stdout = raw.path == STDIO;
        let one_file = stdout || endings.iter().any(|e| plain.ends_with(e));
        // Parquet has other ones, which are for the columns inside the file.
        let compression = match raw.compression {
            Some(c) if one_file && !stdout && c != by_name => {
                let why = "compression does not match the file name; end it in .gz or .zst";
                return Err(Error::config(why));
            }
            Some(c) => c,
            None if one_file => by_name,
            None => Compress::None,
        };
        if !one_file && raw.path.rsplit('/').next().is_some_and(|last| last.contains("}.")) {
            let (last, first) = endings.split_last().unwrap_or((&"", &[]));
            return Err(Error::config(format!(
                "a file must end in {} or {last}, or .gz or .zst after that",
                first.join(", ")
            )));
        }
        let mut partition_by = vec![];
        for name in raw.partition_by.iter().flat_map(|v| names(v).map_or(vec![None], some)) {
            let shape = || Error::config("partition_by must be a column or a list of columns");
            let by = By::parse(&name.ok_or_else(shape)?)?;
            if partition_by.iter().any(|b: &By| b.name() == by.name()) {
                return Err(Error::config(format!("partition_by has {:?} twice", by.name())));
            }
            partition_by.push(by);
        }
        let max_rows = raw.max_file_rows.unwrap_or(u64::MAX);
        let max_bytes = raw.max_file_size.as_ref().map(size).transpose()?.unwrap_or(u64::MAX);
        let (path, stores) = (template, Arc::new(Stores::new(Arc::default())));
        let place = Self {
            path,
            stores,
            end: None,
            one_file,
            compression,
            partition_by,
            max_rows,
            max_bytes,
        };
        if stdout && place.divided() {
            let (what, to) = match raw.run {
                Some(_) => ("a program gets one", "write to a folder with `path`"),
                None => ("path is standard output", "set it to a folder"),
            };
            return Err(Error::config(format!(
                "partition_by, max_file_rows and max_file_size make many files, but {what}; {to}"
            )));
        }
        if one_file && place.divided() {
            return Err(Error::config(
                "partition_by, max_file_rows and max_file_size make many files, but path is a \
                 single one; set it to a folder",
            ));
        }
        Ok(place)
    }

    /// A load may write more than one file.
    pub fn divided(&self) -> bool {
        !self.partition_by.is_empty() || (self.max_rows, self.max_bytes) != (u64::MAX, u64::MAX)
    }

    /// For bad rows. A path that is just one file belongs to the data, so they go into a file of
    /// their own beside it. They do not have the columns the data is divided by.
    fn for_errors(mut self) -> Self {
        self.partition_by.clear();
        if self.one_file && !self.path.has_names() {
            self.path = self.path.beside();
        }
        self
    }

    /// The settings to read saved bad rows with, from what a source knows of the sink's. If they
    /// are for one stream, just that is there.
    pub fn saved(config: &Config, endings: &[&str]) -> Result<Config> {
        let runs = config.each(|config| Ok(Run::parse(config)?.is_some()))?;
        if runs.iter().any(|(_, runs)| *runs) {
            return Err(Error::config("a program keeps no bad rows, so there are none to read"));
        }
        let each = config.each_own(|own, config| {
            Self::saved_in(own.map(|o| o.stream), config.clone(), endings)
        })?;
        let mut each: Vec<_> = each.iter().map(|(_, config)| config).collect();
        let one = each.pop().ok_or_else(|| Error::config("path is missing"))?;
        Ok(Config::from_value(one.clone()).with_storage((**config.storage()).clone()))
    }

    fn saved_in(stream: Option<&StreamId>, mut config: Value, endings: &[&str]) -> Result<Value> {
        let place = Self::new(&config, endings)?.for_errors();
        // Nothing is guessed: a content that looks like a number or a date is still text.
        let text = ["id", "source", "column_name", "reason", "raw", "format", "header"];
        let types = text.map(|c| (c.to_string(), Value::from("text"))).into_iter();
        config["path"] = match stream {
            None => place.path.pattern().into(),
            Some(stream) => {
                config["stream"] = stream.name.clone().into();
                place.target(stream)?.to_string_lossy().into()
            }
        };
        config["types"] = types.collect::<serde_json::Map<_, _>>().into();
        Ok(config)
    }

    /// The names of the folders for values.
    pub(crate) fn partitions(&self) -> Vec<String> {
        self.partition_by.iter().map(By::name).collect()
    }

    /// The file or folder of a stream, if it is in a store.
    pub(crate) fn remote(&self, stream: &StreamId, cancel: &Cancel) -> Result<Option<Target>> {
        let path = self.target(stream)?;
        let Some(address) = layout::address(&path.to_string_lossy())? else { return Ok(None) };
        web::writable(&address)?;
        Ok(Some(Target { store: self.stores.at(&address, cancel)?, address }))
    }

    /// The file or folder of a stream.
    pub fn target(&self, stream: &StreamId) -> Result<PathBuf> {
        let path = self.path.fill(stream)?;
        let own = self.one_file || self.path.has_names();
        Ok(if own { path } else { path.join(layout::file_name(stream)) })
    }

    /// Whether the path itself says which stream it is for.
    pub fn names_streams(&self) -> bool {
        self.path.has_names()
    }
}

fn some(names: Vec<String>) -> Vec<Option<String>> {
    names.into_iter().map(Some).collect()
}
