//! The settings, as users write them.

use crate::table::LOG;
use elver_cloud::Stores;
use elver_files::layout::file_name;
use elver_files::settings::{names, parse, size};
use elver_lake::folder::Folder;
use elver_sdk::protocol::{Setting, SettingKind, StreamId};
use elver_sdk::{ByStream, Cancel, Config, Error, Result};
use parquet::basic::{Compression, GzipLevel, ZstdLevel};
use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;

/// Of a file, unless max_file_size says otherwise.
const FILE_BYTES: u64 = 256 << 20;

fn path() -> Setting {
    let what =
        "a folder that holds a folder for each table, or a table itself; on this machine or \
                like s3://bucket/lake";
    Setting::required("path", SettingKind::Text, what)
}

pub fn source_settings() -> Vec<Setting> {
    let key = "columns that identify a row, or the same for each stream; with it, `read: resume` \
               also loads updates and deletes of tables with a Change Data Feed";
    vec![path(), Setting::optional("key", SettingKind::Json, key)]
}

pub fn sink_settings() -> Vec<Setting> {
    use SettingKind::{Choice, Int, Json};
    let options = ["zstd", "snappy", "gzip", "lz4", "none"].map(String::from).to_vec();
    vec![
        path(),
        Setting::optional("compression", Choice { options }, "of the data files").default("zstd"),
        Setting::optional("partition_by", Json, "columns that divide the files of a new table"),
        Setting::optional("max_file_rows", Int, "begin a new file after this many rows")
            .at_least(1),
        Setting::optional("max_file_size", Json, "begin a new file at about this size, like 256MB")
            .default("256MB"),
    ]
}

/// Where the tables are.
#[derive(Clone)]
pub struct Place {
    pub path: String,
    stores: Arc<Stores>,
    /// Bad rows of a table are beside it.
    errors: bool,
}

impl Place {
    fn new(path: String, stores: &Arc<Stores>, errors: bool) -> Result<Self> {
        if path.is_empty() || path == "-" || path.contains(['{', '*', '?']) {
            let why = "path must be the folder of a table or of many; a table is no single file";
            return Err(Error::config(why));
        }
        if path.starts_with("http://") || path.starts_with("https://") {
            return Err(Error::config("a table cannot be on a web server, as it lists no files"));
        }
        Ok(Self { path, stores: stores.clone(), errors })
    }

    /// The table that `path` is, or else the folder with many.
    pub fn find(&self, cancel: &Cancel) -> Result<(Folder, bool)> {
        let folder = Folder::new(&self.path, &self.stores, cancel)?;
        let one = !folder.list(LOG)?.is_empty();
        Ok(if one && self.errors { (folder.above(), false) } else { (folder, one) })
    }
}

/// How to write a stream.
#[derive(Clone)]
pub struct Settings {
    pub place: Place,
    pub compression: Compression,
    pub partition_by: Vec<String>,
    pub max_rows: u64,
    pub max_bytes: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Codec {
    Zstd,
    Snappy,
    Gzip,
    Lz4,
    None,
}

impl Settings {
    pub fn each(config: &Config, errors: bool) -> Result<ByStream<Self>> {
        #[derive(Deserialize)]
        struct Raw {
            path: String,
            compression: Codec,
            partition_by: Option<Value>,
            max_file_rows: Option<u64>,
            max_file_size: Option<Value>,
        }
        let stores = Arc::new(Stores::new(config.storage().clone()));
        config.each(|config| {
            let raw: Raw = parse(config)?;
            let by = raw.partition_by.as_ref().map(names);
            let by = by.map(|by| by.ok_or_else(|| Error::config("partition_by must name columns")));
            Ok(Self {
                place: Place::new(raw.path, &stores, errors)?,
                compression: match raw.compression {
                    Codec::Zstd => Compression::ZSTD(ZstdLevel::default()),
                    Codec::Snappy => Compression::SNAPPY,
                    Codec::Gzip => Compression::GZIP(GzipLevel::default()),
                    Codec::Lz4 => Compression::LZ4_RAW,
                    Codec::None => Compression::UNCOMPRESSED,
                },
                // Those of the data are not in the table for bad rows.
                partition_by: by.transpose()?.filter(|_| !errors).unwrap_or_default(),
                max_rows: raw.max_file_rows.unwrap_or(u64::MAX),
                max_bytes: raw.max_file_size.as_ref().map_or(Ok(FILE_BYTES), size)?,
            })
        })
    }

    /// The folder of the table for a stream.
    pub fn table(&self, stream: &StreamId, cancel: &Cancel) -> Result<Folder> {
        let (folder, one) = self.place.find(cancel)?;
        Ok(if one { folder } else { folder.child(&file_name(stream)) })
    }
}

/// How to read a stream.
#[derive(Clone)]
pub struct Reading {
    pub place: Place,
    /// Columns for all, and those of single streams.
    pub key: Vec<String>,
    pub keys: Vec<(String, Vec<String>)>,
}

impl Reading {
    pub fn each(config: &Config, saved: bool) -> Result<ByStream<Self>> {
        #[derive(Deserialize)]
        struct Raw {
            path: String,
            key: Option<Value>,
        }
        let stores = Arc::new(Stores::new(config.storage().clone()));
        config.each(|config| {
            let raw: Raw = parse(config)?;
            let wrong = || Error::config("key must name columns, or name them for each stream");
            let (mut key, mut keys) = (vec![], vec![]);
            match &raw.key {
                Some(Value::Object(each)) => {
                    let one = |(stream, value): (&String, &Value)| {
                        Ok((stream.clone(), names(value).ok_or_else(wrong)?))
                    };
                    keys = each.iter().map(one).collect::<Result<_>>()?;
                }
                Some(value) => key = names(value).ok_or_else(wrong)?,
                None => {}
            }
            Ok(Self { place: Place::new(raw.path, &stores, saved)?, key, keys })
        })
    }
}
