//! The settings, as users write them.

use crate::catalog::{levels, Catalog, Ident, Reach};
use crate::transform::Transform;
use elver_cloud::{Storage, Stores};
use elver_files::settings::{names, parse, size};
use elver_sdk::protocol::{Setting, SettingKind, StreamId};
use elver_sdk::{ByStream, Config, Error, Result};
use parquet::basic::{Compression, GzipLevel, ZstdLevel};
use serde::Deserialize;
use serde_json::Value;
use std::sync::{Arc, Mutex};

/// Of a file, unless max_file_size says otherwise.
const FILE_BYTES: u64 = 256 << 20;

fn catalog_settings() -> Vec<Setting> {
    use SettingKind::{Bool, Text};
    vec![
        Setting::required("catalog", Text, "address of an Iceberg REST catalog, like https://…"),
        Setting::optional("warehouse", Text, "which of its warehouses, if it has several"),
        Setting::optional(
            "namespace",
            Text,
            "where the tables of streams without a namespace are, like sales or sales.raw",
        ),
        Setting::optional("token", Text, "a token for the catalog").secret(),
        Setting::optional("client_id", Text, "of an application that gets its tokens by OAuth"),
        Setting::optional("client_secret", Text, "goes with client_id").secret(),
        Setting::optional("scope", Text, "what the token is for; `catalog` if left out"),
        Setting::optional(
            "token_url",
            Text,
            "address that gives out the tokens, if that is not the catalog itself",
        ),
        Setting::optional(
            "allow_http",
            Bool,
            "allow http://, where anybody on the way can read the login and change the tables",
        ),
    ]
}

pub fn source_settings() -> Vec<Setting> {
    let key = "columns that identify a row, or the same for each stream; the identifier fields of \
               the table if left out";
    let mut all = catalog_settings();
    all.push(Setting::optional("key", SettingKind::Json, key));
    all
}

pub fn sink_settings() -> Vec<Setting> {
    use SettingKind::{Choice, Int, Json};
    let options = ["zstd", "snappy", "gzip", "lz4", "none"].map(String::from).to_vec();
    let by = "how to divide the files of a new table: columns, or like month(created), \
              bucket(16, id)";
    let mut all = catalog_settings();
    all.extend([
        Setting::optional("compression", Choice { options }, "of the data files").default("zstd"),
        Setting::optional("partition_by", Json, by),
        Setting::optional("max_file_rows", Int, "begin a new file after this many rows")
            .at_least(1),
        Setting::optional("max_file_size", Json, "begin a new file at about this size, like 256MB")
            .default("256MB"),
    ]);
    all
}

/// Where the tables are.
#[derive(Clone)]
pub struct Place {
    pub catalog: Arc<Catalog>,
    pub space: Option<String>,
    pub storage: Arc<Storage>,
    pub stores: Arc<Stores>,
}

impl PartialEq for Place {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.catalog, &other.catalog) && self.space == other.space
    }
}

impl Place {
    pub fn ident(&self, stream: &StreamId) -> Result<Ident> {
        Ident::new(stream, self.space.as_deref())
    }
}

#[derive(Deserialize)]
struct RawPlace {
    #[serde(flatten)]
    reach: Reach,
    namespace: Option<String>,
}

/// The catalogs of all streams, each only once.
struct Places {
    storage: Arc<Storage>,
    stores: Arc<Stores>,
    open: Mutex<Vec<(Reach, Arc<Catalog>)>>,
}

impl Places {
    fn new(config: &Config) -> Self {
        let storage = config.storage().clone();
        let stores = Arc::new(Stores::new(storage.clone()));
        Self { storage, stores, open: Mutex::default() }
    }

    fn of(&self, raw: RawPlace) -> Result<Place> {
        if let Some(space) = &raw.namespace {
            levels(space)?;
        }
        let mut open = self.open.lock().unwrap();
        let catalog = match open.iter().find(|(reach, _)| *reach == raw.reach) {
            Some((_, catalog)) => catalog.clone(),
            None => {
                let catalog = Arc::new(Catalog::new(&raw.reach)?);
                open.push((raw.reach, catalog.clone()));
                catalog
            }
        };
        let (storage, stores) = (self.storage.clone(), self.stores.clone());
        Ok(Place { catalog, space: raw.namespace, storage, stores })
    }
}

/// A column, and what of it says where a row goes.
pub type By = (Transform, String);

/// Reads one like `bucket(16, id)`.
fn by(text: &str) -> Result<By> {
    let wrong = || {
        let known = "a column, year(c), month(c), day(c), hour(c), bucket(16, c) or \
                     truncate(10, c)";
        Error::config(format!("partition_by has {text:?}; it can have {known}"))
    };
    let Some((name, inside)) = text.strip_suffix(')').and_then(|t| t.split_once('(')) else {
        return Ok((Transform::Identity, text.into()));
    };
    let (transform, column) = match name.trim() {
        "bucket" | "truncate" => {
            let (n, column) = inside.split_once(',').ok_or_else(wrong)?;
            (Transform::from(format!("{}[{}]", name.trim(), n.trim())), column)
        }
        name @ ("year" | "month" | "day" | "hour") => (Transform::from(name.to_string()), inside),
        // A column can have such a name.
        _ => return Ok((Transform::Identity, text.into())),
    };
    match transform {
        Transform::Other(_) => Err(wrong()),
        _ if column.trim().is_empty() => Err(wrong()),
        _ => Ok((transform, column.trim().into())),
    }
}

/// How to write a stream.
#[derive(Clone)]
pub struct Settings {
    pub place: Place,
    pub compression: Compression,
    pub partition_by: Vec<By>,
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
            #[serde(flatten)]
            place: RawPlace,
            compression: Codec,
            partition_by: Option<Value>,
            max_file_rows: Option<u64>,
            max_file_size: Option<Value>,
        }
        let places = Places::new(config);
        config.each(|config| {
            let raw: Raw = parse(config)?;
            let all = raw.partition_by.as_ref().map(names);
            let wrong = || Error::config("partition_by must be a list of columns");
            let all = all.map(|all| all.ok_or_else(wrong)).transpose()?.unwrap_or_default();
            let all = all.iter().map(|text| by(text)).collect::<Result<Vec<_>>>()?;
            Ok(Self {
                place: places.of(raw.place)?,
                compression: match raw.compression {
                    Codec::Zstd => Compression::ZSTD(ZstdLevel::default()),
                    Codec::Snappy => Compression::SNAPPY,
                    Codec::Gzip => Compression::GZIP(GzipLevel::default()),
                    Codec::Lz4 => Compression::LZ4_RAW,
                    Codec::None => Compression::UNCOMPRESSED,
                },
                // Those of the data are not in the table for bad rows.
                partition_by: if errors { vec![] } else { all },
                max_rows: raw.max_file_rows.unwrap_or(u64::MAX),
                max_bytes: raw.max_file_size.as_ref().map_or(Ok(FILE_BYTES), size)?,
            })
        })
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
    pub fn each(config: &Config) -> Result<ByStream<Self>> {
        #[derive(Deserialize)]
        struct Raw {
            #[serde(flatten)]
            place: RawPlace,
            key: Option<Value>,
        }
        let places = Places::new(config);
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
            Ok(Self { place: places.of(raw.place)?, key, keys })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_divides_files_is_read() {
        for (text, transform, column) in [
            ("a", "identity", "a"),
            ("month(b)", "month", "b"),
            ("bucket(16, id)", "bucket[16]", "id"),
            ("truncate(4,n)", "truncate[4]", "n"),
            ("cost (usd)", "identity", "cost (usd)"),
        ] {
            assert_eq!(by(text).unwrap(), (Transform::from(transform.to_string()), column.into()));
        }
        for text in ["bucket(id)", "bucket(0, id)", "truncate(x, id)", "year()"] {
            assert!(by(text).is_err(), "{text}");
        }
    }
}
