//! The settings, as users write them.

use crate::geo::Geometry;
use crate::sink::Format;
use elver_files::settings::{parse, Place, Writing};
use elver_files::typed;
use elver_sdk::protocol::{Setting, SettingKind};
use elver_sdk::{Error, Result};
use parquet::basic::{Compression, GzipLevel, ZstdLevel};
use serde::Deserialize;
use serde_json::Value;

pub const ENDINGS: [&str; 3] = [".parquet", ".parq", ".pq"];

fn choice(options: &[&str]) -> SettingKind {
    SettingKind::Choice { options: options.iter().map(|o| o.to_string()).collect() }
}

pub fn source_settings() -> Vec<Setting> {
    let path = "a file, a folder, or a pattern like data/orders-*.parquet";
    typed::source_settings("data/orders-*.parquet", Some(path))
}

pub fn sink_settings() -> Vec<Setting> {
    let own = vec![
        Place::path(".parquet"),
        Setting::optional(
            "compression",
            choice(&["zstd", "snappy", "gzip", "lz4", "none"]),
            "of the columns inside the file",
        )
        .default("zstd"),
        Setting::optional("row_group_rows", SettingKind::Int, "most rows in one row group")
            .default(500_000)
            .at_least(1),
        Setting::optional(
            "geometry",
            SettingKind::Text,
            "the binary column that holds WKB geometries; files then say so, as GeoParquet",
        ),
        Setting::optional(
            "crs",
            SettingKind::Json,
            "the coordinate system of geometry, as PROJJSON; without it, longitude and latitude",
        ),
    ];
    [own, Place::layout()].concat()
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

/// Refuses a coordinate system that lacks what every program needs to know about it.
fn whole(crs: &Value) -> Result<()> {
    if !crs.is_object() {
        let why = "crs is PROJJSON, an object; leave it out for longitude and latitude";
        return Err(Error::config(why));
    }
    let needs: &[&[&str]] = match crs["type"].as_str() {
        Some("ProjectedCRS") => &[&["base_crs"], &["conversion"], &["coordinate_system"]],
        Some("GeographicCRS" | "GeodeticCRS") => {
            &[&["datum", "datum_ensemble"], &["coordinate_system"]]
        }
        _ => &[&["type"]],
    };
    let lacks = |any: &&[&str]| any.iter().all(|name| crs.get(*name).is_none());
    match [&["name"][..]].iter().chain(needs).copied().find(lacks) {
        Some(any) => Err(Error::config(format!(
            "crs has no {}: other programs need the whole definition, as PROJJSON",
            any[0]
        ))),
        None => Ok(()),
    }
}

pub fn sink(config: &Value) -> Result<Writing<Format>> {
    #[derive(Deserialize)]
    struct Raw {
        compression: Codec,
        row_group_rows: usize,
        geometry: Option<String>,
        crs: Option<Value>,
    }
    let raw: Raw = parse(config)?;
    let geometry = match (raw.geometry, raw.crs) {
        (None, Some(_)) => {
            return Err(Error::config("crs says which system geometry is in, so set geometry too"))
        }
        (Some(column), crs) => {
            if column.is_empty() {
                return Err(Error::config("geometry is the name of a column, and cannot be empty"));
            }
            if let Some(crs) = &crs {
                whole(crs)?;
            }
            Some(Geometry { column, crs })
        }
        (None, None) => None,
    };
    let format = Format {
        geometry,
        compression: match raw.compression {
            Codec::Zstd => Compression::ZSTD(ZstdLevel::default()),
            Codec::Snappy => Compression::SNAPPY,
            Codec::Gzip => Compression::GZIP(GzipLevel::default()),
            Codec::Lz4 => Compression::LZ4_RAW,
            Codec::None => Compression::UNCOMPRESSED,
        },
        row_group_rows: raw.row_group_rows,
    };
    let place = typed::place(config, &ENDINGS, "Parquet")?;
    Ok(Writing { place, format })
}
