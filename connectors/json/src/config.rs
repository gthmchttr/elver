//! The settings, as users write them.

use elver_files::settings::{parse, Find, Place};
use elver_sdk::protocol::{Setting, SettingKind};
use elver_sdk::{Error, Result};
use serde::Deserialize;
use serde_json::Value;

pub const ENDINGS: [&str; 4] = [".ndjson", ".jsonl", ".json", ".geojson"];

fn geometry() -> Setting {
    Setting::optional(
        "geometry",
        SettingKind::Text,
        "for GeoJSON, the column the geometry goes in and comes from",
    )
    .default("geometry")
}

pub fn source_settings() -> Vec<Setting> {
    let options = ["auto", "json", "lines", "array", "geojson"].map(String::from).to_vec();
    let own = vec![
        Setting::optional(
            "format",
            SettingKind::Choice { options },
            "json records (lines or an array of them), or GeoJSON features; auto reads .geojson files as GeoJSON",
        )
        .default("auto"),
        Setting::optional(
            "records",
            SettingKind::Text,
            "the keys that lead to the list of records, like data.items",
        ),
        geometry(),
    ];
    [Find::which("data/orders-*.json"), own, Find::typing(false)].concat()
}

pub fn sink_settings() -> Vec<Setting> {
    let options = ["lines", "array", "geojson"].map(String::from).to_vec();
    let own = vec![
        Place::path(".json"),
        Setting::optional(
            "format",
            SettingKind::Choice { options },
            "an object on each line, one array of objects, or a GeoJSON FeatureCollection",
        )
        .default("lines"),
        geometry(),
        Place::compression(),
    ];
    [own, Place::layout()].concat()
}

/// How a file is read, before its name is known.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Reading {
    #[default]
    Auto,
    Json,
    /// One object on each line, as the sink writes them. Saved bad rows are read with the
    /// sink's settings, so these names mean the same on both sides.
    Lines,
    /// One array of objects.
    Array,
    Geojson,
}

#[derive(Deserialize)]
struct Source {
    #[serde(default)]
    format: Reading,
    records: Option<String>,
    #[serde(default = "geometry_name")]
    geometry: String,
}

fn geometry_name() -> String {
    "geometry".into()
}

/// How files are read.
#[derive(Debug, Clone)]
pub struct Read {
    pub records: Vec<String>,
    pub format: Reading,
    pub geometry: String,
}

impl Read {
    pub fn new(config: &Value) -> Result<Self> {
        let raw: Source = parse(config)?;
        let path = raw.records.filter(|p| !p.is_empty()).unwrap_or_default();
        let records: Vec<String> = match path.as_str() {
            "" => vec![],
            path => path.split('.').map(String::from).collect(),
        };
        if records.iter().any(String::is_empty) {
            return Err(Error::config("records must be keys with dots between them: data.items"));
        }
        if raw.format == Reading::Lines && !records.is_empty() {
            return Err(Error::config(
                "records and format: lines cannot be set together; the list that records leads to is \
                 in a document, not on lines",
            ));
        }
        if raw.format == Reading::Geojson && !records.is_empty() {
            return Err(Error::config(
                "records and format: geojson cannot be set together; GeoJSON features are the \
                 records",
            ));
        }
        if raw.geometry.is_empty() || raw.geometry == "id" {
            return Err(Error::config(
                "geometry must be the name of a column, and not \"id\", which is the feature id",
            ));
        }
        Ok(Self { records, format: raw.format, geometry: raw.geometry })
    }

    /// Is this file read as GeoJSON? With `auto`, its name decides.
    pub fn geojson(&self, name: &str) -> bool {
        match self.format {
            Reading::Geojson => true,
            Reading::Json | Reading::Lines | Reading::Array => false,
            Reading::Auto => {
                let plain = name.strip_suffix(".gz").or_else(|| name.strip_suffix(".zst"));
                plain.unwrap_or(name).ends_with(".geojson")
            }
        }
    }

    /// Whether records are in a list, where the format says so.
    pub fn list(&self) -> Option<bool> {
        match self.format {
            Reading::Lines => Some(false),
            Reading::Array => Some(true),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Shape {
    Lines,
    Array,
    Geojson,
}

#[derive(Deserialize)]
struct Sink {
    format: Shape,
    #[serde(default = "geometry_name")]
    geometry: String,
}

pub fn shape(config: &Value) -> Result<(Shape, String)> {
    let raw: Sink = parse(config)?;
    if raw.geometry.is_empty() || raw.geometry == "id" {
        return Err(Error::config(
            "geometry must be the name of a column, and not \"id\", which is the feature id",
        ));
    }
    Ok((raw.format, raw.geometry))
}
