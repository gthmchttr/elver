//! The settings, as users write them.

use elver_files::settings::{parse, Find, Place};
use elver_sdk::protocol::{Setting, SettingKind};
use elver_sdk::{Error, Result};
use serde::Deserialize;
use serde_json::Value;

pub const ENDINGS: [&str; 3] = [".ndjson", ".jsonl", ".json"];

pub fn source_settings() -> Vec<Setting> {
    let records = Setting::optional(
        "records",
        SettingKind::Text,
        "the keys that lead to the list of records, like data.items",
    );
    [Find::which("data/orders-*.json"), vec![records], Find::typing(false)].concat()
}

pub fn sink_settings() -> Vec<Setting> {
    let options = ["lines", "array"].map(String::from).to_vec();
    let own = vec![
        Place::path(".json"),
        Setting::optional(
            "format",
            SettingKind::Choice { options },
            "an object on each line, or one array of objects",
        )
        .default("lines"),
        Place::compression(),
    ];
    [own, Place::layout()].concat()
}

#[derive(Deserialize)]
struct Source {
    records: Option<String>,
}

/// How files are read.
#[derive(Debug, Clone)]
pub struct Read {
    pub records: Vec<String>,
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
        Ok(Self { records })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Shape {
    Lines,
    Array,
}

#[derive(Deserialize)]
struct Sink {
    format: Shape,
}

pub fn shape(config: &Value) -> Result<Shape> {
    Ok(parse::<Sink>(config)?.format)
}
