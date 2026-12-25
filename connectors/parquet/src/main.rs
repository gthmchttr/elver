//! Parquet files as a source and a sink. See README.md for how files and streams belong together.

mod config;
mod convert;
mod nested;
mod sink;
mod source;

use elver_files::settings::Find;
use elver_files::settings::Place;
use elver_sdk::protocol::{Capabilities, Feature};
use elver_sdk::{serve, Connector, Error, Result, Sink, Source};
use parquet::errors::ParquetError;
use serde_json::Value;
use std::process::ExitCode;

fn main() -> ExitCode {
    serve(Parquet)
}

struct Parquet;

impl Connector for Parquet {
    fn name(&self) -> &str {
        "parquet"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        let caps = Capabilities {
            source_settings: config::source_settings(),
            sink_settings: config::sink_settings(),
            ..Capabilities::default()
        };
        caps.limit(Feature::Merge, "files have no keys, so a row cannot be found and changed")
            .limit(Feature::Deletes, "files have no keys, so a row cannot be found and removed")
            .limit(
                Feature::CommitTogether,
                "every stream has its own files, and a file system changes one name at a time",
            )
    }
    fn source(&self, config: Value) -> Result<Box<dyn Source>> {
        let nanoseconds = config::nanoseconds(&config)?;
        Ok(Box::new(source::Parquet { find: Find::new(&config)?, nanoseconds }))
    }
    fn sink(&self, config: Value) -> Result<Box<dyn Sink>> {
        let (place, format) = config::sink(config)?;
        Ok(Box::new(elver_files::sink::Files { place, format }))
    }
    fn errors(&self, config: Value) -> Result<Box<dyn Sink>> {
        let (place, format) = config::sink(config)?;
        Ok(Box::new(elver_files::sink::Files { place: place.for_errors(), format }))
    }
    fn saved(&self, config: Value) -> Result<Box<dyn Source>> {
        self.source(Place::saved(config, &config::ENDINGS)?)
    }
}

/// An error of the Parquet library, which hides those of the system in it.
fn failed(e: ParquetError) -> Error {
    match e {
        ParquetError::External(inner) => match inner.downcast::<std::io::Error>() {
            Ok(io) => Error::from(*io),
            Err(other) => Error::fatal(other.to_string()),
        },
        other => Error::fatal(other.to_string()),
    }
}
