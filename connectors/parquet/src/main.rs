//! Parquet files as a source and a sink. See README.md for how files and streams belong together.

mod config;
mod convert;
mod nested;
mod sink;
mod source;

use elver_files::settings::{Find, Place};
use elver_sdk::protocol::{Capabilities, Feature};
use elver_sdk::{serve, Config, Connector, Error, Result, Sink, Source};
use parquet::errors::ParquetError;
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
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        Ok(Box::new(source::Parquet(Find::each(config, config::nanoseconds)?)))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Ok(Box::new(elver_files::sink::Files(config.each(config::sink)?)))
    }
    fn errors(&self, config: &Config) -> Result<Box<dyn Sink>> {
        let writes = config.each(|c| Ok(config::sink(c)?.for_errors()))?;
        Ok(Box::new(elver_files::sink::Files(writes)))
    }
    fn saved(&self, config: &Config) -> Result<Box<dyn Source>> {
        self.source(&Place::saved(config, &config::ENDINGS)?)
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
