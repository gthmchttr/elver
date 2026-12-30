//! Parquet files as a source and a sink. See README.md for how files and streams belong together.

mod config;
mod geo;
mod input;
mod sink;
mod source;

use elver_files::settings::{Find, Place, Writing};
use elver_files::typed::{Files, Nanoseconds};
use elver_sdk::protocol::Capabilities;
use elver_sdk::{Config, Connector, Error, Result, Sink, Source};
use parquet::errors::ParquetError;
use std::process::ExitCode;

fn main() -> ExitCode {
    elver_files::serve(Parquet)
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
        elver_files::capabilities(config::source_settings(), config::sink_settings())
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        Ok(Box::new(Files::<source::Parquet>::new(Find::each(config, Nanoseconds::read)?)))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Writing::sink(config, config::sink)
    }
    fn errors(&self, config: &Config) -> Result<Box<dyn Sink>> {
        // Bad rows have no geometry column, so their files do not claim to be GeoParquet.
        Writing::errors(config, |config| {
            let mut writing = config::sink(config)?;
            writing.format.geometry = None;
            Ok(writing)
        })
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
