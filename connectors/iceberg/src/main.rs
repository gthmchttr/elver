//! Apache Iceberg tables as a source and a sink. See README.md for how tables and streams belong
//! together.

mod catalog;
mod config;
mod deletes;
mod files;
mod manifest;
mod plan;
mod sink;
mod source;
mod spec;
mod table;
mod transform;
mod types;
mod values;
mod write;

use config::{Reading, Settings};
use elver_sdk::protocol::{Capabilities, Feature};
use elver_sdk::{Config, Connector, Result, Sink, Source};
use std::process::ExitCode;

fn main() -> ExitCode {
    elver_sdk::serve(Iceberg)
}

struct Iceberg;

impl Connector for Iceberg {
    fn name(&self) -> &str {
        "iceberg"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        let (source_settings, sink_settings) = (config::source_settings(), config::sink_settings());
        let notice = "beta: tried with the test catalog of Apache Iceberg, and not yet with others";
        let notice = Some(notice.into());
        Capabilities {
            source_settings,
            sink_settings,
            notice,
            storage: true,
            ..Capabilities::default()
        }
        .limit(Feature::CommitTogether, "a commit of an Iceberg catalog is about one table")
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        Ok(Box::new(source::Source(Reading::each(config)?)))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Ok(Box::new(sink::Sink(Settings::each(config, false)?)))
    }
    fn errors(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Ok(Box::new(sink::Sink(Settings::each(config, true)?)))
    }
    fn saved(&self, config: &Config) -> Result<Box<dyn Source>> {
        Ok(Box::new(source::Source(Reading::each(config)?)))
    }
}
