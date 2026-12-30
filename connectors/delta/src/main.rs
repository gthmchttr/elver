//! Delta Lake tables as a source and a sink. See README.md for how tables and streams belong
//! together.

mod config;
mod engine;
mod merge;
mod plan;
mod sink;
mod source;
mod table;
mod types;
mod write;

use config::{Reading, Settings};
use elver_sdk::protocol::{Capabilities, Feature};
use elver_sdk::{Config, Connector, Result, Sink, Source};
use std::process::ExitCode;

fn main() -> ExitCode {
    elver_sdk::serve(Delta)
}

struct Delta;

impl Connector for Delta {
    fn name(&self) -> &str {
        "delta"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        let (source_settings, sink_settings) = (config::source_settings(), config::sink_settings());
        Capabilities { source_settings, sink_settings, storage: true, ..Capabilities::default() }
            .limit(Feature::CommitTogether, "every Delta table has a log of its own")
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        Ok(Box::new(source::Source(Reading::each(config, false)?)))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Ok(Box::new(sink::Sink(Settings::each(config, false)?)))
    }
    fn errors(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Ok(Box::new(sink::Sink(Settings::each(config, true)?)))
    }
    fn saved(&self, config: &Config) -> Result<Box<dyn Source>> {
        Ok(Box::new(source::Source(Reading::each(config, true)?)))
    }
}
