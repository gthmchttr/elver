//! Arrow IPC files as a source and a sink. See README.md for how files and streams belong
//! together.

mod config;
mod convert;
mod input;
mod nested;
mod sink;
mod source;

use elver_files::settings::{Find, Place, Writing};
use elver_sdk::protocol::Capabilities;
use elver_sdk::{serve, Config, Connector, Result, Sink, Source};
use std::process::ExitCode;

fn main() -> ExitCode {
    serve(Arrow)
}

struct Arrow;

impl Connector for Arrow {
    fn name(&self) -> &str {
        "arrow"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        elver_files::capabilities(config::source_settings(), config::sink_settings())
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        Ok(Box::new(source::Arrow(Find::each(config, config::nanoseconds)?)))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Writing::sink(config, config::sink)
    }
    fn errors(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Writing::errors(config, config::sink)
    }
    fn saved(&self, config: &Config) -> Result<Box<dyn Source>> {
        self.source(&Place::saved(config, &config::ENDINGS)?)
    }
}
