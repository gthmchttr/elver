//! Avro files as a source and a sink. See README.md for how files and streams belong together.

mod config;
mod ocf;
mod sink;
mod source;

use elver_files::settings::{Find, Place, Writing};
use elver_files::typed::{Files, Nanoseconds};
use elver_sdk::protocol::Capabilities;
use elver_sdk::{Config, Connector, Result, Sink, Source};
use std::process::ExitCode;

fn main() -> ExitCode {
    // What the library takes at most to decompress a block. Its buffer grows in steps, so the
    // memory it needs for that can be twice as much.
    apache_avro::util::max_allocation_bytes(ocf::MAX_BLOCK as usize);
    elver_files::serve(Avro)
}

struct Avro;

impl Connector for Avro {
    fn name(&self) -> &str {
        "avro"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        elver_files::capabilities(config::source_settings(), config::sink_settings())
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        Ok(Box::new(Files::<source::Avro>::new(Find::each(config, Nanoseconds::read)?)))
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
