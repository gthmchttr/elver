//! JSON files as a source and a sink. See README.md for how files and streams belong together.

mod config;
mod format;
mod input;
mod parse;
mod source;

use elver_files::settings::{Find, Place};
use elver_files::text::Text;
use elver_sdk::protocol::{Capabilities, Feature};
use elver_sdk::{serve, Connector, Result, Sink, Source};
use serde_json::Value;
use std::process::ExitCode;

fn main() -> ExitCode {
    serve(Json)
}

struct Json;

impl Connector for Json {
    fn name(&self) -> &str {
        "json"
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
        let format = source::Json { config: config::Read::new(&config)? };
        Ok(Box::new(elver_files::source::Files { find: Find::new(&config)?, format }))
    }
    fn sink(&self, config: Value) -> Result<Box<dyn Sink>> {
        let place = Place::new(&config, &config::ENDINGS)?;
        let format = Text(format::Format { shape: config::shape(&config)? });
        Ok(Box::new(elver_files::sink::Files { place, format }))
    }
    fn errors(&self, config: Value) -> Result<Box<dyn Sink>> {
        let place = Place::new(&config, &config::ENDINGS)?;
        let format = Text(format::Format { shape: config::shape(&config)? });
        Ok(Box::new(elver_files::sink::Files { place: place.for_errors(), format }))
    }
    fn saved(&self, config: Value) -> Result<Box<dyn Source>> {
        self.source(Place::saved(config, &config::ENDINGS)?)
    }
}
