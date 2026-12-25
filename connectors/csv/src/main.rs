//! CSV files as a source and a sink. See README.md for how files and streams belong together.

mod config;
mod format;
mod input;
mod source;
mod split;
mod token;
mod value;

use elver_files::settings::{Find, Place};
use elver_files::text::Text;
use elver_sdk::protocol::{errors_schema, Capabilities, Feature};
use elver_sdk::{serve, Connector, Result, Sink, Source};
use serde_json::Value;
use std::process::ExitCode;

fn main() -> ExitCode {
    serve(Csv)
}

struct Csv;

impl Connector for Csv {
    fn name(&self) -> &str {
        "csv"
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
        let format = source::Csv { config: config::Read::new(&config)? };
        Ok(Box::new(elver_files::source::Files { find: Find::new(&config)?, format }))
    }
    fn sink(&self, config: Value) -> Result<Box<dyn Sink>> {
        let place = Place::new(&config, &config::ENDINGS)?;
        let format = Text(format::Format::new(&config::Write::new(&config)?));
        Ok(Box::new(elver_files::sink::Files { place, format }))
    }
    fn errors(&self, config: Value) -> Result<Box<dyn Sink>> {
        let place = Place::new(&config, &config::ENDINGS)?;
        let format = Text(format::Format::new(&config::Write::new(&config)?));
        Ok(Box::new(elver_files::sink::Files { place: place.for_errors(), format }))
    }
    fn saved(&self, config: Value) -> Result<Box<dyn Source>> {
        let mut config = Place::saved(config, &config::ENDINGS)?;
        if config["header"] == false {
            let names = errors_schema().fields.into_iter().map(|f| f.name);
            config["columns"] = names.collect::<Vec<_>>().into();
        }
        self.source(config)
    }
}
