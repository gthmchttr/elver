//! CSV files as a source and a sink. See README.md for how files and streams belong together.

mod config;
mod format;
mod input;
mod source;
mod split;
mod token;
mod value;

use elver_files::settings::{Find, Place, Writing};
use elver_files::text::Text;
use elver_sdk::protocol::{errors_schema, Capabilities};
use elver_sdk::{Config, Connector, Result, Sink, Source};
use serde_json::Value;
use std::process::ExitCode;

fn main() -> ExitCode {
    elver_files::serve(Csv)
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
        elver_files::capabilities(config::source_settings(), config::sink_settings())
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        let reads = Find::each(config, |c| Ok(source::Csv { config: config::Read::new(c)? }))?;
        Ok(Box::new(elver_files::source::Files(reads)))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Writing::sink(config, writing)
    }
    fn errors(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Writing::errors(config, writing)
    }
    fn saved(&self, config: &Config) -> Result<Box<dyn Source>> {
        let config = Place::saved(config, &config::ENDINGS)?.map(|config| {
            let mut config = config.clone();
            if config["header"] == false {
                let names = errors_schema().fields.into_iter().map(|f| f.name);
                config["columns"] = names.collect::<Vec<_>>().into();
            }
            Ok(config)
        })?;
        self.source(&config)
    }
}

fn writing(c: &Value) -> Result<Writing<Text<format::Format>>> {
    let format = Text(format::Format::new(&config::Write::new(c)?));
    Ok(Writing { place: Place::new(c, &config::ENDINGS)?, format })
}
