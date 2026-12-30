//! JSON files as a source and a sink. See README.md for how files and streams belong together.

mod config;
mod format;
mod geo;
mod input;
mod parse;
mod source;

use elver_files::settings::{Find, Place, Writing};
use elver_files::text::Text;
use elver_sdk::protocol::Capabilities;
use elver_sdk::{Config, Connector, Result, Sink, Source};
use serde_json::Value;
use std::process::ExitCode;

fn main() -> ExitCode {
    elver_files::serve(Json)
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
        elver_files::capabilities(config::source_settings(), config::sink_settings())
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        let reads = Find::each(config, |c| Ok(source::Json { config: config::Read::new(c)? }))?;
        Ok(Box::new(elver_files::source::Files(reads)))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Writing::sink(config, writing)
    }
    fn errors(&self, config: &Config) -> Result<Box<dyn Sink>> {
        // Bad rows are not features.
        Writing::errors(config, |c| {
            let mut writing = writing(c)?;
            let shape = &mut writing.format.0.shape;
            if *shape == config::Shape::Geojson {
                *shape = config::Shape::Lines;
            }
            Ok(writing)
        })
    }
    fn saved(&self, config: &Config) -> Result<Box<dyn Source>> {
        let reads = Find::each(&Place::saved(config, &config::ENDINGS)?, |c| {
            let mut config = config::Read::new(c)?;
            if config.format == config::Reading::Geojson {
                config.format = config::Reading::Lines;
            }
            Ok(source::Json { config })
        })?;
        Ok(Box::new(elver_files::source::Files(reads)))
    }
}

fn writing(c: &Value) -> Result<Writing<Text<format::Format>>> {
    let (shape, geometry) = config::shape(c)?;
    let format = Text(format::Format { shape, geometry });
    Ok(Writing { place: Place::new(c, &config::ENDINGS)?, format })
}
