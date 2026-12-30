//! Fixed-width and logfmt files as a source and a sink: a row on each line. See README.md for how
//! files and streams belong together.

mod config;
mod fixed;
mod logfmt;

use config::Kind;
use elver_files::settings::{Find, Place, Writing};
use elver_files::text::{self, Text};
use elver_sdk::protocol::Capabilities;
use elver_sdk::{Config, Connector, Result, Sink, Source};
use serde_json::Value;
use std::process::ExitCode;

fn main() -> ExitCode {
    elver_files::serve(Lines)
}

struct Lines;

impl Connector for Lines {
    fn name(&self) -> &str {
        "lines"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        elver_files::capabilities(config::source_settings(), config::sink_settings())
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        Ok(match Kind::of_all(config)? {
            Kind::Fixed => {
                let reads =
                    Find::each(config, |c| Ok(fixed::Fixed { config: config::Fixed::new(c)? }))?;
                Box::new(elver_files::source::Files(reads))
            }
            Kind::Logfmt => {
                let reads =
                    Find::each(config, |c| Ok(logfmt::Logfmt { config: config::Logfmt::new(c)? }))?;
                Box::new(elver_files::source::Files(reads))
            }
        })
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        match Kind::of_all(config)? {
            Kind::Fixed => Writing::sink(config, |c| {
                writing(c, &config::FIXED, fixed::Writer::new(config::FixedOut::new(c)?))
            }),
            Kind::Logfmt => Writing::sink(config, |c| logfmt_writing(c, false)),
        }
    }
    fn errors(&self, config: &Config) -> Result<Box<dyn Sink>> {
        // A bad row can be longer than any column, so both formats save them as logfmt. Every
        // line names every column, so that reading them back finds all, in their order.
        match Kind::of_all(config)? {
            Kind::Fixed => Writing::errors(config, |c| logfmt_writing(&config::as_logfmt(c), true)),
            Kind::Logfmt => Writing::errors(config, |c| logfmt_writing(c, true)),
        }
    }
    fn saved(&self, config: &Config) -> Result<Box<dyn Source>> {
        let saved = match Kind::of_all(config)? {
            Kind::Fixed => {
                let saved = Place::saved(config, &config::FIXED)?;
                let logfmt = config::as_logfmt(saved.all()?);
                Config::from_value(logfmt).with_storage((**config.storage()).clone())
            }
            Kind::Logfmt => Place::saved(config, &config::LOGFMT)?,
        };
        self.source(&saved)
    }
}

fn writing<F: text::Format>(
    c: &Value,
    endings: &[&str],
    format: Result<F>,
) -> Result<Writing<Text<F>>> {
    Ok(Writing { place: Place::new(c, endings)?, format: Text(format?) })
}

fn logfmt_writing(c: &Value, every_key: bool) -> Result<Writing<Text<logfmt::Writer>>> {
    writing(c, &config::LOGFMT, logfmt::Writer::new(c, every_key))
}
