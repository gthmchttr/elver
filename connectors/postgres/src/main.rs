//! PostgreSQL 15 to 19, as a source and a sink. See docs/connectors.md for the rules.

mod catalog;
mod decode;
mod numeric;
mod settings;
mod source;
mod tls;
mod types;
mod wire;

use elver_sdk::protocol::{Capabilities, Feature};
use elver_sdk::{serve, Connector, Result, Sink, Source};
use serde_json::Value;
use settings::Settings;
use std::process::ExitCode;

fn main() -> ExitCode {
    serve(Postgres)
}

struct Postgres;

impl Connector for Postgres {
    fn name(&self) -> &str {
        "postgres"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        let c = Capabilities { source_settings: settings::connection(), ..Capabilities::default() };
        c.limit(Feature::Resume, "not yet")
    }
    fn source(&self, config: Value) -> Result<Box<dyn Source>> {
        Ok(Box::new(source::PostgresSource { settings: Settings::new(&config)? }))
    }
    fn sink(&self, _: Value) -> Result<Box<dyn Sink>> {
        Err(elver_sdk::Error::config("not yet"))
    }
}
