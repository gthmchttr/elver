//! DuckDB 2.x database files, as a source and a sink. See docs/connectors.md for the rules.

mod db;
mod sink;
mod source;
mod types;

use elver_sdk::protocol::{settings::Setting, settings::SettingKind, Capabilities, Feature};
use elver_sdk::{serve, Connector, Result, Sink, Source};
use serde_json::Value;
use std::process::ExitCode;

fn main() -> ExitCode {
    serve(DuckDb)
}

struct DuckDb;

impl Connector for DuckDb {
    fn name(&self) -> &str {
        "duckdb"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        let settings = || {
            use SettingKind::{Int, Text};
            vec![
                Setting::required("path", Text, "the database file"),
                Setting::optional(
                    "memory_limit",
                    Text,
                    "most memory DuckDB may use, such as 4GB; by default 80% of the machine's",
                ),
                Setting::optional("threads", Int, "threads DuckDB uses; by default one per core"),
            ]
        };
        let capabilities = Capabilities {
            source_settings: settings(),
            sink_settings: settings(),
            ..Capabilities::default()
        };
        capabilities.limit(
            Feature::Resume,
            "DuckDB keeps no change log to continue from; use a cursor column",
        )
    }
    fn source(&self, config: Value) -> Result<Box<dyn Source>> {
        Ok(Box::new(source::DuckDbSource(db::Settings::new(&config)?)))
    }
    fn sink(&self, config: Value) -> Result<Box<dyn Sink>> {
        Ok(Box::new(sink::DuckDbSink(db::Settings::new(&config)?)))
    }
}
