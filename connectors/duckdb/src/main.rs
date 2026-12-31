//! DuckDB 2.x database files, as a source and a sink. See docs/connectors.md for the rules.

mod db;
mod sink;
mod source;
mod types;

use elver_sdk::protocol::{settings::Setting, settings::SettingKind, Capabilities, Feature};
use elver_sdk::sql::{Infinite, Where};
use elver_sdk::{serve, Config, Connector, Result, Sink, Source};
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
                Setting::required("path", Text, "the database file").shared(),
                Setting::optional(
                    "memory_limit",
                    Text,
                    "most memory DuckDB may use, such as 4GB; by default 80% of the machine's",
                )
                .shared(),
                Setting::optional("threads", Int, "threads DuckDB uses; by default one per core")
                    .at_least(1)
                    .shared(),
            ]
        };
        let mut source_settings = settings();
        source_settings.push(Where::setting());
        source_settings.extend(Infinite::settings());
        let capabilities = Capabilities {
            source_settings,
            sink_settings: settings(),
            default_namespace: Some("main".into()),
            ..Capabilities::default()
        };
        capabilities.limit(
            Feature::Resume,
            "DuckDB keeps no change log to continue from; use a cursor column",
        )
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        Ok(Box::new(source::DuckDbSource {
            settings: db::Settings::new(config.all()?)?,
            filters: config.each(Where::read)?,
            infinite: Infinite::read(config)?,
        }))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Ok(Box::new(sink::DuckDbSink::new(db::Settings::new(config.all()?)?)))
    }
}
