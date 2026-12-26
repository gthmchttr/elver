//! SQLite database files, as a source and a sink. See docs/connectors.md for the rules.

mod db;
mod ddl;
mod sink;
mod source;
mod types;

use elver_sdk::protocol::{settings::Setting, settings::SettingKind, Capabilities, Feature};
use elver_sdk::{serve, Config, Connector, Result, Sink, Source};
use std::process::ExitCode;

fn main() -> ExitCode {
    serve(Sqlite)
}

struct Sqlite;

/// Each reader holds a connection of its own from the moment the read is opened.
fn readers() -> u32 {
    std::thread::available_parallelism().map_or(4, |n| n.get()).clamp(1, 16) as u32
}

impl Connector for Sqlite {
    fn name(&self) -> &str {
        "sqlite"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        use SettingKind::{Int, Json, Text};
        let settings = || {
            vec![
                Setting::required("path", Text, "the database file").shared(),
                Setting::optional(
                    "busy_timeout",
                    Int,
                    "seconds to wait while another program holds the database",
                )
                .default(10)
                .at_least(0)
                .shared(),
            ]
        };
        let mut source_settings = settings();
        source_settings.push(Setting::optional(
            "types",
            Json,
            "types of columns, overriding their declarations, as {\"column\": \"type\"}, or \
             \"table.column\" for one table",
        ));
        source_settings.push(elver_sdk::sql::Where::setting());
        let capabilities = Capabilities {
            source_settings,
            sink_settings: settings(),
            max_readers: Some(readers()),
            // SQLite lets one connection write at a time.
            max_writers: Some(1),
            default_namespace: Some("main".into()),
            flat: true,
            ..Capabilities::default()
        };
        capabilities.limit(
            Feature::Resume,
            "SQLite keeps no change log to continue from; use a cursor column",
        )
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        Ok(Box::new(source::SqliteSource::new(config, readers())?))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Ok(Box::new(sink::SqliteSink(db::Settings::new(config.all()?)?)))
    }
}
