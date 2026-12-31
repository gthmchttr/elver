//! PostgreSQL 15 to 19, as a source and a sink. See docs/connectors.md for the rules.

mod bind;
mod catalog;
mod cdc;
mod changes;
mod decode;
mod encode;
mod numeric;
mod raw;
mod settings;
mod sink;
mod source;
mod text;
mod types;
mod wire;

use elver_sdk::protocol::settings::{Setting, SettingKind};
use elver_sdk::protocol::Capabilities;
use elver_sdk::sql::{Infinite, Where};
use elver_sdk::{serve, Config, Connector, Result, Sink, Source};
use settings::{Settings, POSTGRES};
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
        let mut source_settings = POSTGRES.settings();
        source_settings.extend([
            Where::setting(),
            Setting::optional(
                "publication",
                SettingKind::Text,
                "for reading changes: a publication that you made; by default Elver makes its own",
            )
            .shared(),
            Setting::optional(
                "keep_dropped_partitions",
                SettingKind::Bool,
                "for reading changes: rows of a partition that was dropped or detached stay in the \
                 destination; by default that is an error",
            ),
        ]);
        source_settings.extend(Infinite::settings());
        let mut sink_settings = POSTGRES.settings();
        sink_settings.extend([
            Setting::optional(
                "json_type",
                SettingKind::Choice { options: vec!["json".into(), "jsonb".into()] },
                "type of new JSON columns: json keeps every byte, jsonb is faster to search but \
                 drops duplicate keys and spaces; default json",
            ),
            Setting::optional(
                "lock_timeout",
                SettingKind::Int,
                "seconds a statement may wait for others to release the target; default 300",
            )
            .between(1, 86_400),
        ]);
        let default_namespace = Some("public".into());
        Capabilities {
            source_settings,
            sink_settings,
            default_namespace,
            ..Capabilities::default()
        }
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        Ok(Box::new(source::PostgresSource {
            settings: Settings::new(config.all()?)?,
            filters: config.each(Where::read)?,
            changes: cdc::Options {
                infinite: Infinite::read(config)?,
                publication: config.all()?["publication"].as_str().map(Into::into),
                keep_dropped_partitions: config
                    .each(|c| Ok(c["keep_dropped_partitions"] == true))?,
            },
        }))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Ok(Box::new(sink::PostgresSink {
            settings: Settings::new(config.all()?)?,
            tables: config.each(|c| {
                Ok(sink::Options {
                    jsonb: c["json_type"] == "jsonb",
                    lock_timeout: c["lock_timeout"].as_i64().unwrap_or(300),
                })
            })?,
        }))
    }
}
