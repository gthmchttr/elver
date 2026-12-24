//! PostgreSQL 15 to 19, as a source and a sink. See docs/connectors.md for the rules.

mod catalog;
mod decode;
mod encode;
mod numeric;
mod settings;
mod sink;
mod source;
mod tls;
mod types;
mod wire;

use elver_sdk::protocol::settings::{Setting, SettingKind};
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
        let mut sink_settings = settings::connection();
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
            ),
        ]);
        let c = Capabilities {
            source_settings: settings::connection(),
            sink_settings,
            ..Capabilities::default()
        };
        c.limit(Feature::Resume, "not yet")
    }
    fn source(&self, config: Value) -> Result<Box<dyn Source>> {
        Ok(Box::new(source::PostgresSource { settings: Settings::new(&config)? }))
    }
    fn sink(&self, config: Value) -> Result<Box<dyn Sink>> {
        Ok(Box::new(sink::PostgresSink {
            settings: Settings::new(&config)?,
            json: config["json_type"].as_str().unwrap_or("json").into(),
            lock_timeout: config["lock_timeout"].as_i64().unwrap_or(300).clamp(1, 86_400),
        }))
    }
}
