//! Microsoft SQL Server 2017 and newer, as a source and a sink. See docs/connectors.md for the
//! rules.

mod catalog;
mod changes;
mod connection;
mod decode;
mod encode;
mod settings;
mod sink;
mod source;
mod table;
mod types;
mod wire;

use elver_sdk::protocol::settings::{Setting, SettingKind};
use elver_sdk::protocol::Capabilities;
use elver_sdk::sql::Where;
use elver_sdk::{serve, Config, Connector, Result, Sink, Source};
use settings::Settings;
use source::Consistency;
use std::process::ExitCode;

fn main() -> ExitCode {
    serve(SqlServer)
}

struct SqlServer;

impl Connector for SqlServer {
    fn name(&self) -> &str {
        "sqlserver"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        let mut source_settings = Settings::list();
        let options = ["snapshot", "lock", "none"].map(String::from).to_vec();
        source_settings.extend([
            Where::setting(),
            Setting::optional(
                "types",
                SettingKind::Json,
                "types to read columns as, by their names: text for any column, a wider whole \
                 number for a whole number, json for text, timestamptz for a DATETIME2 in UTC",
            ),
            Setting::optional(
                "consistency",
                SettingKind::Choice { options },
                "how all rows are from one moment: snapshot needs ALLOW_SNAPSHOT_ISOLATION in the \
                 database, lock keeps others from writing meanwhile, none lets rows be missing or \
                 double; default snapshot",
            ),
            Setting::optional(
                "read_only",
                SettingKind::Bool,
                "ask an availability group for a copy that may only be read; default false",
            ),
        ]);
        let mut sink_settings = Settings::list();
        sink_settings.push(
            Setting::optional(
                "lock_timeout",
                SettingKind::Int,
                "seconds to wait for others to release the target; default 300",
            )
            .between(1, 86_400),
        );
        Capabilities {
            source_settings,
            sink_settings,
            max_readers: Some(source::LANES as u32),
            default_namespace: Some(settings::SCHEMA.into()),
            ..Capabilities::default()
        }
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        let options = config
            .each(|c| Ok(source::Options { filter: Where::read(c)?, types: types::chosen(c)? }))?;
        let all = config.all()?;
        let consistency = match all["consistency"].as_str() {
            Some("lock") => Consistency::Lock,
            Some("none") => Consistency::None,
            _ => Consistency::Snapshot,
        };
        let settings = Settings::new(all)?;
        Ok(Box::new(source::SqlServerSource { settings, consistency, options }))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        let timeouts = config.each(|c| Ok(c["lock_timeout"].as_i64().unwrap_or(300)))?;
        Ok(Box::new(sink::SqlServerSink { settings: Settings::new(config.all()?)?, timeouts }))
    }
}
