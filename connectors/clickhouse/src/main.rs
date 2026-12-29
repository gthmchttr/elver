//! ClickHouse, as a source and a sink, over its HTTP interface. See
//! docs/connectors.md for the rules and this connector's README for the semantics.

mod catalog;
mod client;
mod lease;
mod settings;
mod sink;
mod source;
mod types;

use elver_sdk::protocol::settings::{Setting, SettingKind};
use elver_sdk::protocol::{Capabilities, Feature};
use elver_sdk::sql::Where;
use elver_sdk::{serve, Config, Connector, Result, Sink, Source};
use settings::Settings;
use std::process::ExitCode;

fn main() -> ExitCode {
    serve(Clickhouse)
}

struct Clickhouse;

impl Connector for Clickhouse {
    fn name(&self) -> &str {
        "clickhouse"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        let mut source_settings = Settings::list();
        source_settings.push(Where::setting());
        let mut sink_settings = Settings::list();
        sink_settings.extend([
            Setting::optional(
                "engine",
                SettingKind::Choice {
                    options: vec!["MergeTree".into(), "ReplacingMergeTree".into()],
                },
                "engine of tables Elver creates; default MergeTree. ReplacingMergeTree \
                 keeps only the last row for each sorting key, eventually",
            ),
            Setting::optional(
                "order_by",
                SettingKind::List,
                "columns a new table is sorted by; default the load's key, or no order",
            ),
            Setting::optional(
                "lock_timeout",
                SettingKind::Int,
                "seconds to wait for another run to release a target; default 300",
            )
            .between(1, 86_400),
        ]);
        Capabilities {
            source_settings,
            sink_settings,
            default_in_settings: true,
            ..Capabilities::default()
        }
        .limit(Feature::Resume, source::NO_RESUME)
        .limit(
            Feature::CommitTogether,
            "ClickHouse has no transactions, so several tables cannot change in one step; \
             each target commits on its own, with its own receipt",
        )
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        Ok(Box::new(source::ClickhouseSource {
            settings: Settings::new(config.all()?)?,
            filters: config.each(Where::read)?,
        }))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        Ok(Box::new(sink::ClickhouseSink {
            settings: Settings::new(config.all()?)?,
            options: config.each(|c| {
                Ok(sink::Options {
                    engine: c["engine"].as_str().map(String::from),
                    order_by: c["order_by"].as_array().map(|all| {
                        all.iter().filter_map(|v| v.as_str().map(String::from)).collect()
                    }),
                    lock_timeout: c["lock_timeout"].as_u64().unwrap_or(300),
                })
            })?,
        }))
    }
}
