//! MySQL 8.0 and MariaDB 10.11 and newer, as a source and a sink. See docs/connectors.md for the
//! rules.

mod catalog;
mod decode;
mod encode;
mod load;
mod login;
mod raw;
mod settings;
mod sink;
mod source;
mod table;
mod time;
mod types;
mod wire;

use elver_sdk::protocol::settings::{Setting, SettingKind};
use elver_sdk::protocol::{Capabilities, Feature};
use elver_sdk::sql::Where;
use elver_sdk::{serve, Config, Connector, Result, Sink, Source};
use settings::Settings;
use std::process::ExitCode;

fn main() -> ExitCode {
    serve(MySql)
}

struct MySql;

fn choice(name: &str, options: &[&str], help: &str) -> Setting {
    let options = options.iter().map(|o| o.to_string()).collect();
    Setting::optional(name, SettingKind::Choice { options }, help)
}

impl Connector for MySql {
    fn name(&self) -> &str {
        "mysql"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        let mut source_settings = Settings::list();
        source_settings.extend([
            Where::setting(),
            Setting::optional(
                "types",
                SettingKind::Json,
                "types to read columns as, by their names: text for any column, a whole number for \
                 TINYINT(1), timestamptz for a DATETIME in UTC",
            ),
            choice(
                "zero_dates",
                &["reject", "as_null"],
                "what a date without a day or month is, such as 0000-00-00: a bad row or null; \
                 default reject",
            ),
        ]);
        let mut sink_settings = Settings::list();
        sink_settings.extend([
            choice(
                "bulk",
                &["auto", "load_data", "insert"],
                "how rows go in: load_data is the fastest and needs local_infile on the server, \
                 insert always works; default auto, which takes what the server allows",
            ),
            choice(
                "json_type",
                &["json", "longtext"],
                "type of new JSON columns: json is checked and faster to search, but MySQL sorts \
                 its keys and rounds long numbers; longtext keeps every byte; default json",
            ),
            Setting::optional(
                "lock_timeout",
                SettingKind::Int,
                "seconds to wait for others to release the target; default 300",
            )
            .between(1, 86_400),
        ]);
        let capabilities = Capabilities {
            source_settings,
            sink_settings,
            max_readers: Some(source::LANES as u32),
            default_in_settings: true,
            ..Capabilities::default()
        };
        capabilities.limit(Feature::Resume, source::NO_RESUME)
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        let options = config.each(|c| {
            Ok(source::Options {
                filter: Where::read(c)?,
                types: types::chosen(c)?,
                zero_is_null: c["zero_dates"] == "as_null",
            })
        })?;
        Ok(Box::new(source::MySqlSource { settings: Settings::new(config.all()?)?, options }))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn Sink>> {
        let tables = config.each(|c| {
            Ok(sink::Options {
                json_as_text: c["json_type"] == "longtext",
                bulk: match c["bulk"].as_str() {
                    Some("load_data") => sink::Bulk::LoadData,
                    Some("insert") => sink::Bulk::Insert,
                    _ => sink::Bulk::Auto,
                },
                lock_timeout: c["lock_timeout"].as_i64().unwrap_or(300),
            })
        })?;
        Ok(Box::new(sink::MySqlSink { settings: Settings::new(config.all()?)?, tables }))
    }
}
