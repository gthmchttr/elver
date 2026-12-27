//! MySQL 8.0 and MariaDB 10.6 and newer, as a source and a sink. See docs/connectors.md for the
//! rules.

mod catalog;
mod decode;
mod login;
mod raw;
mod settings;
mod source;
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
        let capabilities = Capabilities {
            source_settings,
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
    fn sink(&self, _config: &Config) -> Result<Box<dyn Sink>> {
        Err(elver_sdk::Error::fatal("no"))
    }
}
