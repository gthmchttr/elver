//! Reads web APIs that answer in JSON. A connector for one is a description, see [`api`], built
//! into a small program with [`Named`]. The connector `rest` reads the same description from the
//! pipeline file.
//!
//! - [`api`]: what a description says.
//! - `client`: requests, the login, and where it may go.
//! - `pages`: the rows of an answer, and the address of the next one.
//! - `parts`: which requests a read makes, and the position after them.
//! - `source`: reading, from one view that is fetched when it is opened.

pub mod api;
pub mod client;
mod pages;
mod parts;
mod source;

pub use elver_sdk::serve;
pub use reqwest::Url;
pub use source::Web;

use chrono::{Datelike, Utc};
use elver_sdk::protocol::{Capabilities, Feature, Setting, SettingKind};
use elver_sdk::{Config, Connector, Error, Result, Sink, Source};
use serde_json::Value;

/// In UTC, for APIs that are asked by the year.
pub fn this_year() -> i32 {
    Utc::now().year()
}

/// A connector for one API.
pub struct Named {
    pub name: &'static str,
    pub version: &'static str,
    /// What a user should know first, such as terms of use. It may be empty.
    pub notice: &'static str,
    pub settings: fn() -> Vec<Setting>,
    /// Makes the description from the settings, in the format of [`api::Api`].
    pub describe: fn(&Value) -> Result<Value>,
}

const NO_SINK: &str = "a web API like this one only gives data";

impl Connector for Named {
    fn name(&self) -> &str {
        self.name
    }

    fn version(&self) -> &str {
        self.version
    }

    fn capabilities(&self) -> Capabilities {
        let http = Setting::optional(
            "allow_http",
            SettingKind::Bool,
            "Allow http://, where anybody on the way can read and change the data",
        );
        let settings = (self.settings)().into_iter().chain([http]);
        let source_settings = settings.map(Setting::shared).collect();
        let notice = Some(self.notice.to_owned()).filter(|n| !n.is_empty());
        Capabilities { source_settings, notice, ..Capabilities::default() }
            .limit(Feature::Sink, NO_SINK)
            .limit(
                Feature::Cursor,
                "a web API cannot be asked for the rows above a value of any column; use read: \
                 resume",
            )
            .limit(
                Feature::ReadTogether,
                "a web API answers one request after the other, and rows may change in between",
            )
    }

    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        let config = config.all()?;
        let mut api = (self.describe)(config)?;
        api["allow_http"] = config["allow_http"].as_bool().unwrap_or_default().into();
        Ok(Box::new(Web::new(api::Api::read(api)?)?))
    }

    fn sink(&self, _: &Config) -> Result<Box<dyn Sink>> {
        Err(Error::config(NO_SINK))
    }
}
