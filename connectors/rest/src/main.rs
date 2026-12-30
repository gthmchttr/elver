//! Any web API that answers in JSON, described in the pipeline file.

use elver_sdk::protocol::{Setting, SettingKind::*};
use elver_web::{serve, Named};
use std::process::ExitCode;

fn settings() -> Vec<Setting> {
    vec![
        Setting::required("url", Text, "Address that all paths begin with, https://…"),
        Setting::required("streams", Json, "What to read, like {orders: {path: /orders}}"),
        Setting::optional("login", Json, "Like {bearer: ${TOKEN}}; also basic, header or query")
            .secret(),
        Setting::optional("limit", Text, "Most requests in a time, like 60/min"),
        Setting::optional("at_once", Int, "Most requests at a time").default(4).between(1, 64),
    ]
}

fn main() -> ExitCode {
    let (name, version) = ("rest", env!("CARGO_PKG_VERSION"));
    let notice = "experimental: descriptions may have to change with a later version";
    serve(Named { name, version, notice, settings, describe: |config| Ok(config.clone()) })
}
