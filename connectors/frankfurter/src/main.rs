//! Exchange rates of central banks, from Frankfurter.

use elver_sdk::protocol::{Setting, SettingKind::*};
use elver_sdk::Result;
use elver_web::{serve, Named};
use serde_json::{json, Value};
use std::process::ExitCode;

fn settings() -> Vec<Setting> {
    vec![
        Setting::required("from", Text, "First day, like 2020-01-01"),
        Setting::optional("to", Text, "Last day. Without it, up to now"),
        Setting::optional("base", Text, "Currency that the others are compared with")
            .default("EUR"),
        Setting::optional("currencies", List, "Only these, like [USD, GBP]"),
        Setting::optional("providers", List, "Only the rates of these banks, like [ecb]"),
        Setting::optional("delay", Int, "Days until the rates of a day count as complete")
            .default(2)
            .between(1, 365),
        Setting::optional("again", Int, "Days to read again for corrections, with write: merge")
            .default(7)
            .between(0, 365),
        Setting::optional("url", Text, "Address of a server of your own")
            .default("https://api.frankfurter.dev/v2"),
    ]
}

fn upper(value: &Value) -> Value {
    value.as_str().map_or_else(|| value.clone(), |v| v.to_ascii_uppercase().into())
}

fn describe(config: &Value) -> Result<Value> {
    let mut rates = json!({
        "path": "/rates",
        "params": {"base": "{base}", "from": "{from}", "to": "{to}"},
        "each": {"base": [upper(&config["base"])]},
        // More than five years at once are refused for some choices of providers.
        "days": {
            "field": "date", "from": config["from"], "to": config["to"], "span": 1000,
            "delay": config["delay"], "again": config["again"],
        },
        "columns": [
            {"date": "date"}, {"base": "text"}, {"currency": {"type": "text", "at": "quote"}},
            {"rate": "numeric"},
        ],
        "key": ["date", "base", "currency"],
    });
    if let Some(list) = config["currencies"].as_array() {
        rates["params"]["quotes"] = "{currency}".into();
        rates["each"]["currency"] = list.iter().map(upper).collect();
    }
    if config["providers"].is_array() {
        rates["params"]["providers"] = config["providers"].clone();
    }
    let currencies = json!({
        "path": "/currencies",
        "params": {"scope": "all"},
        "columns": [
            {"currency": {"type": "text", "at": "iso_code"}}, {"iso_numeric": "text"},
            {"name": "text"}, {"symbol": "text"}, {"subunit_to_unit": "int"}, {"type": "text"},
            {"start_date": "date"}, {"end_date": "date"},
        ],
        "key": "currency",
        "no_resume": "the list of currencies is small, so it is read in full",
    });
    let streams = json!({"rates": rates, "currencies": currencies});
    Ok(json!({"url": config["url"], "at_once": 2, "streams": streams}))
}

fn main() -> ExitCode {
    let (name, version) = ("frankfurter", env!("CARGO_PKG_VERSION"));
    let notice = "beta: not yet tried on the real service";
    serve(Named { name, version, notice, settings, describe })
}
