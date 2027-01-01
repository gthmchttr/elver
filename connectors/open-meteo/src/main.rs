//! Weather history and forecasts, from Open-Meteo.

use elver_sdk::protocol::{Setting, SettingKind::*};
use elver_sdk::{Error, Result};
use elver_web::{serve, Named};
use serde_json::{json, Map, Value};
use std::process::ExitCode;

fn settings() -> Vec<Setting> {
    vec![
        Setting::required("places", Json, "Latitude and longitude, like {berlin: [52.52, 13.41]}"),
        Setting::optional("daily", List, "Values of a day, like [temperature_2m_max]"),
        Setting::optional("hourly", List, "Values of an hour, like [temperature_2m]"),
        Setting::optional("from", Text, "First day of the history, like 2024-01-01"),
        Setting::optional("to", Text, "Last day of the history. Without it, up to now"),
        Setting::optional("delay", Int, "Days until the history of a day counts as complete")
            .default(7)
            .between(1, 365),
        Setting::optional("again", Int, "Days to read again for corrections, with write: merge")
            .default(0)
            .between(0, 365),
        Setting::optional("forecast_days", Int, "Days of a forecast").default(7).between(1, 16),
        Setting::optional("zone", Text, "Time zone in which a day begins, like Europe/Berlin")
            .default("UTC"),
        Setting::optional("params", Json, "More for the API, like {temperature_unit: fahrenheit}"),
        Setting::optional("key", Text, "Key of a customer, for use that is commercial").secret(),
        Setting::optional("url", Text, "Address for forecasts, if it is not the usual one"),
        Setting::optional("archive_url", Text, "The same for the history"),
    ]
}

fn places(config: &Value) -> Result<Value> {
    let shape = || Error::config("places must look like {berlin: [52.52, 13.41]}");
    let one = |(name, at): (&String, &Value)| match at.as_array().map(Vec::as_slice) {
        Some([north, east]) if north.is_number() && east.is_number() => {
            Ok((name.clone(), json!({"latitude": north, "longitude": east})))
        }
        _ => Err(shape()),
    };
    let places = config["places"].as_object().filter(|p| !p.is_empty()).ok_or_else(shape)?;
    places.iter().map(one).collect::<Result<Map<_, _>>>().map(Value::Object)
}

/// One stream. `every` is `daily` or `hourly`.
fn stream(config: &Value, every: &str, names: &[Value], forecast: bool) -> Result<Value> {
    let time = if every == "daily" { "date" } else { "time" };
    let mut columns = vec![json!({"place": {"type": "text", "each": "place"}})];
    let ty = if every == "daily" { "date" } else { "timestamp" };
    columns.push(json!({time: {"type": ty, "at": "time"}}));
    if forecast {
        columns.push(json!({"fetched_at": {"type": "timestamptz", "now": true}}));
    }
    for name in names {
        let word = |n: &&str| n.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
        let name = name.as_str().filter(word).ok_or_else(|| {
            Error::config(format!("{every} must be a list of names like temperature_2m"))
        })?;
        let ty = if matches!(name, "sunrise" | "sunset") { "timestamp" } else { "double" };
        columns.push(json!({name: ty}));
    }
    let mut params = config["params"].as_object().cloned().unwrap_or_default();
    params.extend([
        ("latitude".into(), "{latitude}".into()),
        ("longitude".into(), "{longitude}".into()),
        (every.into(), names.into()),
        // Hours are in UTC, as some would come twice when a clock is set back.
        ("timezone".into(), if every == "daily" { config["zone"].clone() } else { "UTC".into() }),
    ]);
    let url = |name: &str, server: &str| match &config[name] {
        Value::Null if config["key"].is_string() => format!("https://customer-{server}/v1").into(),
        Value::Null => format!("https://{server}/v1").into(),
        url => url.clone(),
    };
    let mut stream = json!({
        "rows": every, "layout": "columns", "columns": columns, "key": ["place", time],
        "each": {"place": places(config)?},
    });
    if forecast {
        params.insert("forecast_days".into(), config["forecast_days"].clone());
        stream["url"] = url("url", "api.open-meteo.com");
        stream["path"] = "/forecast".into();
        stream["no_resume"] = "each forecast is a new one, so it is read in full".into();
    } else {
        params.insert("start_date".into(), "{from}".into());
        params.insert("end_date".into(), "{to}".into());
        stream["url"] = url("archive_url", "archive-api.open-meteo.com");
        stream["path"] = "/archive".into();
        stream["days"] = json!({
            "field": "time", "from": config["from"], "to": config["to"],
            "delay": config["delay"], "again": config["again"],
        });
    }
    stream["params"] = params.into();
    Ok(stream)
}

fn describe(config: &Value) -> Result<Value> {
    let mut streams = Map::new();
    for every in ["daily", "hourly"] {
        let Some(names) = config[every].as_array().filter(|n| !n.is_empty()) else { continue };
        streams.insert(format!("forecast_{every}"), stream(config, every, names, true)?);
        if config["from"].is_string() {
            streams.insert(every.into(), stream(config, every, names, false)?);
        }
    }
    if streams.is_empty() {
        return Err(Error::config(
            "set daily or hourly to a list of values, like [temperature_2m]",
        ));
    }
    // The free service answers one request at a time, and at most 600 in a minute.
    let mut api = json!({"url": "https://api.open-meteo.com/v1", "at_once": 1, "limit": "500/min"});
    if let Some(key) = config["key"].as_str() {
        api = json!({"url": api["url"], "at_once": 4, "login": {"header": {"X-Api-Key": key}}});
    }
    // The key belongs on both servers, forecast and archive alike.
    let urls: Vec<_> = streams.values().filter_map(|s| s["url"].as_str()).collect();
    api["login_also"] = json!(urls);
    api["streams"] = streams.into();
    Ok(api)
}

fn main() -> ExitCode {
    let (name, version) = ("open-meteo", env!("CARGO_PKG_VERSION"));
    let notice = "without a key it is only for non-commercial use, and its data needs attribution (CC BY 4.0)";
    serve(Named { name, version, notice, settings, describe })
}
