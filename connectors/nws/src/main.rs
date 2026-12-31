//! Weather in the United States, from the National Weather Service.

use elver_sdk::protocol::{Setting, SettingKind::*};
use elver_sdk::{Error, Result};
use elver_web::{serve, Named};
use serde_json::{json, Map, Value};
use std::process::ExitCode;

fn settings() -> Vec<Setting> {
    vec![
        Setting::optional("stations", List, "Weather stations, like [KNYC, KBOS]"),
        Setting::optional("grids", List, "Squares of the forecast, like [\"OKX/33,42\"]"),
        Setting::optional("areas", List, "Alerts of these states only, like [NY, NJ]"),
        Setting::optional("url", Text, "Address of a server of your own")
            .default("https://api.weather.gov"),
    ]
}

fn grids(list: &[Value]) -> Result<Value> {
    let one = |value: &Value| {
        let grid = value.as_str().and_then(|g| g.split_once('/'));
        let (office, square) = grid.ok_or_else(|| {
            Error::config("grids must look like [\"OKX/33,42\"], as in the address of a forecast")
        })?;
        Ok((format!("{office} {square}"), json!({"office": office, "square": square})))
    };
    list.iter().map(one).collect::<Result<Map<_, _>>>().map(Value::Object)
}

fn describe(config: &Value) -> Result<Value> {
    let mut streams = Map::new();
    let list = |name: &str| config[name].as_array().filter(|l| !l.is_empty());
    let mut alerts = json!({
        "path": "/alerts/active",
        "rows": "features",
        "ignore": ["id", "type", "geometry"],
        "columns": [
            {"id": {"type": "text", "at": "properties.id"}},
            {"event": {"type": "text", "at": "properties.event"}},
            {"severity": {"type": "text", "at": "properties.severity"}},
            {"urgency": {"type": "text", "at": "properties.urgency"}},
            {"sent": {"type": "timestamptz", "at": "properties.sent"}},
            {"expires": {"type": "timestamptz", "at": "properties.expires"}},
            {"area": {"type": "text", "at": "properties.areaDesc"}},
            {"headline": {"type": "text", "at": "properties.headline"}},
            {"description": {"type": "text", "at": "properties.description"}},
        ],
        "key": "id",
        "no_resume": "alerts that are active change all the time, so they are read in full",
    });
    if let Some(areas) = list("areas") {
        alerts["params"] = json!({"area": areas});
    }
    streams.insert("alerts".into(), alerts);
    if let Some(stations) = list("stations") {
        let value = |name: &str, at: &str| json!({name: {"type": "double", "at": format!("properties.{at}.value")}});
        streams.insert(
            "observations".into(),
            json!({
                "path": "/stations/{station}/observations",
                "params": {"start": "{since}", "limit": 500},
                "pages": {"link": "pagination.next"},
                "rows": "features",
                "ignore": ["id", "type", "geometry"],
                "each": {"station": stations},
                "columns": [
                    {"station": {"type": "text", "each": "station"}},
                    {"time": {"type": "timestamptz", "at": "properties.timestamp"}},
                    {"description": {"type": "text", "at": "properties.textDescription"}},
                    value("temperature_c", "temperature"), value("dewpoint_c", "dewpoint"),
                    value("humidity_percent", "relativeHumidity"),
                    value("wind_kmh", "windSpeed"), value("wind_degrees", "windDirection"),
                    value("pressure_pa", "barometricPressure"),
                ],
                "key": ["station", "time"],
                "since": {"field": "properties.timestamp"},
            }),
        );
    }
    if let Some(list) = list("grids") {
        streams.insert(
            "forecast".into(),
            json!({
                "path": "/gridpoints/{office}/{square}/forecast/hourly",
                "params": {"units": "si"},
                "rows": "properties.periods",
                "ignore": [
                    "number", "name", "isDaytime", "temperatureUnit", "temperatureTrend",
                    "dewpoint", "relativeHumidity", "icon", "detailedForecast",
                ],
                "each": {"grid": grids(list)?},
                "columns": [
                    {"grid": {"type": "text", "each": "grid"}},
                    {"start": {"type": "timestamptz", "at": "startTime"}},
                    {"end": {"type": "timestamptz", "at": "endTime"}},
                    {"temperature_c": {"type": "double", "at": "temperature"}},
                    {"rain_percent": {"type": "double", "at": "probabilityOfPrecipitation.value"}},
                    {"wind_speed": {"type": "text", "at": "windSpeed"}},
                    {"wind_direction": {"type": "text", "at": "windDirection"}},
                    {"description": {"type": "text", "at": "shortForecast"}},
                ],
                "key": ["grid", "start"],
                "no_resume": "each forecast is a new one, so it is read in full",
            }),
        );
    }
    // The service refuses those that ask too fast, without saying how fast that is.
    Ok(json!({"url": config["url"], "at_once": 2, "limit": "5/s", "streams": streams}))
}

fn main() -> ExitCode {
    let (name, version) = ("nws", env!("CARGO_PKG_VERSION"));
    let notice = "";
    serve(Named { name, version, notice, settings, describe })
}
