//! Public and school holidays, from OpenHolidays.

use elver_sdk::protocol::{Setting, SettingKind::*};
use elver_sdk::Result;
use elver_web::{serve, this_year, Named};
use serde_json::{json, Value};
use std::process::ExitCode;

fn settings() -> Vec<Setting> {
    vec![
        Setting::required("countries", List, "Codes of two letters, like [DE, CH]"),
        Setting::optional("from", Text, "First day, like 2026-01-01. Without it, this year's"),
        Setting::optional("to", Text, "Last day, at most 1095 days later. Without it, next year's"),
        Setting::optional("language", Text, "Language of the names").default("EN"),
        Setting::optional("url", Text, "Address of a server of your own")
            .default("https://openholidaysapi.org"),
    ]
}

fn describe(config: &Value) -> Result<Value> {
    let day = |name: &str, or: String| match &config[name] {
        Value::Null => Value::from(or),
        day => day.clone(),
    };
    let from = day("from", format!("{}-01-01", this_year()));
    let to = day("to", format!("{}-12-31", this_year() + 1));
    let language = config["language"].as_str().unwrap_or("EN").to_ascii_uppercase();
    let holidays = |path: &str| {
        json!({
            "path": path,
            "ignore": ["regionalScope", "temporalScope", "groups", "comment", "tags"],
            "params": {
                "countryIsoCode": "{country}", "languageIsoCode": language,
                "validFrom": from, "validTo": to,
            },
            "each": {"country": config["countries"]},
            "columns": [
                {"id": "text"}, {"country": {"type": "text", "each": "country"}},
                {"start": {"type": "date", "at": "startDate"}},
                {"end": {"type": "date", "at": "endDate"}},
                {"name": {"type": "text", "at": "name.0.text"}},
                {"type": "text"}, {"nationwide": "bool"}, {"subdivisions": "json"},
            ],
            "key": "id",
            "no_resume": "holidays can still change and are few, so they are read in full",
        })
    };
    let countries = json!({
        "path": "/Countries",
        "ignore": ["officialLanguages"],
        "params": {"languageIsoCode": language},
        "columns": [
            {"country": {"type": "text", "at": "isoCode"}},
            {"name": {"type": "text", "at": "name.0.text"}},
        ],
        "key": "country",
        "no_resume": "the list of countries is small, so it is read in full",
    });
    let subdivisions = json!({
        "path": "/Subdivisions",
        "ignore": ["isoCode", "shortName", "category", "officialLanguages", "children", "groups"],
        "params": {"countryIsoCode": "{country}", "languageIsoCode": language},
        "each": {"country": config["countries"]},
        "columns": [
            {"code": "text"}, {"country": {"type": "text", "each": "country"}},
            {"name": {"type": "text", "at": "name.0.text"}},
        ],
        "key": "code",
        "no_resume": "the list of regions is small, so it is read in full",
    });
    let streams = json!({
        "public": holidays("/PublicHolidays"), "school": holidays("/SchoolHolidays"),
        "countries": countries, "subdivisions": subdivisions,
    });
    Ok(json!({"url": config["url"], "at_once": 2, "streams": streams}))
}

fn main() -> ExitCode {
    let (name, version) = ("openholidays", env!("CARGO_PKG_VERSION"));
    let notice = "";
    serve(Named { name, version, notice, settings, describe })
}
