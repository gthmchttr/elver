//! Public holidays, from Nager.Date.

use elver_sdk::protocol::{Setting, SettingKind::*};
use elver_sdk::Result;
use elver_web::{serve, this_year, Named};
use serde_json::{json, Value};
use std::process::ExitCode;

fn settings() -> Vec<Setting> {
    vec![
        Setting::required("countries", List, "Codes of two letters, like [DE, FR]"),
        Setting::optional("years", List, "Like [2025, 2026]. Without it, this year and the next"),
        Setting::optional("url", Text, "Address of a server of your own")
            .default("https://nagerholidays.com/api/v4"),
    ]
}

fn describe(config: &Value) -> Result<Value> {
    let years = match &config["years"] {
        Value::Null => json!([this_year(), this_year() + 1]),
        years => years.clone(),
    };
    let holidays = json!({
        "path": "/Holidays/{country}/{year}",
        "each": {"country": config["countries"], "year": years},
        "columns": [
            {"country": {"type": "text", "at": "countryCode"}}, {"date": "date"}, {"name": "text"},
            {"national": {"type": "bool", "at": "nationalHoliday"}},
            {"subdivisions": {"type": "json", "at": "subdivisionCodes"}},
            {"types": {"type": "json", "at": "holidayTypes"}},
        ],
        "no_resume": "holidays can still change and are few, so they are read in full",
    });
    let countries = json!({
        "path": "/Countries/Available",
        "columns": [{"country": {"type": "text", "at": "countryCode"}}, {"name": "text"}],
        "key": "country",
        "no_resume": "the list of countries is small, so it is read in full",
    });
    let streams = json!({"holidays": holidays, "countries": countries});
    Ok(json!({"url": config["url"], "at_once": 2, "streams": streams}))
}

fn main() -> ExitCode {
    let (name, version) = ("nager", env!("CARGO_PKG_VERSION"));
    let notice = "beta: not yet tried on the real service. Read its terms before commercial use";
    serve(Named { name, version, notice, settings, describe })
}
