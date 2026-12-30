//! Answers in the shape that the API's own descriptions (OpenAPI) and its source give them.

use elver_cloud::testing::{serve, Log, Reply, Request};
use elver_sdk::protocol::{ErrorClass, Role};
use elver_testkit::data::{Cell, Row};
use elver_testkit::driver::{self, read_table, resume};
use elver_testkit::text::{date, parse_date, parse_timestamp};
use serde_json::{json, Value};

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-open-meteo");

fn param<'a>(request: &'a Request, name: &str) -> Option<&'a str> {
    let query = request.target.split_once('?')?.1;
    query.split('&').find_map(|p| p.strip_prefix(name)?.strip_prefix('='))
}

fn day(text: &str) -> i64 {
    let Some(Cell::Int(day)) = parse_date(text) else { panic!("{text}") };
    day
}

/// The same value for each time, which is the latitude.
fn answer(request: &Request) -> Reply {
    let every = if param(request, "daily").is_some() { "daily" } else { "hourly" };
    if param(request, every).unwrap().contains("wrong") {
        let why = json!({"error": true, "reason": "Cannot initialize variable from 'wrong'"});
        return Reply::new(400, why.to_string());
    }
    let days = match param(request, "start_date") {
        Some(from) => day(from)..=day(param(request, "end_date").unwrap()),
        None => 20_000..=19_999 + param(request, "forecast_days").unwrap().parse::<i64>().unwrap(),
    };
    let times: Vec<String> = match every {
        "daily" => days.map(date).collect(),
        _ => days.flat_map(|d| (0..24).map(move |h| format!("{}T{h:02}:00", date(d)))).collect(),
    };
    let north: f64 = param(request, "latitude").unwrap().parse().unwrap();
    let mut values = json!({"time": times});
    let mut units = json!({"time": "iso8601"});
    for name in param(request, every).unwrap().split("%2C") {
        let value =
            |t: &String| if name == "sunrise" { json!(format!("{t}T06:10")) } else { json!(north) };
        let mut all: Vec<_> = times.iter().map(value).collect();
        all[1] = Value::Null;
        values[name] = all.into();
        units[name] = "\u{b0}C".into();
    }
    let body = json!({
        "latitude": north, "longitude": 13.4, "generationtime_ms": 0.1, "utc_offset_seconds": 0,
        "timezone": "GMT", "timezone_abbreviation": "GMT", "elevation": 38.0,
        (format!("{every}_units")): units, (every): values,
    });
    Reply::new(200, body.to_string())
}

fn server() -> (String, Log) {
    let log = Log::default();
    let seen = log.clone();
    let url = serve(move |request| {
        seen.lock().unwrap().push(request.clone());
        answer(&request)
    });
    (format!("{url}/v1"), log)
}

fn config(url: &str, places: Value) -> Value {
    json!({
        "url": url, "archive_url": url, "allow_http": true, "places": places,
        "daily": ["temperature_2m_max", "sunrise"], "hourly": ["temperature_2m"],
        "from": "2024-01-01", "to": "2024-01-03",
    })
}

fn of<'a>(rows: &'a [Row], place: &str) -> Vec<&'a Row> {
    rows.iter().filter(|r| r[0] == Cell::text(place)).collect()
}

#[test]
fn history_grows_by_days_and_a_new_place_gets_all_of_it() {
    let (url, log) = server();
    let start = |config: &Value| driver::start(PROGRAM, Role::Source, config, &[]).unwrap();
    let mut config = config(&url, json!({"berlin": [52.52, 13.41]}));
    let first = resume(&start(&config), "daily", None, None, false).unwrap();
    assert_eq!(first.rows.len(), 3);
    let row = [
        Cell::text("berlin"),
        parse_date("2024-01-01").unwrap(),
        Cell::float(52.52),
        parse_timestamp("2024-01-01T06:10:00", 'T', false).unwrap(),
    ];
    assert_eq!(first.rows[0], row);
    assert_eq!(first.rows[1][2..], [Cell::Null, Cell::Null]);
    config["places"]["rome"] = json!([41.89, 12.48]);
    config["to"] = "2024-01-05".into();
    let second = resume(&start(&config), "daily", first.end.position, None, false).unwrap();
    assert_eq!((of(&second.rows, "berlin").len(), of(&second.rows, "rome").len()), (2, 5));
    let ends = json!({"daily": {"berlin": "2024-01-05", "rome": "2024-01-05"}});
    assert_eq!(second.end.position, Some(ends));
    let hours = resume(&start(&config), "hourly", None, None, false).unwrap().rows;
    assert_eq!(hours.len(), 2 * 5 * 24);
    let last = parse_timestamp("2024-01-05T23:00:00", 'T', false).unwrap();
    assert!(hours.iter().any(|r| r[1] == last && r[2] == Cell::float(41.89)));
    let log = log.lock().unwrap();
    assert!(log
        .iter()
        .all(|r| r.target.starts_with("/v1/archive?") && !r.headers.contains_key("x-api-key")));
}

#[test]
fn forecasts_say_when_they_were_made() {
    let (url, log) = server();
    let mut config = config(&url, json!({"berlin": [52.52, 13.41], "rome": [41.89, 12.48]}));
    config["key"] = "s3cr3t".into();
    config["zone"] = "Europe/Berlin".into();
    config["params"] = json!({"temperature_unit": "fahrenheit"});
    let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
    source.call(elver_sdk::protocol::Request::Check).unwrap();
    log.lock().unwrap().clear();
    let got = read_table(&source, "forecast_daily", 2, 0).unwrap();
    let names: Vec<_> = got.schema.fields.iter().map(|f| &*f.name).collect();
    assert_eq!(names, ["place", "date", "fetched_at", "temperature_2m_max", "sunrise"]);
    assert_eq!((of(&got.rows, "berlin").len(), of(&got.rows, "rome").len()), (7, 7));
    assert!(got.rows.iter().all(|r| r[2] == got.rows[0][2] && r[2] != Cell::Null));
    for request in log.lock().unwrap().iter() {
        assert_eq!(request.header("x-api-key"), "s3cr3t");
        assert!(!request.target.contains("s3cr3t") && request.target.starts_with("/v1/forecast?"));
        assert_eq!(param(request, "timezone"), Some("Europe%2FBerlin"));
        assert_eq!(param(request, "temperature_unit"), Some("fahrenheit"));
    }
    let e = resume(&source, "forecast_daily", None, None, false).unwrap_err();
    assert!(e.message.contains("each forecast is a new one"), "{e}");
}

#[test]
fn wrong_settings_say_what_is_wrong() {
    let (url, _) = server();
    let good = config(&url, json!({"berlin": [52.52, 13.41]}));
    for (name, value, why) in [
        ("places", json!({}), "places must look like"),
        ("places", json!({"berlin": "52,13"}), "places must look like"),
        ("daily", json!(["a&b"]), "daily must be a list of names"),
    ] {
        let mut config = good.clone();
        config[name] = value;
        let e = driver::start(PROGRAM, Role::Source, &config, &[]).map(drop).unwrap_err();
        assert!(e.message.contains(why), "{e}");
    }
    let mut config = good;
    config["daily"] = json!(["wrong"]);
    config["hourly"] = Value::Null;
    let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
    let e = read_table(&source, "daily", 1, 0).unwrap_err();
    assert_eq!(e.class, ErrorClass::Config);
    assert!(e.message.contains("Cannot initialize variable"), "{e}");
    config["daily"] = json!([]);
    assert!(driver::start(PROGRAM, Role::Source, &config, &[]).is_err());
}

fn real(streams: &[(&str, usize)]) {
    let config = json!({
        "places": {"berlin": [52.52, 13.41]}, "daily": ["temperature_2m_max", "sunrise"],
        "hourly": ["temperature_2m"], "from": "2024-01-01", "to": "2024-01-02",
    });
    let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
    for (stream, rows) in streams {
        let got = read_table(&source, stream, 1, 0).unwrap();
        assert_eq!(got.rows.len(), *rows, "{stream}");
        assert!(got.rows.iter().any(|r| matches!(r[r.len() - 1], Cell::Float(_) | Cell::Int(_))));
    }
}

#[test]
#[ignore = "asks the real API"]
fn the_real_archive() {
    real(&[("daily", 2), ("hourly", 48)]);
}

#[test]
#[ignore = "asks the real API"]
fn the_real_forecast() {
    real(&[("forecast_daily", 7)]);
}
