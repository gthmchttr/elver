//! Answers in the shape that the real service gives them.

use elver_cloud::testing::{serve, Reply, Request};
use elver_sdk::protocol::Role;
use elver_testkit::data::Cell;
use elver_testkit::driver::{self, read_table};
use serde_json::json;

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-nws");

fn answer(request: &Request) -> Reply {
    let target = request.target.as_str();
    let body = if target.contains("/alerts/active") {
        json!({"features": [{"properties": {
            "id": "a", "event": "Flood Warning", "sent": "2026-12-30T20:25:00-05:00",
        }}]})
    } else if target.contains("cursor=older") {
        json!({"features": [{"properties": {"timestamp": "2026-12-26T09:53:00+00:00"}}]})
    } else if target.contains("/stations/KNYC/observations") {
        let next =
            format!("http://{}/stations/KNYC/observations?cursor=older", request.header("host"));
        json!({"pagination": {"next": next}, "features": [{"properties": {
            "timestamp": "2026-12-31T12:51:00+00:00", "textDescription": "Clear",
            "temperature": {"value": 1.1}, "windSpeed": {"value": null},
        }}]})
    } else {
        assert!(target.contains("/gridpoints/OKX/33%2C42/forecast/hourly"), "{target}");
        json!({"properties": {"periods": [{
            "startTime": "2026-12-31T08:00:00-05:00", "temperature": 3,
            "probabilityOfPrecipitation": {"value": 0}, "shortForecast": "Cloudy",
        }]}})
    };
    Reply::new(200, body.to_string())
}

#[test]
fn alerts_observations_and_forecast() {
    let url = serve(|r| answer(&r));
    let config = json!({
        "url": url, "allow_http": true, "stations": ["KNYC"], "grids": ["OKX/33,42"],
        "areas": ["NY"],
    });
    let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
    source.call(elver_sdk::protocol::Request::Check).unwrap();
    let alerts = read_table(&source, "alerts", 1, 0).unwrap().rows;
    assert_eq!(alerts[0][1], Cell::text("Flood Warning"));
    let seen = read_table(&source, "observations", 1, 0).unwrap().rows;
    assert_eq!(seen.len(), 2, "a page is missing: {seen:?}");
    assert_eq!(seen[0][0], Cell::text("KNYC"));
    assert_eq!(seen[0][2], Cell::text("Clear"));
    let forecast = read_table(&source, "forecast", 1, 0).unwrap().rows;
    assert_eq!(forecast[0][7], Cell::text("Cloudy"));
}

#[test]
fn only_alerts_without_stations_and_grids() {
    let config = json!({});
    let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
    let streams = driver::discover(&source).unwrap();
    assert_eq!(streams.len(), 1);
}

#[test]
#[ignore = "asks the real API"]
fn the_real_api() {
    let config = json!({"stations": ["KDEN"], "grids": ["OKX/33,42"], "areas": ["NY", "CA"]});
    let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
    for stream in ["observations", "forecast", "alerts"] {
        let rows = read_table(&source, stream, 1, 0).unwrap().rows;
        assert!(
            stream == "alerts" || rows.len() > if stream == "forecast" { 5 } else { 500 },
            "{stream}: {rows:?}"
        );
        println!("{stream}: {} rows, {:?}", rows.len(), rows.first());
    }
}
