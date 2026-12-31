//! Answers in the shape that the real service gives them.

use elver_cloud::testing::{serve, Reply, Request};
use elver_sdk::protocol::{ErrorClass, Role};
use elver_testkit::data::Cell;
use elver_testkit::driver::{self, read_table};
use elver_testkit::text::parse_date;
use serde_json::json;

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-openholidays");

fn answer(request: &Request) -> Reply {
    let target = request.target.as_str();
    let name = |text: &str| json!([{"language": "EN", "text": text}]);
    let body = if target.contains("/Countries") {
        json!([{"isoCode": "DE", "name": name("Germany")}])
    } else if target.contains("countryIsoCode=XX") {
        return Reply::new(400, json!({"status": 400}).to_string());
    } else if target.contains("/Subdivisions") {
        json!([{"code": "DE-BY", "name": name("Bavaria")}])
    } else {
        assert!(target.contains("validFrom=2026-01-01"), "{target}");
        json!([{
            "id": "a", "startDate": "2026-01-06", "endDate": "2026-01-06", "type": "Public",
            "name": name("Epiphany"), "nationwide": false, "subdivisions": [{"code": "DE-BY"}],
        }])
    };
    Reply::new(200, body.to_string())
}

#[test]
fn holidays_countries_and_regions() {
    let url = serve(|r| answer(&r));
    let config = json!({"url": url, "allow_http": true, "countries": ["DE"], "from": "2026-01-01"});
    let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
    source.call(elver_sdk::protocol::Request::Check).unwrap();
    let day = parse_date("2026-01-06").unwrap();
    for stream in ["public", "school"] {
        let rows = read_table(&source, stream, 1, 0).unwrap().rows;
        assert_eq!(
            rows[0][..5],
            [Cell::text("a"), Cell::text("DE"), day.clone(), day.clone(), Cell::text("Epiphany")]
        );
    }
    let countries = read_table(&source, "countries", 1, 0).unwrap().rows;
    assert_eq!(countries[0], ["DE", "Germany"].map(Cell::text));
    let regions = read_table(&source, "subdivisions", 1, 0).unwrap().rows;
    assert_eq!(regions[0], ["DE-BY", "DE", "Bavaria"].map(Cell::text));
}

#[test]
fn a_refused_request_is_an_error() {
    let url = serve(|r| answer(&r));
    let config = json!({"url": url, "allow_http": true, "countries": ["XX"]});
    let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
    let e = read_table(&source, "subdivisions", 1, 0).unwrap_err();
    assert_eq!(e.class, ErrorClass::Config, "{e}");
}

#[test]
#[ignore = "asks the real API"]
fn the_real_api() {
    let config = json!({"countries": ["DE"], "from": "2026-01-01", "to": "2026-12-31"});
    let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
    for stream in ["public", "school", "countries", "subdivisions"] {
        let rows = read_table(&source, stream, 1, 0).unwrap().rows;
        assert!(rows.len() > 5, "{stream}: {rows:?}");
        println!("{stream}: {} rows, {:?}", rows.len(), rows[0]);
    }
}
