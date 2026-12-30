//! Answers in the shape that the API's own description (OpenAPI, version 4) gives them.

use elver_cloud::testing::{serve, Reply, Request};
use elver_sdk::protocol::{ErrorClass, Role};
use elver_testkit::data::Cell;
use elver_testkit::driver::{self, read_table};
use elver_testkit::text::parse_date;
use serde_json::json;

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-nager");

fn answer(request: &Request) -> Reply {
    let path: Vec<_> = request.target.split('/').skip(3).collect();
    match path[..] {
        ["Countries", "Available"] => {
            let all = json!([{"countryCode": "DE", "name": "Germany"}, {"countryCode": "FR", "name": "France"}]);
            Reply::new(200, all.to_string())
        }
        ["Holidays", country @ ("DE" | "FR"), year] => {
            let some = json!([
                {
                    "date": format!("{year}-01-01"), "name": "New Year's Day", "countryCode": country,
                    "nationalHoliday": true, "subdivisionCodes": null, "holidayTypes": ["Public"],
                },
                {
                    "date": format!("{year}-01-06"), "name": "Epiphany", "countryCode": country,
                    "nationalHoliday": false, "subdivisionCodes": ["DE-BW", "DE-BY"],
                    "holidayTypes": ["Public", "School"],
                },
            ]);
            Reply::new(200, some.to_string())
        }
        _ => Reply::new(404, json!({"title": "Not Found", "status": 404}).to_string()),
    }
}

#[test]
fn holidays_by_country_and_year() {
    let url = serve(|r| answer(&r)) + "/api/v4";
    let config =
        json!({"url": url, "allow_http": true, "countries": ["DE", "FR"], "years": [2024, 2025]});
    let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
    source.call(elver_sdk::protocol::Request::Check).unwrap();
    let rows = read_table(&source, "holidays", 2, 0).unwrap().rows;
    assert_eq!(rows.len(), 8);
    let epiphany = vec![
        Cell::text("DE"),
        parse_date("2025-01-06").unwrap(),
        Cell::text("Epiphany"),
        Cell::Bool(false),
        Cell::text(r#"["DE-BW","DE-BY"]"#),
        Cell::text(r#"["Public","School"]"#),
    ];
    assert!(rows.contains(&epiphany), "{rows:?}");
    let countries = read_table(&source, "countries", 1, 0).unwrap().rows;
    assert_eq!(countries[1], ["FR", "France"].map(Cell::text));
    for stream in driver::discover(&source).unwrap() {
        assert!(stream.resume.refused.is_some());
    }
}

#[test]
fn an_unknown_country_is_named_and_two_years_are_usual() {
    let url = serve(|r| answer(&r)) + "/api/v4/";
    let config = json!({"url": url, "allow_http": true, "countries": ["DE"]});
    let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
    assert_eq!(read_table(&source, "holidays", 2, 0).unwrap().rows.len(), 4);
    let config = json!({"url": url, "allow_http": true, "countries": ["XX"], "years": [2024]});
    let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
    let e = read_table(&source, "holidays", 2, 0).unwrap_err();
    assert_eq!(e.class, ErrorClass::Config);
    assert!(e.message.contains(r#"XX/2024"#) && e.message.contains("404"), "{e}");
}

/// Two requests.
#[test]
#[ignore = "asks the real API"]
fn the_real_api() {
    let url = "https://date.nager.at/api/v4";
    let config = json!({"countries": ["DE"], "years": [2025], "url": url});
    let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
    let rows = read_table(&source, "holidays", 1, 0).unwrap().rows;
    let new_year = parse_date("2025-01-01").unwrap();
    assert!(rows.iter().any(|r| r[1] == new_year && r[3] == Cell::Bool(true)), "{rows:?}");
    let countries = read_table(&source, "countries", 1, 0).unwrap().rows;
    assert!(countries.contains(&["DE", "Germany"].map(Cell::text).to_vec()), "{countries:?}");
}
