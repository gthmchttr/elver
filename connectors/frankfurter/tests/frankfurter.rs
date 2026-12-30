//! Answers in the shape that the API's own description (OpenAPI, version 2) gives them.

use elver_cloud::testing::{serve, Reply, Request};
use elver_sdk::protocol::{ColumnType, Role};
use elver_testkit::data::{Cell, Row};
use elver_testkit::driver::{self, read_table, resume};
use elver_testkit::text::{date, parse_date};
use serde_json::{json, Value};

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-frankfurter");

fn param<'a>(request: &'a Request, name: &str) -> &'a str {
    let query = request.target.split_once('?').map_or("", |(_, q)| q);
    let value = query.split('&').find_map(|p| p.strip_prefix(name)?.strip_prefix('='));
    value.unwrap_or_default()
}

/// Rates of every day but Saturday and Sunday. A span that begins without rates of its own begins
/// with those of the last day that has some.
fn rates(request: &Request) -> Reply {
    if request.target.starts_with("/v2/currencies?scope=all") {
        let usd = json!({
            "iso_code": "USD", "iso_numeric": "840", "name": "United States Dollar", "symbol": "$",
            "subunit_to_unit": 1_000_000_000_000_000_000i64, "type": "currency", "start_date": "1948-01-01",
            "end_date": "2026-12-29",
        });
        let bitcoin =
            json!({"iso_code": "BTC", "iso_numeric": null, "name": "Bitcoin", "type": "crypto"});
        return Reply::new(200, json!([usd, bitcoin]).to_string());
    }
    let day = |name| {
        if let Some(Cell::Int(day)) = parse_date(param(request, name)) {
            day
        } else {
            panic!()
        }
    };
    // 1970-01-01 was a Thursday.
    let open = |day: &i64| (day + 3).rem_euclid(7) < 5;
    let (from, to) = (day("from"), day("to"));
    let before = (from - 7..from).rfind(open).filter(|_| !open(&from));
    let mut rows = vec![];
    for day in before.into_iter().chain((from..=to).filter(open)) {
        for (quote, rate) in [("GBP", "0.8571"), ("USD", "1.08950000000000000001")] {
            if ["", quote].contains(&param(request, "quotes")) {
                let (date, base) = (date(day), param(request, "base"));
                rows.push(format!(
                    r#"{{"date":"{date}","base":"{base}","quote":"{quote}","rate":{rate}}}"#
                ));
            }
        }
    }
    Reply::new(200, format!("[{}]", rows.join(",")))
}

fn text(row: &Row) -> String {
    let [Cell::Int(day), Cell::Text(base), Cell::Text(currency), Cell::Text(rate)] = &row[..]
    else {
        panic!("{row:?}")
    };
    format!("{} {base} {currency} {rate}", date(*day))
}

fn sorted(rows: &[Row]) -> Vec<String> {
    let mut rows: Vec<_> = rows.iter().map(text).collect();
    rows.sort();
    rows
}

#[test]
fn rates_are_rows_and_a_new_currency_gets_its_history() {
    let url = serve(|r| rates(&r)) + "/v2";
    let start = |to: &str, currencies: Value| {
        let config = json!({
            "url": url, "allow_http": true, "from": "2024-01-04", "to": to, "base": "eur",
            "currencies": currencies,
        });
        driver::start(PROGRAM, Role::Source, &config, &[]).unwrap()
    };
    // Friday, and a weekend without rates.
    let source = start("2024-01-07", json!(["usd"]));
    let first = resume(&source, "rates", None, None, false).unwrap();
    let usd = "EUR USD 1.08950000000000000001";
    assert_eq!(sorted(&first.rows), [format!("2024-01-04 {usd}"), format!("2024-01-05 {usd}")]);
    assert_eq!(first.schema.fields[3].ty, ColumnType::NumericText);
    let position = first.end.position;
    assert_eq!(position, Some(json!({"rates": {"EUR/USD": "2024-01-07"}})));
    let source = start("2024-01-08", json!(["USD", "GBP"]));
    let second = resume(&source, "rates", position.clone(), None, false).unwrap();
    let wanted = [
        "2024-01-04 EUR GBP 0.8571".into(),
        "2024-01-05 EUR GBP 0.8571".into(),
        "2024-01-08 EUR GBP 0.8571".into(),
        format!("2024-01-08 {usd}"),
    ];
    assert_eq!(sorted(&second.rows), wanted);
    // All currencies after some of them.
    let e = resume(&start("2024-01-08", Value::Null), "rates", position, None, false).unwrap_err();
    assert!(e.message.contains("rows would be loaded twice"), "{e}");
}

#[test]
fn all_currencies_and_the_list_of_them() {
    let url = serve(|r| match param(&r, "providers") {
        "ecb%2Cboe" | "" => rates(&r),
        other => Reply::new(422, json!({"status": 422, "message": other}).to_string()),
    }) + "/v2";
    let config = json!({
        "url": url, "allow_http": true, "from": "2020-01-01", "to": "2024-01-31",
        "providers": ["ecb", "boe"],
    });
    let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
    source.call(elver_sdk::protocol::Request::Check).unwrap();
    let rows = read_table(&source, "rates", 3, 0).unwrap().rows;
    let mut different = sorted(&rows);
    different.dedup();
    // 1,066 working days, in two requests.
    assert_eq!((rows.len(), different.len()), (2 * 1066, 2 * 1066));
    let found = driver::discover(&source).unwrap();
    let names: Vec<_> = found.iter().map(|s| (&*s.id.name, s.resume.refused.is_some())).collect();
    assert_eq!(names, [("currencies", true), ("rates", false)]);
    let list = read_table(&source, "currencies", 1, 0).unwrap().rows;
    assert_eq!(list[0][..3], ["USD", "840", "United States Dollar"].map(Cell::text));
    assert_eq!(list[1][6..], [Cell::Null, Cell::Null]);
}

/// Three requests.
#[test]
#[ignore = "asks the real API"]
fn the_real_api() {
    let config = json!({"from": "2024-01-04", "to": "2024-01-09", "currencies": ["USD"], "providers": ["ecb"]});
    let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
    let rates = resume(&source, "rates", None, None, false).unwrap();
    let rows = sorted(&rates.rows);
    assert!(rows[0].starts_with("2024-01-04 EUR USD 1.0"), "{rows:?}");
    assert_eq!(rows.len(), 4, "without a weekend: {rows:?}");
    let list = read_table(&source, "currencies", 1, 0).unwrap().rows;
    assert!(list.iter().any(|r| r[0] == Cell::text("USD")));
    let config = json!({"from": "2024-01-04", "to": "2024-01-04", "base": "XXY"});
    let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
    println!("{}", read_table(&source, "rates", 1, 0).unwrap_err());
}
