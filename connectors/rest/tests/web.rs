//! What servers do, and what must not go wrong then.

use elver_cloud::testing::{serve, Log, Reply, Request};
use elver_sdk::protocol::client::Client;
use elver_sdk::protocol::{ColumnType, ErrorClass, ReadMode, Result, Role};
use elver_testkit::data::{Cell, Row};
use elver_testkit::driver::{self, read_table, resume, Got};
use serde_json::{json, Value};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const REST: &str = env!("CARGO_BIN_EXE_elver-connector-rest");
const SECRET: &str = "s3cr3t f00d/+";

type Answer = Box<dyn Fn(&Request) -> Reply + Send + Sync>;

/// The value of a parameter, without what is encoded in it.
fn param(request: &Request, name: &str) -> Option<String> {
    let query = request.target.split_once('?')?.1;
    let value = query.split('&').find_map(|p| p.strip_prefix(name)?.strip_prefix('='))?;
    Some(value.replace("%3A", ":").replace("%2C", ","))
}

/// A server, and the requests it got.
fn server(answer: impl Fn(&Request) -> Reply + Send + Sync + 'static) -> (String, Log) {
    let log = Log::default();
    let seen = log.clone();
    let url = serve(move |request| {
        seen.lock().unwrap().push(request.clone());
        answer(&request)
    });
    (url, log)
}

fn json(value: Value) -> Reply {
    Reply::new(200, value.to_string())
}

fn config(url: &str, stream: Value) -> Value {
    json!({"url": url, "allow_http": true, "streams": {"t": stream}})
}

fn start(config: &Value) -> Result<Client> {
    driver::start(REST, Role::Source, config, &[])
}

/// All of the stream `t`.
fn read(config: &Value) -> Result<Got> {
    read_table(&start(config)?, "t", 2, 0)
}

fn refused(config: &Value) -> (ErrorClass, String) {
    let e = read(config).expect_err("an error");
    for secret in [SECRET, "s3cr3t", "f00d"] {
        assert!(!e.message.contains(secret), "{e}");
    }
    (e.class, e.message)
}

fn ids(rows: &[Row]) -> Vec<i64> {
    let id = |r: &Row| if let Cell::Int(id) = r[0] { id } else { panic!("{r:?}") };
    let mut ids: Vec<_> = rows.iter().map(id).collect();
    ids.sort();
    ids
}

fn page(ids: impl IntoIterator<Item = i64>) -> Value {
    ids.into_iter().map(|id| json!({"id": id})).collect()
}

/// 25 rows in pages of 10. `from` is the first row of the page.
fn part(from: i64) -> Value {
    page(from.min(25)..(from + 10).min(25))
}

fn number(request: &Request, name: &str) -> i64 {
    param(request, name).map_or(0, |v| v.parse().unwrap())
}

#[test]
fn every_kind_of_paging_reads_all_rows() {
    let next = |request: &Request| Some(number(request, "at") + 10).filter(|n| *n < 25);
    let link = move |r: &Request| {
        let next = next(r).map(|n| format!("/t?keep=1&at={n}"));
        json(json!({"data": {"rows": part(number(r, "at"))}, "links": {"next": next}}))
    };
    let header = move |r: &Request| {
        let reply = json(json!({"data": {"rows": part(number(r, "at"))}}));
        match next(r) {
            Some(n) => {
                let host = r.header("host");
                reply.with("link", format!("<http://{host}/t?at={n}>; rel=\"next\""))
            }
            None => reply,
        }
    };
    let token = move |r: &Request| {
        let next = next(r).map_or(json!(""), |n| json!(n));
        json(json!({"data": {"rows": part(number(r, "at"))}, "token": next}))
    };
    let offset = |r: &Request| json(json!({"data": {"rows": part(number(r, "at"))}}));
    let numbered = |r: &Request| json(json!({"data": {"rows": part((number(r, "at") - 1) * 10)}}));
    let cases: Vec<(Value, usize, Answer)> = vec![
        (json!({"link": "links.next"}), 3, Box::new(link)),
        (json!("header"), 3, Box::new(header)),
        (json!({"token": {"at": "token", "param": "at"}}), 3, Box::new(token)),
        (json!({"offset": {"param": "at"}}), 4, Box::new(offset)),
        (json!({"number": {"param": "at"}}), 4, Box::new(numbered)),
    ];
    for (pages, requests, answer) in cases {
        let (url, log) = server(answer);
        let stream = json!({
            "path": "t", "rows": "data.rows", "pages": pages, "params": {"keep": 1},
            "columns": [{"id": "bigint"}],
        });
        let got = read(&config(&url, stream)).unwrap();
        assert_eq!(ids(&got.rows), (0..25).collect::<Vec<_>>(), "{pages}");
        let log = log.lock().unwrap();
        assert_eq!(log.len(), requests, "{pages}");
        if pages != json!("header") {
            assert!(log.iter().all(|r| param(r, "keep").as_deref() == Some("1")), "{pages}");
        }
    }
}

#[test]
fn a_page_that_comes_again_is_an_error() {
    let same = |_: &Request| json(json!({"rows": part(0), "next": "/t?at=1"}));
    let kinds = [
        json!({"link": "next"}),
        json!({"token": {"at": "next", "param": "at"}}),
        json!({"offset": {"param": "at"}}),
        json!({"number": {"param": "at"}}),
    ];
    for pages in kinds {
        let (url, _) = server(same);
        let (_, why) = refused(&config(&url, json!({"path": "t", "rows": "rows", "pages": pages})));
        assert!(why.contains("the same page came twice"), "{pages}: {why}");
    }
    // Rows that differ, but an address that was asked before.
    let count = AtomicU32::new(0);
    let (url, _) = server(move |_| {
        let id = count.fetch_add(1, SeqCst).into();
        json(json!({"rows": page([id]), "next": "/t"}))
    });
    let stream = json!({"path": "t", "rows": "rows", "pages": {"link": "next"}});
    assert!(refused(&config(&url, stream)).1.contains("the same page came twice"));
}

#[test]
fn nothing_goes_to_another_server() {
    let (other, log) = server(|_| json(json!([])));
    let there = format!("{other}/t");
    let answers: [Answer; 3] = [
        Box::new({
            let there = there.clone();
            move |_| json(json!({"rows": part(0), "next": there}))
        }),
        Box::new({
            let there = there.clone();
            move |_| json(json!({"rows": part(0)})).with("link", format!("<{there}>; rel=next"))
        }),
        Box::new(move |_| Reply::new(302, "").with("location", there.clone())),
    ];
    let kinds = [json!({"link": "next"}), json!("header"), json!("header")];
    for (answer, pages) in answers.into_iter().zip(kinds) {
        let (url, _) = server(answer);
        let mut config = config(&url, json!({"path": "t", "rows": "rows", "pages": pages}));
        config["login"] = json!({"bearer": SECRET});
        let (_, why) = refused(&config);
        assert!(why.contains(&other), "{why}");
    }
    assert!(log.lock().unwrap().is_empty());
}

#[test]
fn it_waits_as_long_as_it_is_told_to() {
    let count = AtomicU32::new(0);
    let (url, _) = server(move |_| match count.fetch_add(1, SeqCst) {
        0 => Reply::new(429, "").with("retry-after", "2"),
        _ => json(part(0)),
    });
    let start = Instant::now();
    assert_eq!(read(&config(&url, json!({"path": "t"}))).unwrap().rows.len(), 10);
    assert!(start.elapsed() >= Duration::from_secs(2));
    // Longer than anybody wants to wait.
    let (url, log) = server(|_| Reply::new(429, "").with("retry-after", "7200"));
    let (class, why) = refused(&config(&url, json!({"path": "t"})));
    assert_eq!(class, ErrorClass::Fatal);
    assert!(why.contains("allows no more requests for now; try again after 2"), "{why}");
    assert_eq!(log.lock().unwrap().len(), 1);
}

#[test]
fn a_broken_answer_is_asked_for_again() {
    let whole = json!({"rows": part(0)}).to_string();
    let half = Reply::new(200, &whole.as_bytes()[..20]);
    let cut = Reply { missing: 10, ..Reply::new(200, whole.clone()) };
    let page = Reply::new(200, "<html>Busy</html>");
    let odd = Reply::new(200, b"{\"rows\": [\"\xff\"]}".to_vec());
    let stream = json!({"path": "t", "rows": "rows"});
    for broken in
        [vec![Reply::default(), cut, Reply::new(502, "")], vec![half, page.clone()], vec![odd]]
    {
        let (count, tries, whole) = (AtomicU32::new(0), broken.len() + 1, whole.clone());
        let (url, log) = server(move |_| {
            let broken = broken.get(count.fetch_add(1, SeqCst) as usize).cloned();
            broken.unwrap_or_else(|| Reply::new(200, whole.clone()))
        });
        let got = read(&config(&url, stream.clone())).unwrap();
        assert_eq!(ids(&got.rows), (0..10).collect::<Vec<_>>());
        assert_eq!(log.lock().unwrap().len(), tries);
    }
    let (url, _) = server(move |_| page.clone());
    assert!(refused(&config(&url, stream)).1.contains("an answer that cannot be understood"));
}

#[test]
fn logins_are_sent_and_never_shown() {
    let encoded = "s3cr3t+f00d%2F%2B";
    let cases = [
        (json!({"bearer": SECRET}), "authorization", format!("Bearer {SECRET}")),
        (
            json!({"basic": {"user": "me", "password": SECRET}}),
            "authorization",
            "Basic bWU6czNjcjN0IGYwMGQvKw==".into(),
        ),
        (json!({"header": {"X-Key": SECRET}}), "x-key", SECRET.into()),
        (json!({"query": {"key": SECRET}}), "", String::new()),
    ];
    for (login, header, value) in cases {
        let (url, _) = server(move |r| {
            let right = match header {
                "" => r.target.matches(&format!("key={encoded}")).count() == 1,
                header => r.header(header) == value,
            };
            match (right, number(r, "at")) {
                (false, _) => Reply::new(401, format!("{} is wrong", r.target)),
                // The login comes back in the address of the next page.
                (_, 0) => json(json!({"rows": part(0), "next": format!("/t?key={encoded}&at=10")})),
                _ => json(json!({"rows": part(10)})),
            }
        });
        let stream = json!({"path": "t", "rows": "rows", "pages": {"link": "next"}});
        let mut config = config(&url, stream);
        let (class, why) = refused(&config);
        assert_eq!(class, ErrorClass::Config);
        assert!(why.contains("needs a login (401)"), "{why}");
        config["login"] = login;
        assert_eq!(read(&config).unwrap().rows.len(), 20);
    }
    // A server that repeats the login in its answer.
    let echo = |r: &Request| {
        let why = format!("bad {}{}", r.header("x-key"), param(r, "key").unwrap_or_default());
        json(json!({"error": {"message": why}})).status(400)
    };
    let (url, _) = server(echo);
    let mut config = config(&url, json!({"path": "t"}));
    for login in ["header", "query"] {
        config["login"] = json!({login: {if login == "query" { "key" } else { "X-Key" }: SECRET}});
        let (class, why) = refused(&config);
        assert_eq!(class, ErrorClass::Config);
        assert!(why.contains("it answers 400 to /t"), "{why}");
    }
    config["login"] = SECRET.into();
    assert!(refused(&config).1.contains("login must be one of"));
    config["login"] = json!({"header": {"X-Key": format!("{SECRET}\n")}});
    assert!(refused(&config).1.contains("login has a name or a value"));
}

trait Status {
    fn status(self, status: u16) -> Self;
}
impl Status for Reply {
    fn status(self, status: u16) -> Self {
        Self { status, ..self }
    }
}

/// A row for each day and place, and one from before, as some APIs send it.
fn daily(request: &Request) -> Reply {
    let day = |name| param(request, name).unwrap();
    let place = param(request, "place").unwrap();
    let days = (1..=30).map(|d| format!("2024-04-{d:02}"));
    let first = days.clone().rfind(|d| *d < day("from"));
    let days = first.into_iter().chain(days.filter(|d| (day("from")..=day("to")).contains(d)));
    json(
        days.map(|d| json!({"day": d, "at": place, "n": d[8..].parse::<u32>().unwrap()})).collect(),
    )
}

fn days(places: &[&str], more: Value) -> Value {
    let mut days = json!({"field": "day", "from": "2024-04-01", "to": "2024-04-30", "span": 4});
    days.as_object_mut().unwrap().extend(more.as_object().cloned().unwrap());
    json!({
        "path": "days", "params": {"from": "{from}", "to": "{to}", "place": "{place}"},
        "each": {"place": places}, "days": days, "ignore": ["at"], "key": ["place", "day"],
        "columns": [{"place": {"type": "text", "each": "place"}}, {"day": "date"}, {"n": "int"}],
    })
}

/// `place/day` of each row, sorted.
fn found(rows: &[Row]) -> Vec<String> {
    let name = |r: &Row| match (&r[0], &r[1], &r[2]) {
        (Cell::Text(place), Cell::Int(_), Cell::Int(n)) => format!("{place}/{n:02}"),
        other => panic!("{other:?}"),
    };
    let mut all: Vec<_> = rows.iter().map(name).collect();
    all.sort();
    all
}

fn expected(places: &[&str], days: std::ops::RangeInclusive<u32>) -> Vec<String> {
    let one = |p: &&str| days.clone().map(|d| format!("{p}/{d:02}")).collect::<Vec<_>>();
    places.iter().flat_map(one).collect()
}

#[test]
fn a_kill_at_any_request_loses_and_doubles_nothing() {
    // Eight requests a place.
    for at in 0..18 {
        let victim: Arc<Mutex<Option<Arc<Mutex<Child>>>>> = Arc::default();
        let (count, target) = (AtomicU32::new(0), victim.clone());
        let (url, _) = server(move |r| {
            if count.fetch_add(1, SeqCst) == at {
                let child = target.lock().unwrap().clone().unwrap();
                child.lock().unwrap().kill().unwrap();
            }
            daily(r)
        });
        let (mut rows, mut position, mut kills) = (vec![], None, 0);
        // First up to the 11th, then the rest with a place more, as in two runs.
        for (places, to) in [(vec!["a"], "2024-04-11"), (vec!["a", "b"], "2024-04-30")] {
            let config = config(&url, days(&places, json!({"to": to})));
            loop {
                let source = start(&config).unwrap();
                *victim.lock().unwrap() = Some(source.process());
                match resume(&source, "t", position.clone(), Some(1000), false) {
                    Ok(got) => {
                        rows.extend(got.rows);
                        position = got.end.position;
                        assert!(!got.end.more);
                        break;
                    }
                    Err(e) => {
                        assert_eq!(e.class, ErrorClass::Disconnected, "{e}");
                        kills += 1;
                    }
                }
            }
        }
        assert_eq!(kills, u32::from(at < 16), "{at}");
        assert_eq!(found(&rows), expected(&["a", "b"], 1..=30), "killed at {at}");
        assert_eq!(position.unwrap(), json!({"t": {"a": "2024-04-30", "b": "2024-04-30"}}));
    }
}

#[test]
fn days_are_read_again_only_where_rows_are_merged() {
    let (url, log) = server(daily);
    let read = |to: &str, position: Option<Value>, repeats| {
        let config = config(&url, days(&["a"], json!({"to": to, "again": 3})));
        let got = resume(&start(&config).unwrap(), "t", position, None, repeats).unwrap();
        (found(&got.rows), got.end.position.unwrap())
    };
    let (rows, position) = read("2024-04-10", None, true);
    assert_eq!(rows, expected(&["a"], 1..=10));
    let (rows, _) = read("2024-04-12", Some(position.clone()), false);
    assert_eq!(rows, expected(&["a"], 11..=12));
    let (rows, after) = read("2024-04-12", Some(position), true);
    assert_eq!(rows, expected(&["a"], 8..=12));
    assert_eq!(after, json!({"t": {"a": "2024-04-12"}}));
    // Nothing new, and without corrections no request.
    log.lock().unwrap().clear();
    assert_eq!(read("2024-04-12", Some(after.clone()), false), (vec![], after));
    assert!(log.lock().unwrap().is_empty());
}

#[test]
fn a_day_is_read_only_once_it_is_over() {
    let (url, log) = server(|_| json(json!([])));
    let day = |ago: i64| elver_testkit::text::date(now() / 86_400 - ago);
    let from = day(3);
    let stream = days(&["a"], json!({"from": from, "to": null, "delay": 2}));
    let got = resume(&start(&config(&url, stream)).unwrap(), "t", None, None, false).unwrap();
    assert_eq!(got.end.position, Some(json!({"t": {"a": day(2)}})));
    let log = log.lock().unwrap();
    assert_eq!(log.len(), 1);
    assert_eq!(param(&log[0], "to"), Some(day(2)));
}

fn now() -> i64 {
    std::time::UNIX_EPOCH.elapsed().unwrap().as_secs() as i64
}

#[test]
fn a_long_history_is_read_in_steps() {
    let (url, _) = server(daily);
    let places: Vec<_> = (0..3).map(|i| format!("p{i}")).collect();
    let places: Vec<_> = places.iter().map(String::as_str).collect();
    let config = config(&url, days(&places, json!({"span": 1, "again": 2})));
    let source = start(&config).unwrap();
    let first = resume(&source, "t", None, Some(1), true).unwrap();
    assert!(first.end.more);
    assert_eq!(first.rows.len(), 64);
    let second = resume(&source, "t", first.end.position, Some(1), true).unwrap();
    assert!(!second.end.more);
    let mut rows = [first.rows, second.rows].concat();
    rows.sort();
    rows.dedup();
    assert_eq!(found(&rows), expected(&places, 1..=30));
}

#[test]
fn other_parts_would_double_rows() {
    let (url, _) = server(daily);
    let start = || start(&config(&url, days(&["a"], json!({})))).unwrap();
    let old = Some(json!({"t": {"all": "2024-04-29"}}));
    let e = resume(&start(), "t", old.clone(), None, false).unwrap_err();
    assert!(e.message.contains("read by all so far and now by a"), "{e}");
    assert_eq!(resume(&start(), "t", old, None, true).unwrap().rows.len(), 30);
    for old in [json!([1]), json!({"t": {"a": "soon"}})] {
        let e = resume(&start(), "t", Some(old), None, false).unwrap_err();
        assert!(e.message.contains("not a position"), "{e}");
    }
}

#[test]
fn rows_since_a_time_need_a_key() {
    let rows = json!([
        {"id": 1, "at": "2024-01-01T00:00:00Z"},
        {"id": 2, "at": "2024-01-02T00:00:00+00:00"},
        {"id": 3, "at": "2024-01-01T12:00:00Z"},
    ]);
    let (url, log) = server(move |_| json(rows.clone()));
    let stream = json!({
        "path": "t", "params": {"after": "{since}"}, "since": {"field": "at"}, "key": "id",
        "columns": [{"id": "bigint"}, {"at": "timestamptz"}],
    });
    let source = start(&config(&url, stream)).unwrap();
    let e = resume(&source, "t", None, None, false).unwrap_err();
    assert!(e.message.contains("use write: merge"), "{e}");
    let got = resume(&source, "t", None, None, true).unwrap();
    assert_eq!(ids(&got.rows), [1, 2, 3]);
    let got = resume(&source, "t", got.end.position, None, true).unwrap();
    assert_eq!(ids(&got.rows), [2]);
    assert_eq!(got.end.position, Some(json!({"t": {"all": "2024-01-02T00:00:00+00:00"}})));
    let log = log.lock().unwrap();
    assert_eq!(param(&log[1], "after"), None);
    assert_eq!(param(&log[2], "after").as_deref(), Some("2024-01-02T00:00:00%2B00:00"));
}

#[test]
fn a_row_without_its_day_or_number_is_an_error() {
    let (url, _) = server(|_| json(json!([{"id": 1, "at": null}])));
    let columns = json!([{"id": "bigint"}]);
    let mut stream = json!({
        "columns": columns, "params": {"from": "{from}", "to": "{to}"}, "ignore": ["at"],
        "days": {"field": "at", "from": "2024-01-01", "to": "2024-01-01"},
    });
    assert!(refused(&config(&url, stream.clone())).1.contains("a row has no date at at"));
    stream["days"] = Value::Null;
    stream["params"] = json!({"a": "{since}"});
    stream["since"] = json!({"field": "at"});
    let e = resume(&start(&config(&url, stream)).unwrap(), "t", None, None, false).unwrap_err();
    assert!(e.message.contains("a row has no whole number or time at at"), "{e}");
}

#[test]
fn columns_are_worked_out_from_all_rows() {
    let (url, _) = server(|r| {
        let two = number(r, "at") == 2;
        let one = json!([
            {"id": 1, "name": "x", "tags": [1], "day": "2024-01-01", "hidden": 1},
            {"id": 2, "name": null, "ratio": 1},
        ]);
        let rows = if two { json!([{"id": 3, "ratio": 1.5, "café": true}]) } else { one };
        json(rows)
    });
    let stream = json!({
        "path": "t", "params": {"at": "{at}"}, "each": {"at": [1, 2]}, "ignore": ["hidden"],
        "key": "id",
    });
    let config = config(&url, stream);
    let source = start(&config).unwrap();
    let info = driver::discover(&source).unwrap().remove(0);
    assert!(info.resume.refused.unwrap().contains("set days or since"));
    assert_eq!(info.primary_key, ["id"]);
    let got = read_table(&source, "t", 4, 0).unwrap();
    let columns: Vec<_> =
        got.schema.fields.iter().map(|f| (f.name.as_str(), f.ty.clone())).collect();
    use ColumnType as T;
    let wanted = [
        ("at", T::Text),
        ("day", T::Date),
        ("id", T::Int64),
        ("name", T::Text),
        ("tags", T::Json),
        ("ratio", T::Float64),
        ("café", T::Bool),
    ];
    assert_eq!(columns, wanted);
    let last = got.rows.iter().find(|r| r[2] == Cell::Int(3)).unwrap();
    assert_eq!(last[0], Cell::text("2"));
    assert_eq!(last[5], Cell::float(1.5));
    assert_eq!(last[6], Cell::Bool(true));
}

#[test]
fn values_are_found_by_path_and_new_fields_reported() {
    let (url, _) = server(|_| {
        json(json!([
            {"id": 1, "place": {"city": {"name": "Köln \"am\" Rhein"}}, "surprise": 1},
            {"id": 2, "place": null, "quiet": 1},
            {"id": 3, "place": {}},
        ]))
    });
    let stream = json!({
        "path": "t", "ignore": ["quiet"],
        "columns": [
            {"id": "bigint"}, {"city": {"type": "text", "at": "place.city.name"}},
            {"seen": {"type": "timestamptz", "now": true}},
        ],
    });
    let log = tempfile::NamedTempFile::new().unwrap();
    let mut command = Command::new(REST);
    command.stderr(Stdio::from(log.reopen().unwrap()));
    let source = Client::spawn(command, Duration::from_secs(20)).unwrap();
    driver::configure(|r| source.call(r), Role::Source, config(&url, stream), vec![]).unwrap();
    let got = read_table(&source, "t", 1, 0).unwrap();
    let cities: Vec<_> = got.rows.iter().map(|r| r[1].clone()).collect();
    assert_eq!(cities, [Cell::text("Köln \"am\" Rhein"), Cell::Null, Cell::Null]);
    let Cell::Int(seen) = got.rows[0][2] else { panic!() };
    assert!((now() - seen / 1_000_000).abs() < 60);
    let log = std::fs::read_to_string(log.path()).unwrap();
    assert_eq!(log, "t: the API sends fields that are not loaded: [\"surprise\"]\n");
    // Only some columns, and none that is not there.
    let spec = |c: &str| elver_sdk::protocol::ReadSpec {
        columns: Some(vec![c.into()]),
        ..driver::spec(1)
    };
    driver::open(&source, &[driver::stream("t")], None, ReadMode::Table).unwrap();
    assert!(driver::plan(&source, 0, spec("nope")).unwrap_err().message.contains("no column"));
}

#[test]
fn bad_rows_can_be_skipped() {
    let answer = json!([{"id": 1}, 5, {"id": "x"}, {}, {"id": 2}]).to_string();
    let answer = answer.replace("[{", "[{\"id\": 1, \"id\": 1}, {");
    let (url, _) = server(move |_| Reply::new(200, answer.clone()));
    let config = config(&url, json!({"path": "t", "columns": [{"id": "bigint"}], "key": "id"}));
    let source = start(&config).unwrap();
    let got = read_table(&source, "t", 1, 9).unwrap();
    assert_eq!(ids(&got.rows), [1, 2]);
    let why = got.rejected.samples.join("\n");
    for part in ["row 1: the key \"id\" is there twice", "row 3: not an object", "row 4", "row 5"] {
        assert!(why.contains(part), "{part}: {why}");
    }
}

#[test]
fn an_answer_with_columns_becomes_rows() {
    let good = json!({"d": {"t": [1, 2], "v": [0.5, null]}, "empty": {"t": []}, "none": null});
    let odd = json!({"t": [1, 2], "v": [1]});
    let (url, _) = server(move |r| {
        let mut all = good.clone();
        all["odd"] = odd.clone();
        match r.target.as_str() {
            "/nothing" => Reply::new(204, ""),
            _ => json(all),
        }
    });
    let read = |path: &str, rows: &str| {
        read(&config(
            &url,
            json!({
                "path": path, "rows": rows, "layout": "columns",
                "columns": [{"t": "bigint"}, {"v": "double"}],
            }),
        ))
    };
    let got = read("/t", "d").unwrap().rows;
    assert_eq!(got, [vec![Cell::Int(1), Cell::float(0.5)], vec![Cell::Int(2), Cell::Null]]);
    for (path, rows) in [("/t", "empty"), ("/t", "none"), ("/nothing", "")] {
        assert!(read(path, rows).unwrap().rows.is_empty(), "{path} {rows}");
    }
    for (rows, why) in [
        ("odd", "lists of different lengths at odd"),
        ("d.t", "no object with a list for each column"),
        ("missing", "nothing at missing"),
    ] {
        let e = read("/t", rows).unwrap_err();
        assert!(e.message.contains(why), "{e}");
    }
}

#[test]
fn wrong_answers_say_what_is_wrong() {
    let (url, _) = server(|r| match r.target.as_str() {
        "/object" => json(json!({"rows": {"a": 1}})),
        "/next" => json(json!({"rows": part(0), "next": {"url": 1}})),
        "/loop" => Reply::new(301, "").with("location", "/loop"),
        "/lost" => Reply::new(302, ""),
        "/moved" => Reply::new(308, "").with("location", "/fine"),
        "/fine" => json(json!({"rows": part(0)})),
        "/a%2Fb" => json(json!({"rows": []})),
        _ => json(json!({"detail": "no such thing\n"})).status(404),
    });
    let read = |path: &str, pages: Value| {
        config(&url, json!({"path": path, "rows": "rows", "pages": pages}))
    };
    for (path, why) in [
        ("object", "no list at rows"),
        ("next", "no text at next"),
        ("loop", "again and again"),
        ("lost", "but not where to"),
        ("gone", "it answers 404 to /gone, \"no such thing\""),
        ("a%2Fb", "has no rows, so its columns are not known"),
    ] {
        let (_, found) = refused(&read(path, json!({"link": "next"})));
        assert!(found.contains(why), "{path}: {found}");
    }
    assert_eq!(count(&read("moved", Value::Null)), 10);
    let source = start(&read("fine", Value::Null)).unwrap();
    source.call(elver_sdk::protocol::Request::Check).unwrap();
    let e = read_table(&source, "other", 1, 0).unwrap_err();
    assert!(e.message.contains("there is no stream \"other\", only t"), "{e}");
    let e = resume(&source, "t", None, None, false).unwrap_err();
    assert!(e.message.contains("cannot be resumed"), "{e}");
}

fn count(config: &Value) -> usize {
    read(config).unwrap().rows.len()
}

#[test]
fn wrong_descriptions_are_refused() {
    let good = json!({"url": "https://example.com", "streams": {"t": {"path": "t"}}});
    let api = |name: &str, value: Value| {
        let mut config = good.clone();
        config[name] = value;
        config
    };
    let stream = |stream: Value| api("streams", json!({"t": stream}));
    let span = json!({"field": "d", "from": "2024-01-01"});
    let cases = [
        (api("url", json!("http://example.com")), "is not encrypted"),
        (api("url", json!("example.com")), "url must look like"),
        (api("url", json!("ftp://example.com")), "must begin with https://"),
        (api("url", json!("https://me:pw@example.com")), "without a login"),
        (api("url", json!("https://example.com?key=1")), "without a login or a ?"),
        (api("limit", json!("60")), "limit must look like"),
        (api("limit", json!("0/min")), "limit must look like"),
        (api("limit", json!("5/year")), "limit must look like"),
        (api("streams", json!({})), "streams must look like"),
        (stream(json!({"pth": "t"})), "unknown field `pth`"),
        (stream(json!({"path": "{x}"})), "nothing says what {x} stands for"),
        (stream(json!({"params": {"a": {}}})), "must be text or a number"),
        (stream(json!({"days": span})), "params must have {from} and {to}"),
        (stream(json!({"days": {"field": "d", "from": "soon"}})), "not a date"),
        (
            stream(json!({"days": {"field": "d", "from": "2024-01-01", "span": 0},
                "params": {"a": "{from}", "b": "{to}"}})),
            "span must be 1 or more",
        ),
        (
            stream(json!({"days": span, "since": {"field": "d"}, "path": "{from}{to}{since}"})),
            "exclude each other",
        ),
        (stream(json!({"since": {"field": "id"}})), "params must have {since}"),
        (
            stream(
                json!({"since": {"field": "id"}, "path": "{since}", "params": {"a": "{since}"}}),
            ),
            "must be in params",
        ),
        (stream(json!({"each": {"a": []}})), "a needs a list"),
        (stream(json!({"each": {"a": [null]}})), "a needs a list"),
        (stream(json!({"each": {"a": ["x/y"]}})), "has a / in it"),
        (stream(json!({"columns": {"id": "int"}})), "columns must be a list"),
        (stream(json!({"columns": [{"id": "number"}]})), "the types are"),
        (
            stream(json!({"columns": [{"id": {"type": "int", "at": "a", "now": true}}]})),
            "exclude each other",
        ),
        (
            stream(json!({"columns": [{"id": {"type": "int", "each": "a"}}]})),
            "of an each that is not there",
        ),
        (stream(json!({"columns": [{"id": "int"}], "key": ["no"]})), "not among the columns"),
    ];
    for (config, why) in cases {
        let e = start(&config).map(drop).expect_err(why);
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(e.message.contains(why), "{why}: {e}");
    }
    let (url, _) = server(|_| json(part(0)));
    let mut quick = config(&url, json!({"key": "no"}));
    quick["limit"] = "100/s".into();
    assert!(refused(&quick).1.contains("no row has the key \"no\""));
    let own = [("t", json!({"limit": "1/s"}))];
    assert!(driver::start(REST, Role::Source, &quick, &own).is_err());
    assert!(driver::start(REST, Role::Sink, &quick, &[]).is_err());
}
