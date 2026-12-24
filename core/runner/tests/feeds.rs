//! Runs with the testkit's connectors: a change log that is trimmed once acknowledged, and a
//! generator that can fail at any step.

mod common;
use common::*;

fn log(dir: &Path, events: &[(&str, i64, Option<&str>)]) {
    let column = |name, kind| json!({"name": name, "type": {"kind": kind}, "nullable": true});
    let table = json!({
        "schema": {"fields": [column("id", "int64"), column("value", "text")]},
        "key": ["id"],
    });
    let tables = json!({"users": table, "orders": table});
    let events: Vec<_> = events.iter().map(event).collect();
    let log = json!({"first": 0, "tables": tables, "base": {}, "events": events});
    write(dir, "log.json", &log);
}
fn event((stream, id, v): &(&str, i64, Option<&str>)) -> Value {
    let value = v.map_or(json!("Null"), |v| json!({"Text": v}));
    json!({"stream": stream, "row": [{"Int": id}, value], "deleted": v.is_none()})
}
/// `{id: value}` of a table in the ledger's database.
fn contents(dir: &Path, table: &str) -> Value {
    let db = read(dir, "db.json");
    let pair = |r: &Value| (r[0]["Int"].to_string(), r[1]["Text"].clone());
    Value::Object(db["tables"][table]["rows"].as_array().unwrap().iter().map(pair).collect())
}
/// Ids in the order they were appended.
fn history(dir: &Path, table: &str) -> Vec<i64> {
    let db = read(dir, "db.json");
    let rows = db["tables"][table]["rows"].as_array().unwrap();
    rows.iter().map(|r| r[0]["Int"].as_i64().unwrap()).collect()
}
fn append_log(dir: &Path, events: &[(&str, i64, Option<&str>)]) {
    let mut log = read(dir, "log.json");
    log["events"].as_array_mut().unwrap().extend(events.iter().map(event));
    write(dir, "log.json", &log);
}
fn ledger(dir: &Path, streams: &[&str], fault: Option<&str>) -> Pipeline {
    let mut p = pipeline("ledger", dir, "ledger", dir, streams);
    p.sink.settings["fault"] = fault.into();
    p.options.together = streams.len() > 1;
    p.streams.iter_mut().for_each(|s| s.read = Some(Read::Resume));
    p
}
fn tuned(dir: &Path, chunk_rows: u64) -> Runner {
    let mut r = runner(dir);
    r.tuning.chunk_rows = chunk_rows;
    r
}

const EVENTS: &[(&str, i64, Option<&str>)] = &[
    ("users", 1, Some("ann")),
    ("orders", 7, Some("new")),
    ("users", 2, Some("bob")),
    ("users", 1, Some("anna")),
    ("orders", 7, Some("paid")),
    ("users", 2, None),
    ("orders", 8, Some("new")),
    ("users", 3, Some("cat")),
    ("users", 3, None),
    ("users", 3, Some("cleo")),
];

fn assert_final(dir: &Path) {
    assert_eq!(contents(dir, "users"), json!({"1": "anna", "3": "cleo"}));
    assert_eq!(contents(dir, "orders"), json!({"7": "paid", "8": "new"}));
}

/// The sink dies after every single commit, and each time the receipt decides.
#[test]
fn a_feed_is_merged_in_chunks_whatever_happens_to_the_sink() {
    for fault in [None, Some("exit_after_commit")] {
        for size in [1, 3, 100] {
            let d = tempfile::tempdir().unwrap();
            log(d.path(), EVENTS);
            let p = ledger(d.path(), &["users", "orders"], fault);
            let report = tuned(d.path(), size).run(&p, &Cancel::default(), &mut |_| {}).unwrap();
            assert!(report.succeeded(), "{fault:?} {size}: {report:?}");
            let s = &report.streams;
            assert_eq!(u64::from(s[0].commits), 10u64.div_ceil(size));
            assert_eq!((s[0].rows, s[1].rows), (7, 3), "every event once");
            assert_final(d.path());
            let log = read(d.path(), "log.json");
            assert_eq!((&log["first"], &log["events"]), (&json!(10), &json!([])));
        }
    }
}

#[test]
fn appended_changes_are_never_repeated_even_without_the_local_database() {
    let d = tempfile::tempdir().unwrap();
    log(d.path(), &EVENTS[..5]);
    let mut p = ledger(d.path(), &["orders"], Some("exit_after_commit"));
    p.streams[0].write = Some(WriteMode::Append);
    let r = tuned(d.path(), 2);
    assert!(r.run(&p, &Cancel::default(), &mut |_| {}).unwrap().succeeded());
    forget(d.path());
    append_log(d.path(), &EVENTS[5..]);
    assert!(r.run(&p, &Cancel::default(), &mut |_| {}).unwrap().succeeded());
    assert_eq!(history(d.path(), "orders"), [7, 7, 8]);
}

/// The commit landed, but the source was never told, because the runner died too.
#[test]
fn the_next_run_acknowledges_what_the_last_one_could_not() {
    let d = tempfile::tempdir().unwrap();
    log(d.path(), EVENTS);
    let p = ledger(d.path(), &["users", "orders"], None);
    good(d.path(), &p);
    let done = read(d.path(), "log.json");
    log(d.path(), EVENTS);
    let report = good(d.path(), &p);
    assert_eq!(report.streams[0].commits, 0, "nothing was new");
    assert_eq!(read(d.path(), "log.json"), done);
    assert_final(d.path());
}

#[test]
fn a_trimmed_log_asks_for_a_reload() {
    let d = tempfile::tempdir().unwrap();
    log(d.path(), &EVENTS[..1]);
    let p = ledger(d.path(), &["users"], None);
    good(d.path(), &p);
    let mut trimmed = read(d.path(), "log.json");
    trimmed["first"] = 5.into();
    write(d.path(), "log.json", &trimmed);
    let f = bad(d.path(), &p);
    assert_eq!(f.class, ErrorClass::PositionLost);
    assert!(f.next.contains("reload"), "{f}");
}

/// Users already have rows, orders are new: one position cannot serve both.
#[test]
fn a_group_that_grew_starts_over_or_is_refused() {
    let d = tempfile::tempdir().unwrap();
    log(d.path(), &EVENTS[..1]);
    let mut one = ledger(d.path(), &["users"], None);
    one.streams[0].write = Some(WriteMode::Append);
    good(d.path(), &one);
    append_log(d.path(), &EVENTS[..2]);
    let mut p = ledger(d.path(), &["users", "orders"], None);
    p.streams.iter_mut().for_each(|s| s.write = Some(WriteMode::Append));
    let f = run(d.path(), &p).unwrap_err().remove(0);
    assert!(f.what.contains("different positions"), "{f}");
    assert_eq!(history(d.path(), "users"), [1]);
}

#[test]
fn a_half_committed_group_is_noticed() {
    let d = tempfile::tempdir().unwrap();
    log(d.path(), EVENTS);
    // Dies before the runner sees the answer, with a receipt in one target only.
    let p = ledger(d.path(), &["users", "orders"], Some("partial_receipts"));
    good(d.path(), &p);
    let store = Store::open(&d.path().join("state.db")).unwrap();
    let session = store.latest_commits("test").unwrap().remove(0).session;
    drop(store);
    // As if the runner had died before it could write the outcome down.
    let sql = "UPDATE commits SET status = 'pending' WHERE session = ?";
    let db = rusqlite::Connection::open(d.path().join("state.db")).unwrap();
    db.execute(sql, [&session]).unwrap();
    append_log(d.path(), &EVENTS[..2]);
    // The positions differ too, which merging could repair by starting over, were it not for this.
    let report = run(d.path(), &ledger(d.path(), &["users", "orders"], None)).unwrap();
    let f = report.streams[0].failure.clone().unwrap();
    assert!(f.what.contains("partly committed") && matches!(f.changed, Changed::Yes(_)), "{f}");
}

const ROWS: i64 = 20_000;

fn generated(dir: &Path, source: Option<&str>, sink: Option<&str>) -> Pipeline {
    let mut p = pipeline("fake", dir, "fake", dir, &["numbers"]);
    p.source.settings = json!({"rows": ROWS, "fault": source});
    p.sink.settings["fault"] = sink.into();
    p
}
fn total(dir: &Path) -> (i64, i64) {
    let Ok(bytes) = std::fs::read(dir.join("numbers.json")) else { return (0, 0) };
    let v: Value = serde_json::from_slice(&bytes).unwrap();
    (v["rows"].as_i64().unwrap(), v["sum"].as_i64().unwrap())
}
const fn loads(n: i64) -> (i64, i64) {
    (n * ROWS, n * (ROWS * (ROWS - 1) / 2))
}

/// These faults come back on every try, so only a landed commit can succeed.
#[test]
fn faults_at_every_step_never_leave_a_wrong_total() {
    let source = ["read_error", "read_panic", "read_exit"];
    let sink = ["write_error", "write_panic", "write_exit", "write_lose_row", "exit_before_commit"];
    let landed = ["exit_after_commit", "panic_after_commit", "wrong_receipt"];
    let cases = source.iter().map(|f| (Some(*f), None, false));
    let cases = cases.chain(sink.iter().map(|f| (None, Some(*f), false)));
    for (from, to, lands) in cases.chain(landed.iter().map(|f| (None, Some(*f), true))) {
        let d = tempfile::tempdir().unwrap();
        let set = |mut p: Pipeline| {
            (p.streams[0].read, p.streams[0].write) = (Some(Read::Full), Some(WriteMode::Append));
            p
        };
        good(d.path(), &set(generated(d.path(), None, None)));
        let report = run(d.path(), &set(generated(d.path(), from, to))).unwrap();
        let failure = report.streams[0].failure.as_ref();
        assert_eq!(failure.is_none(), lands, "{from:?} {to:?}: {failure:?}");
        assert_eq!(total(d.path()), loads(1 + i64::from(lands)), "{from:?} {to:?}");
        if let Some(f) = failure {
            assert!(matches!(f.changed, Changed::No(_)) && !f.next.is_empty(), "{f}");
            let retried = f.class == ErrorClass::Disconnected;
            assert_eq!(report.streams[0].retries, if retried { 3 } else { 0 }, "{f}");
        }
        good(d.path(), &set(generated(d.path(), None, None)));
        assert_eq!(total(d.path()), loads(2 + i64::from(lands)), "after {from:?} {to:?}");
    }
}

#[test]
fn a_connector_that_dies_is_named_rather_than_its_peer() {
    let d = tempfile::tempdir().unwrap();
    for (from, to, name) in [
        (Some("read_exit"), None, "source fake"),
        (None, Some("write_exit"), "sink fake"),
        (Some("read_error"), None, "injected read error"),
        (None, Some("write_error"), "injected write error"),
    ] {
        let f = bad(d.path(), &generated(d.path(), from, to));
        assert!(f.what.contains(name), "{f}");
    }
}

#[test]
fn progress_is_reported() {
    let d = tempfile::tempdir().unwrap();
    let rows = 20_000_000;
    let mut p = generated(d.path(), None, None);
    p.source.settings["rows"] = rows.into();
    p.source.settings["batch"] = 100.into();
    let mut seen = vec![];
    let report = runner(d.path()).run(&p, &Cancel::default(), &mut |e| {
        if let Event::Progress { rows, .. } = e {
            seen.push(rows);
        }
    });
    assert!(report.unwrap().succeeded());
    assert!(!seen.is_empty() && seen.is_sorted() && *seen.last().unwrap() <= rows, "{seen:?}");
}
