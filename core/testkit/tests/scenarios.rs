//! Change feeds, positions, grouped commits, limits and settings, across real processes.

use elver_protocol::{client::Client, *};
use elver_testkit::{lock, lookup, Load, Loaded};
use serde_json::{json, Value};
use std::path::Path;
use std::process::Command;
use std::time::Duration;

const LEDGER: &str = env!("CARGO_BIN_EXE_elver-connector-ledger");
const FAKE: &str = env!("CARGO_BIN_EXE_elver-connector-fake");

fn spawn(program: &str) -> Client {
    Client::spawn(Command::new(program), Duration::from_secs(20)).unwrap()
}
fn configured(role: Role, config: Value) -> Client {
    let c = spawn(LEDGER);
    c.call(Request::Configure { role, config, streams: vec![] }).unwrap();
    c
}
fn streams(names: &[&str]) -> Vec<StreamId> {
    names.iter().map(|n| StreamId { namespace: None, name: n.to_string() }).collect()
}
fn write_log(dir: &Path, events: &[(&str, i64, Option<&str>)]) {
    let text = |v: &str| json!({"Text": v});
    let column = |name, kind| json!({"name": name, "type": {"kind": kind}, "nullable": true});
    let table = json!({
        "schema": {"fields": [column("id", "int64"), column("value", "text")]},
        "key": ["id"],
    });
    let events: Vec<_> = events
        .iter()
        .map(|(s, id, v)| {
            let value = v.map_or(json!("Null"), text);
            let row = json!([{"Int": id}, value]);
            json!({"stream": s, "row": row, "deleted": v.is_none(), "corrupt": *v == Some("BAD")})
        })
        .collect();
    let tables = json!({"users": table, "orders": table});
    let log = json!({"first": 0, "tables": tables, "base": {}, "events": events});
    std::fs::write(dir.join("log.json"), log.to_string()).unwrap();
}
/// `{id: value}` of a two-column table in the ledger's database.
fn rows(db: &Value, table: &str) -> Value {
    let rows = db["tables"][table]["rows"].as_array().unwrap();
    let pair = |r: &Value| (r[0]["Int"].to_string(), r[1]["Text"].clone());
    Value::Object(rows.iter().map(pair).collect())
}
fn read(dir: &Path, file: &str) -> Value {
    serde_json::from_slice(&std::fs::read(dir.join(file)).unwrap()).unwrap()
}

struct Run<'a> {
    dir: &'a Path,
    names: &'a [&'a str],
    mode: WriteMode,
    max_rows: Option<u64>,
    max_rejected: u64,
    fault: Option<&'a str>,
}

impl Run<'_> {
    /// Fresh processes each time, so only what was committed can carry over.
    fn go(&self, run_id: &str) -> Result<Loaded> {
        let load = Load {
            source: &configured(Role::Source, json!({"dir": self.dir})),
            sink: &configured(Role::Sink, json!({"dir": self.dir, "fault": self.fault})),
            streams: &streams(self.names),
            run_id,
            mode: self.mode,
            resume: Some(self.max_rows),
            partitions: 3,
            max_rejected: self.max_rejected,
            lanes: self.dir,
        };
        load.run()
    }
}

fn merge<'a>(dir: &'a Path, names: &'a [&'a str]) -> Run<'a> {
    Run { dir, names, mode: WriteMode::Merge, max_rows: None, max_rejected: 0, fault: None }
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
    let db = read(dir, "db.json");
    assert_eq!(rows(&db, "users"), json!({"1": "anna", "3": "cleo"}));
    assert_eq!(rows(&db, "orders"), json!({"7": "paid", "8": "new"}));
}

/// Changes to one row are spread over three lanes, so this also proves the sequence decides.
#[test]
fn changes_and_deletes_apply_in_order_whatever_the_commit_size() {
    for size in 1..=EVENTS.len() as u64 {
        let dir = tempfile::tempdir().unwrap();
        write_log(dir.path(), EVENTS);
        let run = Run { max_rows: Some(size), ..merge(dir.path(), &["users", "orders"]) };
        let mut rounds = 1;
        while run.go(&format!("r{rounds}")).unwrap().more {
            rounds += 1;
        }
        assert_eq!(rounds, (EVENTS.len() as u64).div_ceil(size), "commit size {size}");
        assert_final(dir.path());
        let log = read(dir.path(), "log.json");
        assert_eq!((&log["first"], &log["events"]), (&json!(10), &json!([])), "released");
    }
}

#[test]
fn appending_changes_keeps_the_full_history() {
    let dir = tempfile::tempdir().unwrap();
    write_log(dir.path(), EVENTS);
    Run { mode: WriteMode::Append, ..merge(dir.path(), &["orders"]) }.go("a").unwrap();
    let db = read(dir.path(), "db.json");
    let history = db["tables"]["orders"]["rows"].as_array().unwrap();
    let brief: Vec<_> = history
        .iter()
        .map(|r| (r[3]["Int"].as_i64(), r[0]["Int"].as_i64(), r[2]["Bool"].as_bool()))
        .collect();
    let change = |seq, id| (Some(seq), Some(id), Some(false));
    assert_eq!(brief, [change(2, 7), change(5, 7), change(7, 8)]);
}

/// Data landed, but the source was never told. The next run must release it and lose nothing.
#[test]
fn crash_between_commit_and_acknowledge_is_repaired() {
    let dir = tempfile::tempdir().unwrap();
    write_log(dir.path(), EVENTS);
    let names = ["users", "orders"];
    let crash =
        Run { fault: Some("exit_after_commit"), max_rows: Some(4), ..merge(dir.path(), &names) };
    assert_eq!(crash.go("a").unwrap_err().class, ErrorClass::CommitUnknown);
    assert_eq!(read(dir.path(), "log.json")["first"], 0, "not released yet");
    let next = merge(dir.path(), &names).go("b").unwrap();
    let rows: u64 = next.receipts.iter().map(|r| r.rows).sum();
    assert_eq!(rows, 6, "only what the first run had not committed");
    assert_final(dir.path());
}

#[test]
fn a_trimmed_log_is_reported_not_skipped() {
    let dir = tempfile::tempdir().unwrap();
    write_log(dir.path(), EVENTS);
    Run { max_rows: Some(2), ..merge(dir.path(), &["users"]) }.go("a").unwrap();
    let before = std::fs::read(dir.path().join("db.json")).unwrap();
    std::fs::write(
        dir.path().join("log.json"),
        r#"{"first": 5, "tables": {}, "base": {}, "events": []}"#,
    )
    .unwrap();
    let mut log = read(dir.path(), "log.json");
    log["tables"]["users"] = json!({"schema": {"fields": []}, "key": []});
    std::fs::write(dir.path().join("log.json"), log.to_string()).unwrap();
    let e = merge(dir.path(), &["users"]).go("b").unwrap_err();
    assert_eq!(e.class, ErrorClass::PositionLost, "{e}");
    assert_eq!(std::fs::read(dir.path().join("db.json")).unwrap(), before);
}

#[test]
fn a_half_committed_group_is_never_called_committed() {
    let dir = tempfile::tempdir().unwrap();
    write_log(dir.path(), EVENTS);
    let names = ["users", "orders"];
    Run { fault: Some("partial_receipts"), ..merge(dir.path(), &names) }.go("a").unwrap();
    let sink = configured(Role::Sink, json!({"dir": dir.path()}));
    lock(&sink, &streams(&names), "b").unwrap();
    assert!(lookup(&sink, "a", 0).unwrap_err().message.contains("partly committed"));
    assert!(lookup(&sink, "never", 0).unwrap().is_none());
}

#[test]
fn bad_rows_fail_unless_allowed_and_are_then_reported() {
    let dir = tempfile::tempdir().unwrap();
    write_log(dir.path(), &[("users", 1, Some("ann")), ("users", 2, Some("BAD"))]);
    assert!(merge(dir.path(), &["users"]).go("a").is_err());
    assert!(!dir.path().join("db.json").exists(), "nothing was loaded");
    let done = Run { max_rejected: 1, ..merge(dir.path(), &["users"]) }.go("b").unwrap();
    assert_eq!((done.receipts[0].rows, done.rejected.count), (1, 1));
    assert_eq!(done.rejected.samples, ["change 2: a value does not fit its column"]);
}

/// A position that moved past unread rows would lose them for good.
#[test]
fn position_is_withheld_until_everything_was_read() {
    let dir = tempfile::tempdir().unwrap();
    write_log(dir.path(), EVENTS);
    let source = configured(Role::Source, json!({"dir": dir.path()}));
    let open = StreamOpen { stream: streams(&["users"]).remove(0), cursor: None, repeats: false };
    let mode = ReadMode::Resume { position: None, max_rows: None };
    source.call(Request::OpenRead(OpenSpec { streams: vec![open], mode })).unwrap();
    assert!(source.call(Request::FinishRead).is_err(), "not even planned");
    let spec = ReadSpec {
        columns: None,
        window: None,
        target_partitions: 2,
        max_rejected: 0,
        required: vec![],
        keep_rejected: false,
    };
    source.call(Request::PlanRead { stream: 0, spec }).unwrap();
    let e = source.call(Request::FinishRead).unwrap_err();
    assert!(e.message.contains("2 partitions were not read"), "{e}");
}

#[test]
fn a_chunk_commits_once() {
    let dir = tempfile::tempdir().unwrap();
    let sink = configured(Role::Sink, json!({"dir": dir.path()}));
    lock(&sink, &streams(&["users"]), "a").unwrap();
    let schema = Schema { fields: vec![Field::new("id", ColumnType::Int64, false)] };
    let load = StreamLoad {
        schema,
        mode: WriteMode::Append,
        key: vec![],
        changes: false,
        alter: vec![],
        dedup_cursor: None,
        errors: false,
        chunks: false,
    };
    sink.call(Request::Prepare { streams: vec![load] }).unwrap();
    let commit = |chunk, streams| {
        let stream = StreamCommit { staged_rows: 0, state: Value::Null };
        sink.call(Request::Commit(CommitSpec {
            chunk,
            last: false,
            streams: vec![stream; streams],
        }))
    };
    assert!(commit(0, 2).is_err(), "covers a target that is not locked");
    commit(0, 1).unwrap();
    commit(1, 1).unwrap();
    assert!(commit(1, 1).unwrap_err().message.contains("already committed"));
}

#[test]
fn limits_are_refused_with_their_reason() {
    let fake = spawn(FAKE);
    fake.call(Request::Configure {
        role: Role::Source,
        config: json!({"rows": 1}),
        streams: vec![],
    })
    .unwrap();
    let open = StreamOpen { stream: streams(&["numbers"]).remove(0), cursor: None, repeats: false };
    let mode = ReadMode::Resume { position: None, max_rows: None };
    let e = fake.call(Request::OpenRead(OpenSpec { streams: vec![open], mode })).unwrap_err();
    assert_eq!(e.message, "cannot continue from a saved position: generated rows never change");
}

#[test]
fn settings_are_checked_and_secrets_never_echoed() {
    let c = spawn(LEDGER);
    let role = Role::Source;
    let config = json!({"dirr": "/x", "password": 5});
    let e = c.call(Request::Configure { role, config, streams: vec![] }).unwrap_err().message;
    assert!(e.contains(r#"did you mean "dir"?"#) && e.contains("must be text"), "{e}");
    let config = json!({"dir": "/x", "password": "hunter2"});
    c.call(Request::Configure { role, config, streams: vec![] }).unwrap();
    assert_eq!(c.call(Request::Check).unwrap_err().message, "login failed with ***");
}

#[test]
fn progress_counts_rows() {
    let dir = tempfile::tempdir().unwrap();
    write_log(dir.path(), EVENTS);
    let source = configured(Role::Source, json!({"dir": dir.path()}));
    let sink = configured(Role::Sink, json!({"dir": dir.path()}));
    let load = Load {
        source: &source,
        sink: &sink,
        streams: &streams(&["users", "orders"]),
        run_id: "a",
        mode: WriteMode::Merge,
        resume: Some(None),
        partitions: 2,
        max_rejected: 0,
        lanes: dir.path(),
    };
    load.run().unwrap();
    for side in [&source, &sink] {
        let reply = side.call(Request::Progress).unwrap();
        assert!(matches!(reply, Response::Progress { rows: 10 }), "{reply:?}");
    }
}
