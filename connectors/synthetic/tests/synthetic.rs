//! Checks for a generated source and a discarding sink.
//!
//! The conformance suite cannot judge this connector: it seeds arbitrary rows into a source,
//! applies changes and reads target rows back, and a generator/null pair can do none of that.
//! These tests make the equivalent checks through `elver_testkit::driver`: determinism across
//! partition counts and reruns, cursor and resume windows including update/delete lanes,
//! read-together, every sink write mode verified through the state file's counts, hashes and
//! receipts, chunk and commit-together atomicity, receipt lookup after a restart, alter, and
//! `state: none`. A generic testkit harness for this would have to know the connector's own
//! settings and state format, so the checks live here, with the connector they describe.

use elver_sdk::protocol::{
    Bound, ColumnType as T, CommitSpec, CursorValue, ErrorClass, Field, ReadMode, Request,
    Response, Role, Schema, Slot, StreamCommit, StreamLoad, Window, WriteMode,
};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, Loader};
use elver_testkit::peer::Feed;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

fn program() -> &'static str {
    env!("CARGO_BIN_EXE_elver-connector-synthetic")
}

fn source(config: Value) -> elver_sdk::protocol::client::Client {
    driver::start(program(), Role::Source, &config, &[]).unwrap()
}

fn sink(state: &Path) -> elver_sdk::protocol::client::Client {
    driver::start(program(), Role::Sink, &json!({"state": state.to_str().unwrap()}), &[]).unwrap()
}

fn state_file(dir: &Path) -> PathBuf {
    dir.join("state.json")
}

fn target(state: &Path, name: &str) -> Value {
    let text = std::fs::read_to_string(state).unwrap();
    let state: Value = serde_json::from_str(&text).unwrap();
    state["targets"][name].clone()
}

fn rows_of(state: &Path, name: &str) -> u64 {
    target(state, name)["rows"].as_u64().unwrap_or(0)
}

fn table(name: &str) -> TableDef {
    TableDef::new(name, &[("id", T::Int64), ("v", T::Text)], &["id"])
}

fn feed_rows(ids: &[i64]) -> Vec<Row> {
    ids.iter().map(|id| vec![Cell::Int(*id), Cell::text(format!("v{id}"))]).collect()
}

#[test]
fn no_feature_is_limited() {
    let client = source(json!({}));
    assert!(client.info.capabilities.limits.is_empty(), "{:?}", client.info.capabilities.limits);
    assert_eq!(client.info.name, "synthetic");
}

#[test]
fn generation_is_deterministic_across_partitions_and_reruns() {
    let config = json!({"rows": 500, "seed": 42});
    let one = driver::read_table(&source(config.clone()), "generated", 1, 0).unwrap();
    let many = driver::read_table(&source(config.clone()), "generated", 8, 0).unwrap();
    let again = driver::read_table(&source(config), "generated", 3, 0).unwrap();
    assert_eq!(one.rows.len(), 500);
    assert_eq!(one.rows, many.rows);
    assert_eq!(one.rows, again.rows);
    let other =
        driver::read_table(&source(json!({"rows": 500, "seed": 43})), "generated", 1, 0).unwrap();
    assert_ne!(one.rows, other.rows);
    // The default schema, with values that look like what they are.
    let names: Vec<_> = one.schema.fields.iter().map(|f| &*f.name).collect();
    assert_eq!(names, ["id", "name", "email", "amount", "created_at", "active"]);
    assert_eq!(one.rows[0][0], Cell::Int(1));
    let Cell::Text(email) = &one.rows[0][2] else { panic!("email is text") };
    assert!(email.contains('@'), "{email}");
    assert!(matches!(one.rows[0][3], Cell::Decimal(_)));
    assert!(matches!(one.rows[0][5], Cell::Bool(_)));
}

#[test]
fn every_type_and_generator() {
    let config = json!({
        "rows": 200, "seed": 7,
        "columns": [
            {"name": "id", "type": "int64", "generate": "sequence"},
            {"name": "small", "type": "int16", "generate": {"uniform": [-5, 5]}},
            {"name": "mid", "type": "int32"},
            {"name": "f32", "type": "float32", "generate": {"uniform": [0, 1]}},
            {"name": "f64", "type": "float64"},
            {"name": "amount", "type": "decimal(12,2)", "generate": {"uniform": ["0.01", "9.99"]}},
            {"name": "numeric", "type": "numeric", "generate": {"uniform": [0, 100]}},
            {"name": "flag", "type": "bool", "generate": {"probability": 1}},
            {"name": "status", "type": "text",
             "generate": {"choice": {"values": ["new", "paid"], "weights": [3, 1]}}},
            {"name": "fixed", "type": "text", "generate": {"constant": "same"}},
            {"name": "blob", "type": "binary", "generate": {"binary": {"length": 8}}},
            {"name": "day", "type": "date", "generate": {"between": ["2025-01-01", "2025-12-31"]}},
            {"name": "at", "type": "time"},
            {"name": "stamp", "type": "timestamp",
             "generate": {"between": ["2025-01-01", "2026-01-01"]}},
            {"name": "stamp_utc", "type": "timestamptz"},
            {"name": "uid", "type": "uuid", "generate": "uuid"},
            {"name": "doc", "type": "json", "generate": "json"},
            {"name": "who", "type": "text", "generate": "name"},
            {"name": "where", "type": "text", "generate": "address"},
            {"name": "note", "type": "text", "generate": "sentence", "null_rate": 0.5}
        ]
    });
    let got = driver::read_table(&source(config), "generated", 4, 0).unwrap();
    assert_eq!(got.rows.len(), 200);
    for row in &got.rows {
        assert!(matches!(row[1], Cell::Int(v) if (-5..=5).contains(&v)), "{:?}", row[1]);
        assert_eq!(row[7], Cell::Bool(true));
        assert!(matches!(&row[8], Cell::Text(s) if s == "new" || s == "paid"));
        assert_eq!(row[9], Cell::text("same"));
        assert!(matches!(&row[10], Cell::Bytes(b) if b.len() == 8));
        assert!(matches!(&row[15], Cell::Bytes(b) if b.len() == 16 && b[6] >> 4 == 4));
        let Cell::Text(doc) = &row[16] else { panic!("json is text") };
        assert!(serde_json::from_str::<Value>(doc).is_ok(), "{doc}");
    }
    let nulls = got.rows.iter().filter(|r| r[19] == Cell::Null).count();
    assert!((50..150).contains(&nulls), "{nulls} nulls of 200 at null_rate 0.5");
    // Choice weights: "new" is three quarters of the rows, roughly.
    let new = got.rows.iter().filter(|r| r[8] == Cell::text("new")).count();
    assert!(new > 100, "{new} of 200 chose the weight-3 value");
}

#[test]
fn bad_columns_fail_at_configure() {
    for config in [
        json!({"columns": [{"name": "a", "type": "int", "generate": "email"}]}),
        json!({"columns": [{"name": "_elver_x", "type": "int"}]}),
        json!({"update_rate": 0.9, "delete_rate": 0.9}),
        json!({"rows": -1}),
    ] {
        assert!(driver::start(program(), Role::Source, &config, &[]).is_err(), "{config}");
    }
}

#[test]
fn cursor_bounds_and_window() {
    let client = source(json!({"rows": 100, "seed": 3}));
    let bounds =
        driver::open(&client, &[driver::stream("generated")], Some("id"), ReadMode::Table).unwrap();
    let bounds = bounds[0].clone().unwrap();
    assert_eq!(bounds.max, Some(CursorValue::Int(100)));
    assert!(bounds.unique && !bounds.has_nulls);
    let spec = elver_sdk::protocol::ReadSpec {
        window: Some(Window {
            cursor: "id".into(),
            lower: Some(Bound { value: CursorValue::Int(10), inclusive: false }),
            upper: Some(Bound { value: CursorValue::Int(15), inclusive: true }),
            include_nulls: false,
        }),
        ..driver::spec(4)
    };
    let plan = driver::plan(&client, 0, spec).unwrap();
    let got = driver::read_to_end(&client, plan).unwrap();
    let ids: Vec<_> = got.rows.iter().map(|r| r[0].clone()).collect();
    assert_eq!(ids, [11, 12, 13, 14, 15].map(Cell::Int));

    // A non-monotonic cursor column is bounded by a scan, and nulls are reported.
    let client = source(json!({
        "rows": 50,
        "columns": [
            {"name": "id", "type": "int64", "generate": "sequence"},
            {"name": "note", "type": "text", "generate": "words", "null_rate": 0.5}
        ]
    }));
    let bounds =
        driver::open(&client, &[driver::stream("generated")], Some("note"), ReadMode::Table)
            .unwrap();
    let bounds = bounds[0].clone().unwrap();
    assert!(bounds.max.is_some() && bounds.has_nulls && !bounds.unique);
}

fn resume_read(
    client: &elver_sdk::protocol::client::Client,
    position: Option<Value>,
    max_rows: Option<u64>,
) -> driver::Got {
    driver::open(
        client,
        &[driver::stream("generated")],
        None,
        ReadMode::Resume { position, max_rows },
    )
    .unwrap();
    let plan = driver::plan(client, 0, driver::spec(3)).unwrap();
    assert!(plan.changes);
    assert_eq!(plan.key, ["id"]);
    driver::read_to_end(client, plan).unwrap()
}

#[test]
fn resume_batches_continue_and_mix_changes() {
    let config = json!({"rows": 20, "seed": 5, "update_rate": 0.25, "delete_rate": 0.1});
    let client = source(config);
    let first = resume_read(&client, None, None);
    assert_eq!(first.rows.len(), 20);
    assert!(first.rows.iter().all(|r| r[6] == Cell::Bool(false)));
    let position = first.end.position.clone().unwrap();

    let second = resume_read(&client, Some(position), None);
    assert_eq!(second.rows.len(), 20);
    let deleted: Vec<_> = second.rows.iter().filter(|r| r[6] == Cell::Bool(true)).collect();
    assert_eq!(deleted.len(), 2);
    // Deletes carry the key and nulls elsewhere.
    assert!(deleted.iter().all(|r| r[1] == Cell::Null));
    let fresh: Vec<_> =
        second.rows.iter().filter(|r| matches!(r[0], Cell::Int(id) if id > 20)).collect();
    assert_eq!(fresh.len(), 13);
    let seqs: Vec<_> = second.rows.iter().map(|r| r[7].clone()).collect();
    assert!(seqs.windows(2).all(|w| w[0] < w[1]), "sequence rises: {seqs:?}");

    // A position from other settings is lost, clearly.
    let other = source(json!({"rows": 20, "seed": 6}));
    let position = second.end.position.clone().unwrap();
    let e = driver::open(
        &other,
        &[driver::stream("generated")],
        None,
        ReadMode::Resume { position: Some(position), max_rows: None },
    )
    .unwrap_err();
    assert_eq!(e.class, ErrorClass::PositionLost);

    // A cut batch continues where it stopped.
    let client = source(json!({"rows": 10}));
    let a = resume_read(&client, None, Some(4));
    assert!(a.end.more);
    let b = resume_read(&client, a.end.position.clone(), Some(4));
    let c = resume_read(&client, b.end.position.clone(), Some(4));
    assert!(!c.end.more);
    let ids: Vec<_> = a.rows.iter().chain(&b.rows).chain(&c.rows).map(|r| r[0].clone()).collect();
    assert_eq!(ids, (1..=10).map(Cell::Int).collect::<Vec<_>>());
}

#[test]
fn streams_read_together_with_their_own_settings() {
    let client = driver::start(
        program(),
        Role::Source,
        &json!({"rows": 10}),
        &[("orders", json!({"rows": 30})), ("people", json!({"rows": 5, "seed": 9}))],
    )
    .unwrap();
    let found = driver::discover(&client).unwrap();
    let names: Vec<_> = found.iter().map(|s| &*s.id.name).collect();
    assert_eq!(names, ["orders", "people"]);
    driver::open(
        &client,
        &[driver::stream("orders"), driver::stream("people")],
        None,
        ReadMode::Table,
    )
    .unwrap();
    let mut counts = Vec::new();
    for stream in 0..2 {
        let plan = driver::plan(&client, stream, driver::spec(2)).unwrap();
        let (rows, _) = driver::read(&client, stream, &plan).unwrap();
        counts.push(rows.len());
    }
    driver::finish(&client).unwrap();
    assert_eq!(counts, [30, 5]);
}

#[test]
fn sink_write_modes_through_the_state_file() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_file(dir.path());
    let table = table("t");

    driver::load(sink(&state), "r1", WriteMode::Append, &table, &feed_rows(&[1, 2, 3])).unwrap();
    assert_eq!(rows_of(&state, "t"), 3);
    assert_eq!(target(&state, "t")["keys"].as_object().unwrap().len(), 3);

    // Merge: update 2, insert 4.
    driver::load(sink(&state), "r2", WriteMode::Merge, &table, &feed_rows(&[2, 4])).unwrap();
    assert_eq!(rows_of(&state, "t"), 4);

    // Merge changes: delete 1, update 3, by sequence.
    let lane = TableDef {
        name: "t".into(),
        schema: Schema {
            fields: vec![
                Field::new("id", T::Int64, false),
                Field::new("v", T::Text, true),
                Field::new("_elver_deleted", T::Bool, false),
                Field::new("_elver_seq", T::Int64, false),
            ],
        },
        key: vec!["id".into()],
    };
    let (loader, _status) = Loader::lock(sink(&state), "t", "r3").unwrap();
    loader
        .client
        .call(Request::Prepare {
            streams: vec![StreamLoad {
                schema: table.schema.clone(),
                mode: WriteMode::Merge,
                key: vec!["id".into()],
                changes: true,
                alter: vec![],
                dedup_cursor: None,
                errors: false,
                chunks: false,
            }],
        })
        .unwrap();
    loader
        .write(
            &lane,
            0,
            &[
                vec![Cell::Int(1), Cell::Null, Cell::Bool(true), Cell::Int(1)],
                vec![Cell::Int(3), Cell::text("new"), Cell::Bool(false), Cell::Int(2)],
            ],
        )
        .unwrap();
    loader.commit(0, true, 2).unwrap();
    assert_eq!(rows_of(&state, "t"), 3);
    drop(loader);

    // Replace resets, and a receipt can be looked up in a fresh process.
    driver::load(sink(&state), "r4", WriteMode::Replace, &table, &feed_rows(&[9])).unwrap();
    assert_eq!(rows_of(&state, "t"), 1);
    let client = sink(&state);
    let status = elver_testkit::lock(&client, &[driver::stream("t")], "r5").unwrap();
    assert_eq!(status[0].last_commit.as_ref().unwrap().run_id, "r4");
    let found = elver_testkit::lookup(&client, "r4", 0).unwrap().unwrap();
    assert_eq!(found[0].rows, 1);
    assert!(elver_testkit::lookup(&client, "nope", 0).unwrap().is_none());
    drop(client);

    // Alter: a wider table appends, and the stored schema grows.
    let wider = TableDef::new("t", &[("id", T::Int64), ("v", T::Text), ("w", T::Int32)], &["id"]);
    driver::load(
        sink(&state),
        "r6",
        WriteMode::Append,
        &wider,
        &[vec![Cell::Int(10), Cell::text("x"), Cell::Int(1)]],
    )
    .unwrap();
    let schema = target(&state, "t")["schema"]["fields"].clone();
    let names: Vec<_> =
        schema.as_array().unwrap().iter().map(|f| f["name"].as_str().unwrap()).collect();
    assert_eq!(names, ["id", "v", "w"]);
    assert_eq!(rows_of(&state, "t"), 2);
}

#[test]
fn chunks_replace_only_at_the_last_and_abort_discards() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_file(dir.path());
    let table = table("t");
    driver::load(sink(&state), "r1", WriteMode::Append, &table, &feed_rows(&[1, 2])).unwrap();

    let (loader, status) = Loader::lock(sink(&state), "t", "r2").unwrap();
    loader.prepare(&table, WriteMode::Replace, &status).unwrap();
    loader.write(&table, 0, &feed_rows(&[7, 8, 9])).unwrap();
    loader.commit(0, false, 3).unwrap();
    // The old rows are still the visible ones.
    assert_eq!(rows_of(&state, "t"), 2);
    loader.write(&table, 1, &feed_rows(&[10])).unwrap();
    loader.commit(1, true, 1).unwrap();
    assert_eq!(rows_of(&state, "t"), 4);
    drop(loader);

    // Abort: staged rows never land.
    let (loader, status) = Loader::lock(sink(&state), "t", "r3").unwrap();
    loader.prepare(&table, WriteMode::Append, &status).unwrap();
    loader.write(&table, 0, &feed_rows(&[11])).unwrap();
    loader.client.call(Request::Abort).unwrap();
    drop(loader);
    assert_eq!(rows_of(&state, "t"), 4);
}

#[test]
fn commit_together_is_atomic() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_file(dir.path());
    let client = sink(&state);
    let streams = [driver::stream("a"), driver::stream("b")];
    elver_testkit::lock(&client, &streams, "r1").unwrap();
    let load = |name: &str| StreamLoad {
        schema: table(name).schema,
        mode: WriteMode::Append,
        key: vec!["id".into()],
        changes: false,
        alter: vec![],
        dedup_cursor: None,
        errors: false,
        chunks: false,
    };
    client.call(Request::Prepare { streams: vec![load("a"), load("b")] }).unwrap();
    let lanes = driver::Lanes::new();
    for stream in 0..2 {
        let lane = lanes.next();
        client.call(Request::BindLane { lane: lane.clone() }).unwrap();
        let slot = Slot { stream, partition: 0, chunk: 0 };
        let waiting = client.send(Request::WriteLane { lane: lane.clone(), slot }).unwrap();
        let mut feed = Feed::connect(&lane, &table("x").schema).unwrap();
        feed.send(&feed_rows(&[1])).unwrap();
        feed.finish().unwrap();
        waiting.wait().unwrap();
    }
    // A wrong staged count for b refuses the whole commit: a does not land either.
    let spec = CommitSpec {
        chunk: 0,
        last: true,
        streams: vec![
            StreamCommit { staged_rows: 1, state: json!(null) },
            StreamCommit { staged_rows: 2, state: json!(null) },
        ],
    };
    assert!(client.call(Request::Commit(spec)).is_err());
    assert!(!state.exists() || rows_of(&state, "a") == 0);
    // The staged rows survived the refused commit, so the right count lands both together.
    let spec = CommitSpec {
        chunk: 0,
        last: true,
        streams: vec![
            StreamCommit { staged_rows: 1, state: json!(null) },
            StreamCommit { staged_rows: 1, state: json!(null) },
        ],
    };
    match client.call(Request::Commit(spec)).unwrap() {
        Response::Committed { receipts } => assert_eq!(receipts.len(), 2),
        other => panic!("{other:?}"),
    }
    assert_eq!(rows_of(&state, "a"), 1);
    assert_eq!(rows_of(&state, "b"), 1);
}

#[test]
fn synthetic_to_synthetic_resume_merges() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_file(dir.path());
    let src = source(json!({"rows": 20, "seed": 5, "update_rate": 0.25, "delete_rate": 0.1}));
    let dst = sink(&state);
    let lanes = driver::Lanes::new();
    let streams = [driver::stream("generated")];
    let load = |run: &'static str| elver_testkit::Load {
        source: &src,
        sink: &dst,
        streams: &streams,
        run_id: run,
        mode: WriteMode::Merge,
        resume: Some(None),
        partitions: 3,
        max_rejected: 0,
        lanes: lanes.path(),
    };
    load("r1").run().unwrap();
    assert_eq!(rows_of(&state, "generated"), 20);
    load("r2").run().unwrap();
    // 13 fresh, 5 updates, 2 deletes of earlier rows.
    assert_eq!(rows_of(&state, "generated"), 31);
}

#[test]
fn state_none_lives_only_in_the_process() {
    let client = driver::start(program(), Role::Sink, &json!({"state": "none"}), &[]).unwrap();
    let table = table("t");
    let (loader, status) = Loader::lock(client, "t", "r1").unwrap();
    loader.prepare(&table, WriteMode::Append, &status).unwrap();
    loader.write(&table, 0, &feed_rows(&[1, 2])).unwrap();
    loader.commit(0, true, 2).unwrap();
    let found = elver_testkit::lookup(&loader.client, "r1", 0).unwrap();
    assert!(found.is_some());
    drop(loader);
    // A new process remembers nothing.
    let client = driver::start(program(), Role::Sink, &json!({"state": "none"}), &[]).unwrap();
    let status = elver_testkit::lock(&client, &[driver::stream("t")], "r2").unwrap();
    assert!(status[0].schema.is_none() && status[0].last_commit.is_none());
}

#[test]
fn corrupt_state_and_saved_rows_fail_clearly() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_file(dir.path());
    std::fs::write(&state, "not json").unwrap();
    let client = sink(&state);
    let e = client.call(Request::Check).unwrap_err();
    assert!(e.message.contains("corrupt"), "{}", e.message);

    let saved = driver::start(program(), Role::Saved, &json!({}), &[]).unwrap();
    let e = saved.call(Request::Check).unwrap_err();
    assert!(e.message.contains("discards rows"), "{}", e.message);
}

#[test]
fn the_lock_is_exclusive_across_processes() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_file(dir.path());
    let first = sink(&state);
    elver_testkit::lock(&first, &[driver::stream("t")], "r1").unwrap();
    let second = sink(&state);
    let e = elver_testkit::lock(&second, &[driver::stream("t")], "r2").unwrap_err();
    assert_eq!(e.class, ErrorClass::Transient);
}

#[test]
fn sink_takes_every_type_and_errors_and_empty_commits() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_file(dir.path());
    let wide = TableDef::new(
        "wide",
        &[
            ("id", T::Int64),
            ("b", T::Bool),
            ("i16", T::Int16),
            ("i32", T::Int32),
            ("f32", T::Float32),
            ("f64", T::Float64),
            ("dec", T::Decimal { precision: 9, scale: 2 }),
            ("num", T::NumericText),
            ("txt", T::Text),
            ("bin", T::Binary),
            ("day", T::Date),
            ("at", T::Time),
            ("stamp", T::Timestamp { utc: true }),
            ("uid", T::Uuid),
            ("doc", T::Json),
        ],
        &["id"],
    );
    let row = vec![
        Cell::Int(1),
        Cell::Bool(true),
        Cell::Int(2),
        Cell::Int(3),
        Cell::float(1.5),
        Cell::float(-0.0),
        Cell::decimal(12345),
        Cell::text("1.2500"),
        Cell::text("x"),
        Cell::Bytes(vec![1, 2]),
        Cell::Int(20_000),
        Cell::Int(3_600_000_000),
        Cell::Int(1_700_000_000_000_000),
        Cell::Bytes(vec![7; 16]),
        Cell::text("{\"a\":1}"),
    ];
    driver::load(sink(&state), "r1", WriteMode::Append, &wide, std::slice::from_ref(&row)).unwrap();
    driver::load(sink(&state), "r2", WriteMode::Merge, &wide, &[row]).unwrap();
    assert_eq!(rows_of(&state, "wide"), 1);

    // A commit without rows still creates the target and a receipt.
    let empty = TableDef::new("empty", &[("id", T::Int64)], &["id"]);
    driver::load(sink(&state), "r3", WriteMode::Append, &empty, &[]).unwrap();
    assert_eq!(rows_of(&state, "empty"), 0);
    assert!(target(&state, "empty")["schema"].is_object());

    // The errors sink counts rejected rows under their own target, in the same state file.
    let errors =
        driver::start(program(), Role::Errors, &json!({"state": state.to_str().unwrap()}), &[])
            .unwrap();
    let (loader, status) = Loader::lock(errors, "t_errors", "r4").unwrap();
    let errors_table = table("t_errors");
    loader.prepare(&errors_table, WriteMode::Append, &status).unwrap();
    loader.write(&errors_table, 0, &feed_rows(&[1])).unwrap();
    loader.commit(0, true, 1).unwrap();
    drop(loader);
    assert_eq!(rows_of(&state, "t_errors"), 1);

    // A state path in a missing directory is a config error at check.
    let bad = driver::start(
        program(),
        Role::Sink,
        &json!({"state": dir.path().join("nope/state.json").to_str().unwrap()}),
        &[],
    )
    .unwrap();
    assert!(bad.call(Request::Check).is_err());
    // And the source checks clean.
    source(json!({})).call(Request::Check).unwrap();
}

#[test]
fn resume_appended_is_a_history() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_file(dir.path());
    let src = source(json!({"rows": 10, "update_rate": 0.2, "delete_rate": 0.1}));
    let dst = sink(&state);
    let lanes = driver::Lanes::new();
    let streams = [driver::stream("generated")];
    for run in ["r1", "r2"] {
        elver_testkit::Load {
            source: &src,
            sink: &dst,
            streams: &streams,
            run_id: run,
            mode: WriteMode::Append,
            resume: Some(None),
            partitions: 2,
            max_rejected: 0,
            lanes: lanes.path(),
        }
        .run()
        .unwrap();
    }
    assert_eq!(rows_of(&state, "generated"), 20);
    assert_eq!(target(&state, "generated")["history"], json!(true));
}
