//! What is special about writing to topics.

mod common;

use common::{Topics, PATIENCE, PROGRAM};
use elver_sdk::protocol::*;
use elver_sdk::{Error, Result};
use elver_testkit::conformance::Sandbox;
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, Loader};
use elver_testkit::peer::Feed;
use rdkafka::producer::Producer;
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;

fn topics() -> Option<Topics> {
    Some(Topics::new(&common::brokers()?))
}

fn pairs() -> TableDef {
    TableDef::new("t", &[("id", ColumnType::Int64), ("v", ColumnType::Int64)], &["id"])
}

fn row(id: i64, v: i64) -> Row {
    vec![Cell::Int(id), Cell::Int(v)]
}

fn lock(config: &Value, run: &str) -> Result<(Loader, TargetStatus)> {
    Loader::lock(driver::start(PROGRAM, Role::Sink, config, &[])?, "t", run)
}

fn load(config: &Value, run: &str, mode: WriteMode, table: &TableDef, rows: &[Row]) -> Result<()> {
    driver::load(driver::start(PROGRAM, Role::Sink, config, &[])?, run, mode, table, rows)
}

fn there(topics: &Topics, table: &TableDef) -> Vec<Row> {
    let mut rows = topics.read_target(table).unwrap().unwrap_or_default();
    rows.sort();
    rows
}

/// Kafka's own consumer, or nothing if this runs without its container.
fn console(topics: &Topics, topic: &str) -> Option<Vec<String>> {
    let container = std::env::var("ELVER_TEST_KAFKA_CONTAINER");
    let container = container.unwrap_or_else(|_| "elver-test-service".into());
    let program = "/opt/kafka/bin/kafka-console-consumer.sh";
    let mut command = Command::new("docker");
    command.args(["exec", &container, program, "--bootstrap-server", &topics.brokers]);
    command.args(["--topic", &topics.full(topic), "--from-beginning", "--timeout-ms", "5000"]);
    command.args(["--isolation-level", "read_committed"]);
    command.args(["--property", "print.key=true", "--property", "key.separator=|"]);
    let out = command.output().ok()?;
    let text = String::from_utf8(out.stdout).unwrap();
    if !String::from_utf8_lossy(&out.stderr).contains("Processed a total of") {
        println!("no container {container:?} with Kafka's own consumer, so it does not read");
        return None;
    }
    let mut lines: Vec<_> = text.lines().filter(|l| l.starts_with('{')).map(String::from).collect();
    lines.sort();
    Some(lines)
}

#[test]
fn others_read_what_was_committed() {
    let Some(topics) = topics() else { return };
    let config = topics.with(json!({"partitions": 2, "replication": 1}));
    load(&config, "a", WriteMode::Append, &pairs(), &[row(1, 1), row(2, 2)]).unwrap();
    assert_eq!(topics.partitions("t"), 2);
    let (loader, status) = lock(&config, "b").unwrap();
    loader.prepare(&pairs(), WriteMode::Append, &status).unwrap();
    loader.write(&pairs(), 0, &[row(3, 3)]).unwrap();
    // On its way, but not committed.
    let committed = ["{\"id\":1}|{\"id\":1,\"v\":1}", "{\"id\":2}|{\"id\":2,\"v\":2}"];
    if let Some(lines) = console(&topics, "t") {
        assert_eq!(lines, committed);
    }
    loader.commit(0, true, 1).unwrap();
    if let Some(lines) = console(&topics, "t") {
        assert_eq!(lines[..2], committed);
        assert_eq!(lines[2], "{\"id\":3}|{\"id\":3,\"v\":3}");
    }
    assert_eq!(there(&topics, &pairs()), [row(1, 1), row(2, 2), row(3, 3)]);
}

#[test]
fn an_older_run_is_shut_out() {
    let Some(topics) = topics() else { return };
    let config = topics.config();
    let old = lock(&config, "old").unwrap();
    old.0.prepare(&pairs(), WriteMode::Append, &old.1).unwrap();
    old.0.write(&pairs(), 0, &[row(1, 1)]).unwrap();
    old.0.commit(0, false, 1).unwrap();
    old.0.write(&pairs(), 1, &[row(2, 1)]).unwrap();
    let new = lock(&config, "new").unwrap();
    assert_eq!(new.1.last_commit.as_ref().unwrap().run_id, "old");
    let e = old.0.commit(1, true, 1).unwrap_err();
    assert!(e.message.contains("another run of this pipeline took over"), "{e}");
    new.0.prepare(&pairs(), WriteMode::Append, &new.1).unwrap();
    new.0.write(&pairs(), 0, &[row(3, 2)]).unwrap();
    new.0.commit(0, true, 1).unwrap();
    assert_eq!(there(&topics, &pairs()), [row(1, 1), row(3, 2)]);
}

/// Hands everything on, but the first answers to the end of a transaction are lost. It says that
/// it is the server, as clients go where they are told.
fn forgetful(server: String, lose: usize) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = listener.local_addr().unwrap();
    let lost = Arc::new(AtomicUsize::new(0));
    std::thread::spawn(move || {
        for client in listener.incoming() {
            let (mut client, mut server) = (client.unwrap(), TcpStream::connect(&server).unwrap());
            let (mut from, mut to) = (client.try_clone().unwrap(), server.try_clone().unwrap());
            let (lost, forget) = (lost.clone(), Arc::new(AtomicBool::new(false)));
            let hears = forget.clone();
            std::thread::spawn(move || {
                while let Some(message) = message(&mut from) {
                    // The number of EndTxn. Its body ends with whether it is a commit.
                    let end = message[4..6] == [0, 26];
                    let commit = end && message[message.len() - 2..].contains(&1);
                    if commit && lost.fetch_add(1, SeqCst) < lose {
                        hears.store(true, SeqCst);
                    }
                    if to.write_all(&message).is_err() {
                        break;
                    }
                }
                let _ = to.shutdown(Shutdown::Write);
            });
            std::thread::spawn(move || {
                while let Some(mut message) = message(&mut server) {
                    if forget.load(SeqCst) {
                        break;
                    }
                    // Ports in answers, after the name of the host.
                    let host = b"127.0.0.1";
                    let last =
                        if message.len() < 4096 { message.len().saturating_sub(12) } else { 0 };
                    for i in 0..last {
                        let end = i + host.len();
                        if &message[i..end] == host {
                            message[end..end + 4]
                                .copy_from_slice(&u32::from(at.port()).to_be_bytes());
                        }
                    }
                    if client.write_all(&message).is_err() {
                        break;
                    }
                }
                let _ = client.shutdown(Shutdown::Both);
            });
        }
    });
    at
}

/// A message with its length in front.
fn message(from: &mut TcpStream) -> Option<Vec<u8>> {
    let mut length = [0; 4];
    from.read_exact(&mut length).ok()?;
    let mut all = length.to_vec();
    all.resize(4 + u32::from_be_bytes(length) as usize, 0);
    from.read_exact(&mut all[4..]).ok()?;
    Some(all)
}

#[test]
fn a_commit_whose_answer_is_lost_happens_once() {
    let Some(topics) = topics() else { return };
    // The library asks again by itself, more than once.
    for (run, lose) in [(0, 1), (1, 3)] {
        let mut config = topics.config();
        config["brokers"] = json!(forgetful(topics.brokers.clone(), lose).to_string());
        load(&config, &run.to_string(), WriteMode::Append, &pairs(), &[row(run, 0)]).unwrap();
        let rows: Vec<_> = (0..=run).map(|r| row(r, 0)).collect();
        assert_eq!(there(&topics, &pairs()), rows);
    }
}

/// The run that comes after one that died in its commit has to find out how that ended.
#[test]
fn a_commit_is_known_after_its_program_died() {
    let Some(topics) = topics() else { return };
    let config = topics.config();
    for run in 0..12_i64 {
        let id = run.to_string();
        let (loader, status) = lock(&config, &id).unwrap();
        loader.prepare(&pairs(), WriteMode::Append, &status).unwrap();
        loader.write(&pairs(), 0, &[row(run, 0)]).unwrap();
        let waiting = loader.send_commit(0, true, 1).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(run as u64));
        loader.client.kill();
        drop(waiting);
        let (_, status) = lock(&config, "after").unwrap();
        let counts = status.last_commit.is_some_and(|c| c.run_id == id);
        assert_eq!(there(&topics, &pairs()).contains(&row(run, 0)), counts, "run {run}");
    }
}

#[test]
fn targets_that_do_not_fit_are_refused() {
    let Some(topics) = topics() else { return };
    let config = topics.config();
    let refused = |mode, table: &TableDef, rows: &[Row], why: &str| {
        let e = load(&config, "r", mode, table, rows).expect_err(why);
        assert!(e.message.contains(why), "{e}");
        e
    };
    topics.create("t", 1, &[("max.message.bytes", "2000")]);
    refused(WriteMode::Merge, &pairs(), &[row(1, 1)], "is not compacted");
    // Settings of a topic are left as they are.
    assert!(!common::compacted(&topics, "t"));
    let text = TableDef::new("t", &[("id", ColumnType::Int64), ("v", ColumnType::Text)], &["id"]);
    let long: String =
        (0..90_000_u32).map(|i| char::from(b'!' + (i % 1009 * i % 90) as u8)).collect();
    let large = [vec![Cell::Int(1), Cell::text(long)]];
    let e = refused(WriteMode::Append, &text, &large, "max.message.bytes");
    assert_ne!(e.class, ErrorClass::Transient);
    assert!(there(&topics, &pairs()).is_empty());

    topics.delete("t");
    load(&config, "a", WriteMode::Merge, &pairs(), &[row(1, 1), row(2, 1)]).unwrap();
    let narrow = TableDef::new("t", &[("id", ColumnType::Int64)], &["id"]);
    refused(WriteMode::Merge, &narrow, &[vec![Cell::Int(1)]], "would be lost");
    let mut loose = pairs();
    loose.schema.fields[0].nullable = true;
    refused(WriteMode::Merge, &loose, &[vec![Cell::Null, Cell::Int(1)]], "null in \"id\"");
    assert_eq!(there(&topics, &pairs()), [row(1, 1), row(2, 1)]);

    let e = driver::start(PROGRAM, Role::Sink, &config, &[])
        .and_then(|sink| elver_testkit::lock(&sink, &[driver::stream("a b")], "r").map(drop));
    assert!(e.unwrap_err().message.contains("a topic cannot be called"));
    let copies = topics.with(json!({"replication": 3, "prefix": format!("{}r-", topics.prefix)}));
    let e = lock(&copies, "r").err().unwrap();
    assert!(e.message.contains("set replication"), "{e}");
}

/// What a broken lane has sent is in the transaction, so writing it again would double it.
#[test]
fn a_broken_lane_spoils_its_chunk() {
    let Some(topics) = topics() else { return };
    let config = topics.config();
    let (loader, status) = lock(&config, "a").unwrap();
    loader.prepare(&pairs(), WriteMode::Append, &status).unwrap();
    let lanes = driver::Lanes::new();
    let lane = lanes.next();
    loader.client.call(Request::BindLane { lane: lane.clone() }).unwrap();
    let slot = Slot { stream: 0, partition: 50, chunk: 0 };
    let waiting = loader.client.send(Request::WriteLane { lane: lane.clone(), slot }).unwrap();
    let mut feed = Feed::connect(&lane, &pairs().schema).unwrap();
    feed.send(&[row(1, 1)]).unwrap();
    drop(feed);
    waiting.wait().unwrap_err();
    loader.write(&pairs(), 0, &[row(1, 1)]).unwrap();
    let e = loader.commit(0, true, 1).unwrap_err();
    assert!(e.message.contains("a lane failed"), "{e}");
    assert!(there(&topics, &pairs()).is_empty());
    drop(loader);
    load(&config, "a", WriteMode::Append, &pairs(), &[row(1, 1)]).unwrap();
    assert_eq!(there(&topics, &pairs()), [row(1, 1)]);
}

/// A topic that was made anew has none of the columns that are known of the old one.
#[test]
fn a_target_made_anew_starts_again() {
    let Some(topics) = topics() else { return };
    let config = topics.config();
    load(&config, "a", WriteMode::Append, &pairs(), &[row(1, 1)]).unwrap();
    let (loader, status) = lock(&config, "b").unwrap();
    assert!(status.schema.is_some());
    drop(loader);
    topics.delete("t");
    assert!(lock(&config, "c").unwrap().1.schema.is_none());
    topics.create("t", 1, &[]);
    assert!(lock(&config, "d").unwrap().1.schema.is_none());
    load(&config, "e", WriteMode::Append, &pairs(), &[row(2, 2)]).unwrap();
    assert_eq!(there(&topics, &pairs()), [row(2, 2)]);
}

/// Rows reach a merge as they are, and leave it as the last of each key, or a deletion.
#[test]
fn changes_go_from_topic_to_topic() {
    let Some(topics) = topics() else { return };
    let producer = topics.producer();
    let put = |id: i64, v: Option<i64>| {
        let (key, value) = (json!({"id": id}).to_string(), v.map(|v| json!({"v": v}).to_string()));
        let value = value.as_ref().map(|v| v.as_bytes());
        topics.send(&producer, "from", None, Some(key.as_bytes()), value);
    };
    topics.create("from", 3, &[]);
    for v in 0..20 {
        (0..50).for_each(|id| put(id, Some(v)));
    }
    (0..10).for_each(|id| put(id, None));
    producer.flush(PATIENCE).unwrap();
    let settings = topics.with(json!({"value": "json", "changes": true, "key": "id"}));
    let source = driver::start(PROGRAM, Role::Source, &settings, &[]).unwrap();
    let mut to = topics.config();
    let prefix = format!("{}to-", topics.prefix);
    to["prefix"] = prefix.clone().into();
    for (mode, name) in [(WriteMode::Merge, "to-from"), (WriteMode::Append, "to-log-from")] {
        if mode == WriteMode::Append {
            to["prefix"] = format!("{prefix}log-").into();
        }
        let sink = driver::start(PROGRAM, Role::Sink, &to, &[]).unwrap();
        let lanes = driver::Lanes::new();
        let load = elver_testkit::Load {
            source: &source,
            sink: &sink,
            streams: &[driver::stream("from")],
            run_id: "r",
            mode,
            resume: Some(None),
            partitions: 3,
            max_rejected: 0,
            lanes: lanes.path(),
        };
        load.run().unwrap();
        let got = topics.all(name, true).unwrap().unwrap();
        if mode == WriteMode::Append {
            assert_eq!(got.len(), 1010);
            let last: Value = serde_json::from_slice(got[1009].3.as_ref().unwrap()).unwrap();
            assert!(last["_elver_seq"].is_i64() && last["_elver_deleted"].is_boolean(), "{last}");
            continue;
        }
        let mut last = std::collections::HashMap::new();
        for (_, _, key, value) in got {
            last.insert(key.unwrap(), value);
        }
        assert_eq!(last.len(), 50);
        let deleted = last.values().filter(|v| v.is_none()).count();
        assert_eq!(deleted, 10);
        for value in last.values().flatten() {
            let value: Value = serde_json::from_slice(value).unwrap();
            assert_eq!(value["v"], 19);
            assert_eq!(value.as_object().unwrap().len(), 2);
        }
    }
}

/// Another pipeline that hangs does not make this one read half of the receipts.
#[test]
fn open_transactions_of_others_are_waited_for() {
    let Some(topics) = topics() else { return };
    let config = topics.config();
    load(&config, "a", WriteMode::Append, &pairs(), &[row(1, 1)]).unwrap();
    let other = topics.transactional("other");
    other.begin_transaction().unwrap();
    let beside = format!("_elver_{}", topics.full("t"));
    let record = rdkafka::producer::BaseRecord::to(&beside)
        .key("other")
        .payload("{\"receipts\": [], \"schema\": null, \"topic_id\": null}");
    other.send(record).map_err(|e| e.0).unwrap();
    other.flush(PATIENCE).unwrap();
    let e: Error = lock(&config, "b").err().unwrap();
    assert_eq!(e.class, ErrorClass::Transient);
    assert!(e.message.contains("does not end"), "{e}");
    other.commit_transaction(PATIENCE).unwrap();
    assert_eq!(lock(&config, "c").unwrap().1.last_commit.unwrap().run_id, "a");

    let record = rdkafka::producer::BaseRecord::<[u8], [u8]>::to(&beside).key(b"k").payload(b"x");
    let producer = topics.producer();
    producer.send(record).map_err(|e| e.0).unwrap();
    producer.flush(PATIENCE).unwrap();
    let e = lock(&config, "d").err().unwrap();
    assert!(e.message.contains("Elver did not write"), "{e}");
}

/// A program that is killed leaves its transaction open, which the server ends.
#[test]
fn a_transaction_that_takes_too_long_fails() {
    let Some(topics) = topics() else { return };
    let config = topics.with(json!({"transaction_timeout": 10}));
    let (loader, status) = lock(&config, "slow").unwrap();
    loader.prepare(&pairs(), WriteMode::Append, &status).unwrap();
    loader.write(&pairs(), 0, &[row(1, 1)]).unwrap();
    std::thread::sleep(std::time::Duration::from_secs(22));
    let e = loader.commit(0, true, 1).unwrap_err();
    println!("{e:?}");
    drop(loader);
    load(&config, "next", WriteMode::Append, &pairs(), &[row(2, 2)]).unwrap();
    assert_eq!(there(&topics, &pairs()), [row(2, 2)]);
    let long = topics.with(json!({"transaction_timeout": 86_400}));
    let e = lock(&long, "long").err().unwrap();
    assert!(e.message.contains("transaction_timeout"), "{e}");
}

#[test]
fn servers_can_be_checked() {
    let Some(topics) = topics() else { return };
    let sink = driver::start(PROGRAM, Role::Sink, &topics.config(), &[]).unwrap();
    sink.call(Request::Check).unwrap();
}

#[test]
fn saved_rows_are_found_again() {
    let Some(topics) = topics() else { return };
    let config = topics.with(json!({"partitions": 2}));
    let schema = errors_schema();
    // What looks like a number or a date is still text, and a column may be empty in every row.
    let bad = |n: i64| -> Row {
        let cell = |f: &Field| match (&*f.name, &f.ty) {
            ("raw", _) => Cell::Text(format!("2026-01-0{n}")),
            ("header" | "column_name", _) => Cell::Null,
            (_, ColumnType::Text) => Cell::Text(n.to_string()),
            _ => Cell::Int(n),
        };
        schema.fields.iter().map(cell).collect()
    };
    let columns: Vec<_> = schema.fields.iter().map(|f| (&*f.name, f.ty.clone())).collect();
    let errors = TableDef::new("t_errors", &columns, &[]);
    let sink = driver::start(PROGRAM, Role::Errors, &config, &[]).unwrap();
    driver::load(sink, "a", WriteMode::Append, &errors, &[bad(1), bad(2)]).unwrap();
    load(&topics.config(), "a", WriteMode::Append, &pairs(), &[row(1, 1)]).unwrap();
    let only = [("t_errors", Value::Null)];
    let saved = driver::start(PROGRAM, Role::Saved, &config, &only).unwrap();
    let found = driver::discover(&saved).unwrap();
    assert_eq!(found.iter().map(|f| &*f.id.name).collect::<Vec<_>>(), ["t_errors"]);
    let texts = |s: &Schema| {
        let mut all: Vec<_> = s.fields.iter().filter(|f| f.ty == ColumnType::Text).collect();
        all.sort_by(|a, b| a.name.cmp(&b.name));
        all.iter().map(|f| f.name.clone()).collect::<Vec<_>>()
    };
    assert_eq!(texts(&found[0].schema), texts(&schema));
    assert_eq!(found[0].schema.fields.len(), schema.fields.len());
}
