//! Tables in object stores. The stores are servers on this machine that `ELVER_TEST_CLOUD`
//! describes, see `tools/cloud_service.py`; without it these tests do nothing.

mod common;

use common::Delta;
use elver_sdk::protocol::{ColumnType, Role, WriteMode};
use elver_testkit::conformance::{self, Options};
use elver_testkit::data::{Cell, TableDef};
use elver_testkit::driver;
use elver_testkit_cloud::buckets;
use serde_json::json;
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-delta");

#[test]
fn object_stores_conform() {
    for bucket in buckets() {
        let harness = Delta { feed: true, bucket: Some(bucket) };
        conformance::run(&harness, &Options::default()).assert();
    }
}

/// Hands everything on to `server`, but the first answers to new versions of a log are lost.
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
                let mut bytes = vec![0; 1 << 16];
                while let Ok(n @ 1..) = from.read(&mut bytes) {
                    let text = String::from_utf8_lossy(&bytes[..n]);
                    let commit = text.starts_with("PUT ") && text.contains(".json");
                    if commit && text.contains("/_delta_log/") && lost.fetch_add(1, SeqCst) < lose {
                        hears.store(true, SeqCst);
                    }
                    if to.write_all(&bytes[..n]).is_err() {
                        break;
                    }
                }
                let _ = to.shutdown(Shutdown::Write);
            });
            std::thread::spawn(move || {
                let mut bytes = vec![0; 1 << 16];
                while let Ok(n @ 1..) = server.read(&mut bytes) {
                    if forget.load(SeqCst) || client.write_all(&bytes[..n]).is_err() {
                        break;
                    }
                }
                let _ = client.shutdown(Shutdown::Both);
            });
        }
    });
    at
}

#[test]
fn a_commit_whose_answer_is_lost_happens_once() {
    for bucket in buckets() {
        let key = |id: i64, run: i64| vec![Cell::Int(id), Cell::Int(run)];
        // The client asks again by itself, and then the connector reads the log.
        for lose in [1, 4] {
            for mode in [WriteMode::Append, WriteMode::Merge] {
                let folder = format!("lost-{lose}-{mode:?}-{}", std::process::id());
                let config = |lose| {
                    let mut storage = bucket.storage();
                    let own = storage.as_object_mut().unwrap().values_mut().next().unwrap();
                    let own = if own.is_object() { own } else { &mut storage };
                    let server = own["endpoint"].as_str()?.trim_start_matches("http://");
                    // Azurite has the name of the account in the path.
                    let (server, path) = server.split_once('/').unwrap_or((server, ""));
                    let near = forgetful(server.into(), lose);
                    own["endpoint"] = format!("http://{near}/{path}").trim_end_matches('/').into();
                    Some(json!({"path": format!("{}/{folder}", bucket.url()), "storage": storage}))
                };
                let columns = [("id", ColumnType::Int64), ("run", ColumnType::Int64)];
                let table = TableDef::new("t", &columns, &["id"]);
                // A merge marks rows of the first load as deleted, in a file of its own.
                for run in 0..3 {
                    let Some(config) = config(lose) else { return };
                    let first = if mode == WriteMode::Merge { run * 5 } else { run * 10 };
                    let rows: Vec<_> = (first..first + 10).map(|id| key(id, run)).collect();
                    let sink = driver::start(PROGRAM, Role::Sink, &config, &[]).unwrap();
                    driver::load(sink, &run.to_string(), mode, &table, &rows).unwrap();
                }
                let source = driver::start(PROGRAM, Role::Source, &config(0).unwrap(), &[]);
                let mut got = driver::read_table(&source.unwrap(), "t", 1, 0).unwrap().rows;
                got.sort();
                let run =
                    |id: i64| if mode == WriteMode::Merge { (id / 5).min(2) } else { id / 10 };
                let all = if mode == WriteMode::Merge { 0..20 } else { 0..30 };
                assert_eq!(got, all.map(|id| key(id, run(id))).collect::<Vec<_>>(), "{lose}");
            }
        }
    }
}
