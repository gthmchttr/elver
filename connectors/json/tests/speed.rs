//! Reads one file to lanes nobody looks at, and prints time, CPU and peak memory. Linux only.
//!
//! ELVER_JSON_FILE=lineitem.ndjson ELVER_JSON_LANES=4 \
//!     cargo test --release --test speed read -- --ignored --nocapture
//!
//! `copy` instead of `read` writes what it reads to ELVER_JSON_OUT, to compare the two.

use elver_sdk::protocol::{client::Client, *};
use elver_testkit::{driver, Load};
use serde_json::{json, Value};
use std::time::Instant;

fn start(role: Role, config: Value) -> Client {
    driver::start(env!("CARGO_BIN_EXE_elver-connector-json"), role, &config, &[]).unwrap()
}

#[test]
#[ignore = "needs a large file"]
fn copy() {
    let set = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("set {name}"));
    let source = start(Role::Source, json!({"path": set("ELVER_JSON_FILE")}));
    let sink = start(Role::Sink, json!({"path": set("ELVER_JSON_OUT")}));
    let Ok(Response::Streams { streams }) = source.call(Request::Discover) else { panic!() };
    let lanes = tempfile::tempdir().unwrap();
    let began = Instant::now();
    let load = Load {
        source: &source,
        sink: &sink,
        streams: &[streams[0].id.clone()],
        run_id: "copy",
        mode: WriteMode::Replace,
        resume: None,
        partitions: set("ELVER_JSON_LANES").parse().unwrap(),
        max_rejected: 0,
        lanes: lanes.path(),
    };
    println!("{} rows copied in {:.2?}", load.run().unwrap().receipts[0].rows, began.elapsed());
}

#[test]
#[ignore = "needs a large file and a quiet machine"]
fn read() {
    let file = std::env::var("ELVER_JSON_FILE").expect("set ELVER_JSON_FILE");
    let lanes = std::env::var("ELVER_JSON_LANES").map_or(1, |n| n.parse().unwrap());
    let program = env!("CARGO_BIN_EXE_elver-connector-json");
    elver_testkit::files::print_read_speed(program, &file, lanes);
}
