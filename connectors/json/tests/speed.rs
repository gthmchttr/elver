//! Reads one file to lanes nobody looks at, and prints time, CPU and peak memory. Linux only.
//!
//! ELVER_JSON_FILE=lineitem.ndjson ELVER_JSON_LANES=4 \
//!     cargo test --release --test speed read -- --ignored --nocapture
//!
//! `copy` instead of `read` writes what it reads to ELVER_JSON_OUT, to compare the two.

use elver_sdk::protocol::{client::Client, *};
use elver_testkit::Load;
use serde_json::{json, Value};
use std::io::Read;
use std::os::unix::net::UnixListener;
use std::process::Command;
use std::time::{Duration, Instant};

fn start(role: Role, config: Value) -> Client {
    let command = Command::new(env!("CARGO_BIN_EXE_elver-connector-json"));
    let client = Client::spawn(command, Duration::from_secs(10)).unwrap();
    client.call(Request::Configure { role, config, streams: vec![] }).unwrap();
    client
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
    let source = start(Role::Source, json!({"path": file}));
    let Ok(Response::Streams { mut streams }) = source.call(Request::Discover) else { panic!() };
    println!("{:?}", streams[0]);

    let began = Instant::now();
    let streams = vec![StreamOpen { stream: streams.remove(0).id, cursor: None }];
    source.call(Request::OpenRead(OpenSpec { streams, mode: ReadMode::Table })).unwrap();
    let spec = ReadSpec {
        columns: None,
        window: None,
        target_partitions: lanes,
        max_rejected: 0,
        required: vec![],
        keep_rejected: false,
    };
    let Ok(Response::ReadPlan(plan)) = source.call(Request::PlanRead { stream: 0, spec }) else {
        panic!()
    };
    let planned = began.elapsed();
    let dir = tempfile::tempdir().unwrap();
    let mut waiting = vec![];
    for partition in plan.partitions {
        let lane = LaneSpec::new(dir.path(), &partition.index.to_string()).unwrap();
        let listener = UnixListener::bind(&lane.path).unwrap();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = vec![0; 1 << 20];
            while stream.read(&mut buf).unwrap() > 0 {}
        });
        waiting.push(source.send(Request::ReadPartition { stream: 0, partition, lane }).unwrap());
    }
    let mut parts = vec![];
    for reply in waiting {
        let Response::Read { rows, .. } = reply.wait().unwrap() else { panic!() };
        parts.push(rows);
    }
    let took = began.elapsed();
    let stat = std::fs::read_to_string(format!("/proc/{}/stat", source.pid())).unwrap();
    let ticks: Vec<u64> =
        stat.rsplit(' ').rev().skip(13).take(2).map(|v| v.parse().unwrap()).collect();
    let status = std::fs::read_to_string(format!("/proc/{}/status", source.pid())).unwrap();
    let peak = status.lines().find(|l| l.starts_with("VmHWM")).unwrap();
    println!(
        "{} rows in {took:.2?} ({planned:.2?} to open and plan), CPU {}0 ms user, {}0 ms system, \
         {peak}; rows by lane: {parts:?}",
        parts.iter().sum::<u64>(),
        ticks[0],
        ticks[1],
    );
}
