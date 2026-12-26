//! Reads one file to lanes nobody looks at, and prints time, CPU and peak memory. Linux only.
//!
//! ELVER_CSV_FILE=lineitem.csv ELVER_CSV_LANES=4 \
//!     cargo test --release --test speed -- --ignored --nocapture

use elver_sdk::protocol::{client::Client, *};
use serde_json::json;
use std::io::Read;
use std::os::unix::net::UnixListener;
use std::process::Command;
use std::time::{Duration, Instant};

#[test]
#[ignore = "needs a large file and a quiet machine"]
fn speed() {
    let file = std::env::var("ELVER_CSV_FILE").expect("set ELVER_CSV_FILE");
    let lanes = std::env::var("ELVER_CSV_LANES").map_or(1, |n| n.parse().unwrap());
    let command = Command::new(env!("CARGO_BIN_EXE_elver-connector-csv"));
    let source = Client::spawn(command, Duration::from_secs(10)).unwrap();
    let config = json!({"path": file});
    source.call(Request::Configure { role: Role::Source, config, streams: vec![] }).unwrap();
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
