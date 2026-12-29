//! Every failure must end promptly, name its cause, and leave the target exactly as it was.

use elver_protocol::{client::Client, *};
use elver_testkit::{lock, lookup, Load};
use serde_json::{json, Value};
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

const ROWS: i64 = 100_000;
const LIMIT: Duration = Duration::from_secs(20);

fn stream() -> [StreamId; 1] {
    [StreamId { namespace: None, name: "numbers".into() }]
}

fn start(role: Role, config: Value) -> Client {
    let c = Client::spawn(Command::new(env!("CARGO_BIN_EXE_elver-connector-fake")), LIMIT).unwrap();
    c.call(Request::Configure { role, config, streams: vec![] }).unwrap();
    c
}
fn source(fault: Option<&str>) -> Client {
    start(Role::Source, json!({"rows": ROWS, "batch": 1000, "fault": fault}))
}
fn sink(dir: &Path, fault: Option<&str>) -> Client {
    start(Role::Sink, json!({"dir": dir, "fault": fault}))
}

fn load(
    dir: &Path,
    src: &Client,
    dst: &Client,
    run_id: &str,
    mode: WriteMode,
) -> Result<CommitReceipt> {
    let load = Load {
        source: src,
        sink: dst,
        streams: &stream(),
        run_id,
        mode,
        resume: None,
        partitions: 4,
        max_rejected: 0,
        lanes: dir,
    };
    load.run().map(|mut done| done.receipts.remove(0))
}

/// (rows, sum of ids), read straight from the file rather than through the connector.
fn contents(dir: &Path) -> (i64, i64) {
    let Ok(bytes) = std::fs::read(dir.join("numbers.json")) else { return (0, 0) };
    let v: Value = serde_json::from_slice(&bytes).unwrap();
    (v["rows"].as_i64().unwrap(), v["sum"].as_i64().unwrap())
}
const fn loads(n: i64) -> (i64, i64) {
    (n * ROWS, n * (ROWS * (ROWS - 1) / 2))
}

#[test]
fn append_adds_and_replace_replaces() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    for (run, mode, expected) in
        [("a", WriteMode::Append, 1), ("b", WriteMode::Append, 2), ("c", WriteMode::Replace, 1)]
    {
        let receipt = load(d, &source(None), &sink(d, None), run, mode).unwrap();
        assert_eq!((receipt.rows as i64, contents(d)), (ROWS, loads(expected)), "run {run}");
    }
    let last = lock(&sink(d, None), &stream(), "d").unwrap().remove(0).last_commit.unwrap();
    assert_eq!((last.run_id.as_str(), &last.state["by"]), ("c", &json!("c")));
}

/// Runs with `fault`, checks nothing changed, then checks a plain rerun succeeds.
fn fails_cleanly(on_source: bool, fault: &str, cause: &str) {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    load(d, &source(None), &sink(d, None), "seed", WriteMode::Append).unwrap();

    let began = Instant::now();
    let src = source(on_source.then_some(fault));
    let dst = sink(d, (!on_source).then_some(fault));
    let error = load(d, &src, &dst, "bad", WriteMode::Append).unwrap_err();
    assert!(began.elapsed() < LIMIT, "{fault} took {:?}", began.elapsed());
    assert!(error.message.contains(cause), "{fault}: {error}");
    assert_eq!(contents(d), loads(1), "{fault} changed the target");
    drop(dst);

    load(d, &source(None), &sink(d, None), "retry", WriteMode::Append).unwrap();
    assert_eq!(contents(d), loads(2), "rerun after {fault}");
}

// Either side may report first (the culprit, or its peer seeing a broken lane), so only faults with
// one possible reporter check the message.
#[test]
fn source_error() {
    fails_cleanly(true, "read_error", "");
}
#[test]
fn source_panic() {
    fails_cleanly(true, "read_panic", "");
}
#[test]
fn source_killed() {
    fails_cleanly(true, "read_exit", "");
}
#[test]
fn sink_error() {
    fails_cleanly(false, "write_error", "");
}
#[test]
fn sink_panic() {
    fails_cleanly(false, "write_panic", "");
}
#[test]
fn sink_killed() {
    fails_cleanly(false, "write_exit", "");
}
#[test]
fn sink_losing_a_row_is_caught() {
    fails_cleanly(false, "write_lose_row", "staged");
}

#[test]
fn lost_commit_is_resolved_by_its_receipt() {
    for (fault, landed) in [
        ("exit_before_commit", false),
        ("exit_after_commit", true),
        ("panic_after_commit", true),
        ("wrong_receipt", true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        let dst = sink(d, Some(fault));
        let error = load(d, &source(None), &dst, "r1", WriteMode::Append).unwrap_err();
        assert_eq!(error.class, ErrorClass::CommitUnknown, "{fault}: {error}");
        drop(dst);

        let recovery = sink(d, None);
        lock(&recovery, &stream(), "r2").unwrap();
        let receipt = lookup(&recovery, "r1", 0).unwrap();
        assert_eq!(receipt.is_some(), landed, "{fault}");
        assert_eq!(contents(d), loads(i64::from(landed)), "{fault}");
    }
}

#[test]
fn second_run_cannot_take_a_locked_target() {
    let dir = tempfile::tempdir().unwrap();
    let (one, two) = (sink(dir.path(), None), sink(dir.path(), None));
    lock(&one, &stream(), "1").unwrap();
    assert_eq!(lock(&two, &stream(), "2").unwrap_err().class, ErrorClass::Transient);
    one.kill();
    let deadline = Instant::now() + LIMIT;
    while lock(&two, &stream(), "2").is_err() {
        assert!(Instant::now() < deadline, "lock outlived its process");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn cancel_frees_a_hung_source_and_its_waiting_sink() {
    let dir = tempfile::tempdir().unwrap();
    let (src, dst) = (source(Some("read_hang")), sink(dir.path(), None));
    std::thread::scope(|s| {
        let running = s.spawn(|| load(dir.path(), &src, &dst, "r", WriteMode::Append));
        std::thread::sleep(Duration::from_millis(300));
        assert!(!running.is_finished(), "should be hanging");
        src.call(Request::Cancel).unwrap();
        dst.call(Request::Cancel).unwrap();
        assert!(running.join().unwrap().is_err());
    });
    assert_eq!(contents(dir.path()), (0, 0));
}

/// A program that answers its first request with this line, whatever it was.
fn program(answer: &str) -> Command {
    let mut command = Command::new("sh");
    command.args(["-c", "read request; echo \"$0\"; read more", answer]);
    command
}

/// Not everything that can be started is a connector.
#[test]
fn programs_that_are_no_connectors_are_refused_at_once() {
    let hello = |major: u32| {
        let version = Version { major, minor: 0 };
        let info = json!({
            "name": "x", "version": "1", "protocol": version, "capabilities": Capabilities::default(),
        });
        let mut info: ConnectorInfo = serde_json::from_value(info).unwrap();
        info.protocol = version;
        let result = Ok(Response::Hello(info));
        serde_json::to_string(&ResponseEnvelope { id: 1, result }).unwrap()
    };
    let other = serde_json::to_string(&ResponseEnvelope { id: 1, result: Ok(Response::Ok) });
    for (command, class, words) in [
        (Command::new("/nowhere/elver-connector-x"), ErrorClass::Config, "cannot start /nowhere"),
        (Command::new("true"), ErrorClass::Disconnected, "exited"),
        (
            program("Usage: sh [-c]"),
            ErrorClass::Disconnected,
            "non-protocol output to stdout: Usage",
        ),
        (program(&hello(999)), ErrorClass::Config, "speaks an incompatible protocol"),
        (program(&other.unwrap()), ErrorClass::Fatal, "unexpected hello reply"),
    ] {
        let Err(e) = Client::spawn(command, LIMIT) else { panic!("{words}: accepted") };
        assert_eq!(e.class, class, "{e}");
        assert!(e.message.contains(words), "{e}");
    }
}

#[test]
fn a_connector_that_is_asked_to_exit_does() {
    let client = source(None);
    let process = client.process();
    client.shutdown(LIMIT);
    assert_eq!(process.lock().unwrap().try_wait().unwrap().unwrap().code(), Some(0));
}

/// Elver 0.1.0 does not know targets without receipts, and would commit to one again and again.
#[test]
fn an_older_runner_gets_no_target_without_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let sink = start(Role::Sink, json!({"dir": dir.path(), "forgets": true}));
    // Word for word what it sends.
    let request = json!({
        "op": "lock_target", "pipeline": "p", "run_id": "r",
        "streams": [{"namespace": null, "name": "numbers"}],
    });
    let e = sink.call(serde_json::from_value(request).unwrap()).unwrap_err();
    assert_eq!(e.class, ErrorClass::Config);
    assert!(e.message.contains("needs a newer elver"), "{e}");
    assert!(lock(&sink, &stream(), "r").unwrap()[0].at_most_once);
}
