//! A named pipe at `path`, spoken to directly: real fifos, real peers in
//! threads, and no descriptor passed, as the runner does when `path` is set.

use elver_sdk::protocol::{client::Client, *};
use elver_testkit::driver::{configure, stream};
use serde_json::{json, Value};
use std::io::{Read as _, Write as _};
use std::os::unix::fs::FileTypeExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

fn start(role: Role, config: Value, mode: &str) -> Result<Client> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_elver-connector-stdio"));
    command.env("ELVER_STDIO_MODE", mode);
    command.env_remove("ELVER_STDIN_FD");
    command.env_remove("ELVER_STDOUT_FD");
    let client = Client::spawn(command, Duration::from_secs(20)).unwrap();
    configure(|r| client.call(r), role, config, vec![])?;
    Ok(client)
}

fn pipe(dir: &Path) -> PathBuf {
    dir.join("orders.pipe")
}

/// A writer peer: opens (waiting for the connector's reader), writes, closes.
fn wait_for(path: &Path) {
    // The connector creates the pipe when it first uses it; a peer that starts
    // first must not create a regular file by opening the path early.
    for _ in 0..500 {
        if path.exists() {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("{} was never created", path.display());
}

fn writer(path: PathBuf, bytes: &'static [u8]) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        wait_for(&path);
        let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all(bytes).unwrap();
    })
}

/// A reader peer: opens (waiting for the connector's writer), reads to close.
fn reader(path: PathBuf) -> std::thread::JoinHandle<Vec<u8>> {
    std::thread::spawn(move || {
        wait_for(&path);
        let mut file = std::fs::File::open(&path).unwrap();
        let mut bytes = vec![];
        file.read_to_end(&mut bytes).unwrap();
        bytes
    })
}

fn load(mode: WriteMode) -> StreamLoad {
    StreamLoad {
        schema: Schema {
            fields: vec![
                Field::new("id", ColumnType::Int64, false),
                Field::new("name", ColumnType::Text, true),
            ],
        },
        mode,
        key: vec!["id".into()],
        changes: false,
        alter: vec![],
        dedup_cursor: None,
        errors: false,
        chunks: false,
    }
}

fn lock(sink: &Client) -> Result<Vec<TargetStatus>> {
    match sink.call(Request::LockTarget {
        pipeline: "test".into(),
        streams: vec![stream("orders")],
        run_id: "run-1".into(),
    })? {
        Response::Locked { streams } => Ok(streams),
        other => panic!("{other:?}"),
    }
}

#[test]
fn source_reads_one_writer_session() {
    let dir = tempfile::tempdir().unwrap();
    let path = pipe(dir.path());
    // The pipe does not exist yet: the connector creates it, and leaves it.
    let source = start(Role::Source, json!({"path": path, "stream": "orders"}), "data").unwrap();
    let writing = writer(path.clone(), b"id,name\n1,apple\n2,pear\n");
    source.call(Request::Check).unwrap();
    let Response::Streams { streams } = source.call(Request::Discover).unwrap() else {
        panic!("not discovered");
    };
    writing.join().unwrap();
    assert_eq!(streams[0].id.name, "orders");
    assert_eq!(streams[0].est_rows, Some(2));
    assert!(std::fs::metadata(&path).unwrap().file_type().is_fifo());
}

#[test]
fn source_reads_json_from_a_pipe() {
    let dir = tempfile::tempdir().unwrap();
    let path = pipe(dir.path());
    let source =
        start(Role::Source, json!({"path": path, "stream": "orders", "format": "json"}), "data")
            .unwrap();
    let writing = writer(path, b"{\"id\": 1}\n{\"id\": 2}\n");
    let Response::Streams { streams } = source.call(Request::Discover).unwrap() else {
        panic!("not discovered");
    };
    writing.join().unwrap();
    assert_eq!(streams[0].est_rows, Some(2));
}

#[test]
fn check_never_opens_or_creates_the_pipe() {
    let dir = tempfile::tempdir().unwrap();
    let path = pipe(dir.path());
    // No writer, no reader, no pipe: check returns at once and creates nothing.
    let source = start(Role::Source, json!({"path": path, "stream": "orders"}), "check").unwrap();
    source.call(Request::Check).unwrap();
    assert!(!path.exists());
    let refused = source.call(Request::Discover).expect_err("discover in check mode");
    assert!(refused.message.contains("only being checked"), "{}", refused.message);

    let sink = start(Role::Sink, json!({"path": path}), "check").unwrap();
    sink.call(Request::Check).unwrap();
    assert!(!path.exists());
    let refused = lock(&sink).expect_err("lock in check mode");
    assert!(refused.message.contains("only being checked"), "{}", refused.message);
}

#[test]
fn a_regular_file_at_the_path_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = pipe(dir.path());
    std::fs::write(&path, b"id,name\n").unwrap();
    for (role, config) in [
        (Role::Source, json!({"path": path, "stream": "orders"})),
        (Role::Sink, json!({"path": path})),
    ] {
        let client = start(role, config, "check").unwrap();
        let refused = client.call(Request::Check).expect_err("regular file");
        assert_eq!(refused.class, ErrorClass::Config);
        assert!(refused.message.contains("not a named pipe"), "{}", refused.message);
    }
}

#[test]
fn waiting_for_a_writer_can_be_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let path = pipe(dir.path());
    let source = start(Role::Source, json!({"path": path, "stream": "orders"}), "data").unwrap();
    let waiting = source.send(Request::Discover).unwrap();
    std::thread::sleep(Duration::from_millis(200));
    source.call(Request::Cancel).unwrap();
    let refused = waiting.wait().expect_err("cancelled while waiting");
    assert_eq!(refused.class, ErrorClass::Cancelled);
}

#[test]
fn waiting_for_a_reader_can_be_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let path = pipe(dir.path());
    let sink = start(Role::Sink, json!({"path": path}), "data").unwrap();
    let waiting = sink
        .send(Request::LockTarget {
            pipeline: "test".into(),
            streams: vec![stream("orders")],
            run_id: "run-1".into(),
        })
        .unwrap();
    std::thread::sleep(Duration::from_millis(200));
    sink.call(Request::Cancel).unwrap();
    let refused = waiting.wait().expect_err("cancelled while waiting");
    assert_eq!(refused.class, ErrorClass::Cancelled);
}

#[test]
fn sink_writes_the_document_and_closes() {
    let dir = tempfile::tempdir().unwrap();
    let path = pipe(dir.path());
    let sink = start(Role::Sink, json!({"path": path}), "data").unwrap();
    let reading = reader(path.clone());
    lock(&sink).unwrap();
    sink.call(Request::Prepare { streams: vec![load(WriteMode::Replace)] }).unwrap();
    let spec = CommitSpec {
        chunk: 0,
        last: true,
        streams: vec![StreamCommit { staged_rows: 0, state: json!(null) }],
    };
    sink.call(Request::Commit(spec)).unwrap();
    // The reader ends because the commit closed the pipe, not because the
    // connector process went away: it is still here to answer.
    assert_eq!(reading.join().unwrap(), b"id,name\n");
    let Response::Lookup { receipts } =
        sink.call(Request::LookupCommit { run_id: "run-1".into(), chunk: 0 }).unwrap()
    else {
        panic!("not a lookup");
    };
    assert!(receipts.is_some());
    assert!(std::fs::metadata(&path).unwrap().file_type().is_fifo());
}

#[test]
fn a_reader_that_goes_away_is_commit_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let path = pipe(dir.path());
    let sink = start(Role::Sink, json!({"path": path}), "data").unwrap();
    // A reader that opens and immediately goes away.
    let gone = std::thread::spawn({
        let path = path.clone();
        move || {
            wait_for(&path);
            let _ = std::fs::File::open(&path).unwrap();
        }
    });
    lock(&sink).unwrap();
    gone.join().unwrap();
    std::thread::sleep(Duration::from_millis(100));
    sink.call(Request::Prepare { streams: vec![load(WriteMode::Append)] }).unwrap();
    let spec = CommitSpec {
        chunk: 0,
        last: true,
        streams: vec![StreamCommit { staged_rows: 0, state: json!(null) }],
    };
    let refused = sink.call(Request::Commit(spec)).expect_err("broken pipe");
    assert_eq!(refused.class, ErrorClass::CommitUnknown);
    assert!(refused.message.contains("failed part way"), "{}", refused.message);
}
