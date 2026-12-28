//! The refusals and edges the conformance suite does not ask about, spoken to the
//! connector directly with files standing in for stdin and stdout.

use elver_sdk::protocol::{client::Client, *};
use elver_testkit::driver::{configure, stream};
use serde_json::{json, Value};
use std::fs::{File, OpenOptions};
use std::os::unix::io::AsRawFd;
use std::process::Command;
use std::time::Duration;

struct Streams {
    _dir: tempfile::TempDir,
    input: std::path::PathBuf,
    output: std::path::PathBuf,
    guards: Vec<File>,
}

impl Streams {
    fn new(stdin: &[u8]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("stdin");
        let output = dir.path().join("stdout");
        std::fs::write(&input, stdin).unwrap();
        std::fs::write(&output, b"").unwrap();
        Self { _dir: dir, input, output, guards: vec![] }
    }
    fn start(&mut self, role: Role, config: Value, mode: &str) -> Client {
        self.try_start(role, config, mode).expect("configure")
    }
    fn try_start(&mut self, role: Role, config: Value, mode: &str) -> Result<Client> {
        let input = File::open(&self.input).unwrap();
        let output = OpenOptions::new().append(true).open(&self.output).unwrap();
        for file in [&input, &output] {
            let flags = rustix::io::fcntl_getfd(file).unwrap();
            rustix::io::fcntl_setfd(file, flags - rustix::io::FdFlags::CLOEXEC).unwrap();
        }
        let mut command = Command::new(env!("CARGO_BIN_EXE_elver-connector-stdio"));
        command
            .env("ELVER_STDIN_FD", input.as_raw_fd().to_string())
            .env("ELVER_STDOUT_FD", output.as_raw_fd().to_string())
            .env("ELVER_STDIO_MODE", mode)
            .env("ELVER_STDIN_OFFSET", "0")
            .env("ELVER_STDOUT_OFFSET", "0")
            .env("ELVER_STDOUT_APPEND", "1");
        self.guards.extend([input, output]);
        let client = Client::spawn(command, Duration::from_secs(20)).unwrap();
        configure(|r| client.call(r), role, config, vec![])?;
        Ok(client)
    }
    fn written(&self) -> String {
        std::fs::read_to_string(&self.output).unwrap()
    }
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

fn lock(sink: &Client, names: &[&str]) -> Result<Vec<TargetStatus>> {
    let streams = names.iter().map(|n| stream(n)).collect();
    match sink.call(Request::LockTarget {
        pipeline: "test".into(),
        streams,
        run_id: "run-1".into(),
    })? {
        Response::Locked { streams } => Ok(streams),
        other => panic!("{other:?}"),
    }
}

#[test]
fn without_a_descriptor_it_refuses() {
    // An older runner passes nothing: a clear config error, not a hang or a guess.
    let client = Client::spawn(
        Command::new(env!("CARGO_BIN_EXE_elver-connector-stdio")),
        Duration::from_secs(20),
    )
    .unwrap();
    let refused = configure(|r| client.call(r), Role::Source, json!({}), vec![]);
    let error = refused.expect_err("no descriptor must refuse");
    assert_eq!(error.class, ErrorClass::Config);
    assert!(error.message.contains("no stdin was passed"), "{}", error.message);
}

#[test]
fn check_mode_never_reads_or_writes() {
    let mut streams = Streams::new(b"id,name\n1,apple\n");
    let source = streams.start(Role::Source, json!({"stream": "orders"}), "check");
    source.call(Request::Check).unwrap();
    let refused = source.call(Request::Discover).expect_err("discover in check mode");
    assert!(refused.message.contains("only being checked"), "{}", refused.message);

    let sink = streams.start(Role::Sink, json!({}), "check");
    sink.call(Request::Check).unwrap();
    let refused = lock(&sink, &["orders"]).expect_err("lock in check mode");
    assert!(refused.message.contains("only being checked"), "{}", refused.message);
    assert_eq!(streams.written(), "");
}

#[test]
fn errors_and_saved_are_refused() {
    let mut streams = Streams::new(b"");
    for role in [Role::Errors, Role::Saved] {
        let refused = match streams.try_start(role, json!({}), "data") {
            Ok(_) => panic!("errors/saved must refuse"),
            Err(e) => e,
        };
        assert_eq!(refused.class, ErrorClass::Config);
        assert!(refused.message.contains("stdout"), "{}", refused.message);
    }
}

#[test]
fn source_refusals() {
    let mut streams = Streams::new(b"id,name\n1,apple\n");
    let source = streams.start(Role::Source, json!({"stream": "orders"}), "data");
    let open = |streams: Vec<StreamId>, mode: ReadMode| {
        source.call(Request::OpenRead(OpenSpec {
            streams: streams
                .into_iter()
                .map(|stream| StreamOpen { stream, cursor: None })
                .collect(),
            mode,
        }))
    };
    let refused = open(vec![stream("orders")], ReadMode::Resume { position: None, max_rows: None })
        .expect_err("resume");
    assert!(
        refused.message.contains("no position") || refused.message.contains("saved position"),
        "{}",
        refused.message
    );
    let refused = open(vec![stream("other")], ReadMode::Table).expect_err("wrong stream");
    assert!(refused.message.contains("orders"), "{}", refused.message);
    let refused =
        open(vec![stream("orders"), stream("orders")], ReadMode::Table).expect_err("two streams");
    assert!(refused.message.contains("one stream"), "{}", refused.message);
}

#[test]
fn sink_refusals_and_abort() {
    let mut streams = Streams::new(b"");
    let sink = streams.start(Role::Sink, json!({}), "data");
    let refused = lock(&sink, &["a", "b"]).expect_err("two targets");
    assert!(refused.message.contains("one stream"), "{}", refused.message);

    let status = lock(&sink, &["orders"]).unwrap();
    assert!(status[0].schema.is_none() && status[0].last_commit.is_none());
    for (what, mut prepare) in [
        ("merge", load(WriteMode::Merge)),
        ("chunks", StreamLoad { chunks: true, ..load(WriteMode::Append) }),
        ("errors", StreamLoad { errors: true, ..load(WriteMode::Append) }),
    ] {
        let refused =
            sink.call(Request::Prepare { streams: vec![prepare.clone()] }).expect_err(what);
        assert_eq!(refused.class, ErrorClass::Config, "{what}: {}", refused.message);
        prepare.alter = vec![];
    }
    // Abort after preparing writes nothing.
    sink.call(Request::Prepare { streams: vec![load(WriteMode::Replace)] }).unwrap();
    sink.call(Request::Abort).unwrap();
    assert_eq!(streams.written(), "");

    // A wrong row count commits nothing. Abort ends that process's work, so a
    // fresh one locks again, as a retry would.
    drop(sink);
    let sink = streams.start(Role::Sink, json!({}), "data");
    lock(&sink, &["orders"]).unwrap();
    sink.call(Request::Prepare { streams: vec![load(WriteMode::Replace)] }).unwrap();
    let spec = CommitSpec {
        chunk: 0,
        last: true,
        streams: vec![StreamCommit { staged_rows: 3, state: json!(null) }],
    };
    assert!(sink.call(Request::Commit(spec)).is_err());
    assert_eq!(streams.written(), "");

    // Zero rows still write the header, and this process remembers the receipt.
    drop(sink);
    let sink = streams.start(Role::Sink, json!({}), "data");
    lock(&sink, &["orders"]).unwrap();
    sink.call(Request::Prepare { streams: vec![load(WriteMode::Replace)] }).unwrap();
    let spec = CommitSpec {
        chunk: 0,
        last: true,
        streams: vec![StreamCommit { staged_rows: 0, state: json!({"at": 1}) }],
    };
    let Response::Committed { receipts } = sink.call(Request::Commit(spec)).unwrap() else {
        panic!("not committed");
    };
    assert_eq!(streams.written(), "id,name\n");
    let Response::Lookup { receipts: found } =
        sink.call(Request::LookupCommit { run_id: "run-1".into(), chunk: 0 }).unwrap()
    else {
        panic!("not a lookup");
    };
    assert_eq!(found.as_deref(), Some(receipts.as_slice()));
    // A fresh process remembers nothing: stdout kept no receipt.
    drop(sink);
    let sink = streams.start(Role::Sink, json!({}), "data");
    let status = lock(&sink, &["orders"]).unwrap();
    assert!(status[0].schema.is_none() && status[0].last_commit.is_none());
}
