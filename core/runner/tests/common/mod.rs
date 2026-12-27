//! What all tests share.
#![allow(dead_code, unused_imports)]

pub use elver_config::{Endpoint, Limit, Names, Options, Own, Pipeline, Profile, Read, Stream};
pub use elver_protocol::*;
pub use elver_runner::{Cancel, Changed, Event, Failure, Report, Runner, Store, Tuning};
pub use serde_json::{json, Value};
pub use std::path::{Path, PathBuf};
pub use std::process::Command;
pub use std::time::{Duration, Instant};

/// Where cargo puts this build's programs, building those of other packages if need be.
pub fn programs() -> &'static Path {
    static DIR: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    DIR.get_or_init(|| {
        let exe = std::env::current_exe().unwrap();
        // Somewhere below target/<profile>/, depending on cargo's version.
        let profile = |d: &&Path| d.ends_with("debug") || d.ends_with("release");
        let dir = exe.ancestors().find(profile).expect("run by cargo").to_path_buf();
        if let Some(cargo) = std::env::var_os("CARGO") {
            let mut build = Command::new(cargo);
            build.args(["build", "--locked", "--quiet", "-p", "elver-runner", "-p"]);
            build.args(["elver-testkit", "--bins", "--examples"]);
            build.arg("--target-dir").arg(dir.parent().unwrap());
            if dir.ends_with("release") {
                build.arg("--release");
            }
            build.current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap());
            assert!(build.status().unwrap().success(), "building the test connectors");
        }
        dir
    })
}

pub fn runner(dir: &Path) -> Runner {
    let mut runner = Runner::new(dir.join("state.db"));
    let programs = programs();
    runner.find = Box::new(move |name| {
        // The table connector, but without the ability to commit several targets together.
        let (name, apart) = if name == "apart" { ("table", true) } else { (name, false) };
        let dir = if name == "table" { programs.join("examples") } else { programs.into() };
        let mut command = Command::new(dir.join(format!("elver-connector-{name}")));
        if apart {
            command.env("TABLE_APART", "1");
        }
        command.stderr(std::process::Stdio::null());
        Ok(command)
    });
    runner.tuning = Tuning {
        retries: 3,
        backoff: Duration::from_millis(10),
        chunk_rows: 10,
        lookback: Duration::from_micros(50),
        ..Tuning::default()
    };
    runner
}

pub fn id(name: &str) -> StreamId {
    StreamId { namespace: None, name: name.into() }
}
pub fn cursor(column: &str) -> Read {
    Read::Cursor { column: column.into() }
}
pub fn stream(name: &str) -> Stream {
    Stream {
        source: id(name),
        target: id(name),
        renamed: false,
        read: None,
        write: None,
        key: None,
        columns: None,
        max_rejected: Limit::NONE,
        errors: None,
        own: Own::default(),
    }
}
pub fn pipeline(from: &str, a: &Path, to: &str, b: &Path, streams: &[&str]) -> Pipeline {
    let end = |connector: &str, dir| Endpoint {
        connector: connector.into(),
        settings: json!({ "dir": dir }),
    };
    Pipeline {
        name: "test".into(),
        source: end(from, a),
        sink: end(to, b),
        storage: Storage::default(),
        streams: streams.iter().map(|s| stream(s)).collect(),
        options: Options { parallelism: Some(4), ..Options::default() },
    }
}
/// One table of the table connector.
pub fn table(dir: &Path, read: Option<Read>, write: Option<WriteMode>) -> Pipeline {
    let mut p = pipeline("table", dir, "table", dir, &["t"]);
    (p.streams[0].read, p.streams[0].write) = (read, write);
    p
}

pub fn read(dir: &Path, file: &str) -> Value {
    serde_json::from_slice(&std::fs::read(dir.join(file)).unwrap()).unwrap()
}
pub fn write(dir: &Path, file: &str, v: &Value) {
    let tmp = dir.join(format!("{file}.new"));
    std::fs::write(&tmp, v.to_string()).unwrap();
    std::fs::rename(tmp, dir.join(file)).unwrap();
}
pub fn fault(dir: &Path, name: &str, times: u32) {
    std::fs::write(dir.join(format!("fault-{name}")), times.to_string()).unwrap();
}

/// (id, cursor, value)
pub type Row = (i64, Option<i64>, String);

/// `n` rows whose cursor equals their id.
pub fn rows(ids: std::ops::Range<i64>) -> Vec<Row> {
    ids.map(|i| (i, Some(i), format!("v{i}"))).collect()
}
pub fn set_source(dir: &Path, rows: &[Row]) {
    write(dir, "source.json", &json!({"t": {"rows": rows, "unique": true}}));
}
/// Sorted.
pub fn target(dir: &Path) -> Vec<Row> {
    let Ok(bytes) = std::fs::read(dir.join("target.json")) else { return vec![] };
    let all: Value = serde_json::from_slice(&bytes).unwrap();
    let mut rows: Vec<Row> = serde_json::from_value(all["t"]["rows"].clone()).unwrap_or_default();
    rows.sort();
    rows
}
/// Fails instead of hanging the tests.
pub fn wait_for(what: impl Fn() -> bool) {
    let until = Instant::now() + Duration::from_secs(20);
    while !what() {
        assert!(Instant::now() < until, "waited too long");
        std::thread::sleep(Duration::from_millis(5));
    }
}
pub fn forget(dir: &Path) {
    let _ = std::fs::remove_file(dir.join("state.db"));
}

pub fn run(dir: &Path, p: &Pipeline) -> Result<Report, Vec<Failure>> {
    runner(dir).run(p, &Cancel::default(), &mut |_| {})
}
/// Runs and expects success.
pub fn good(dir: &Path, p: &Pipeline) -> Report {
    let report = run(dir, p).unwrap_or_else(|f| panic!("refused: {f:?}"));
    assert!(report.succeeded(), "{report:?}");
    report
}
/// Runs and expects its only stream to fail.
pub fn bad(dir: &Path, p: &Pipeline) -> Failure {
    let mut report = run(dir, p).unwrap_or_else(|f| panic!("refused: {f:?}"));
    report.streams.remove(0).failure.expect("should have failed")
}
