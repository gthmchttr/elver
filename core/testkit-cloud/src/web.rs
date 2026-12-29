//! Files at web addresses.

use elver_cloud::testing::{serve, Reply, Request as Call};
use elver_protocol::*;
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver;
use elver_testkit::files::{packed, type_name, Format};
use serde_json::{json, Map, Value};
use std::sync::{Arc, Mutex};

/// What a server can do.
#[derive(Debug, Clone, Copy)]
struct Server {
    parts: bool,
    sizes: bool,
    versions: bool,
}

/// One file under `/data/a%20b{ending}`, which needs a login.
fn start(server: Server, body: Arc<Mutex<Vec<u8>>>) -> String {
    serve(move |call: Call| {
        let path = call.target.split('?').next().unwrap_or_default();
        if !path.starts_with("/data/") {
            return Reply::new(404, "nothing here");
        }
        if call.header("x-key") != "s3cr3t-f00d" {
            return Reply::new(403, format!("{} is wrong", call.header("x-key")));
        }
        let body = body.lock().unwrap().clone();
        let version = format!("\"{}\"", body.len());
        let range = call.header("range").strip_prefix("bytes=").and_then(|r| r.split_once('-'));
        let mut reply = match range {
            Some((from, to)) if server.parts => {
                let from: usize = from.parse().unwrap();
                let to = to.parse().map_or(body.len(), |to: usize| (to + 1).min(body.len()));
                if from >= to {
                    let all = format!("bytes */{}", body.len());
                    return Reply::new(416, "").with("content-range", all);
                }
                let range = format!("bytes {from}-{}/{}", to - 1, body.len());
                Reply::new(206, &body[from..to]).with("content-range", range)
            }
            _ => Reply::new(200, body),
        };
        if server.versions {
            reply = reply.with("etag", version);
        }
        reply.silent = !server.sizes && reply.status == 200;
        reply
    })
}

struct Setup<'a> {
    program: &'a str,
    format: &'a dyn Format,
    table: TableDef,
}

impl Setup<'_> {
    fn config(&self, server: &str, path: &str, key: &str) -> Value {
        let types: Map<_, _> = self
            .table
            .schema
            .fields
            .iter()
            .map(|f| (f.name.clone(), json!(type_name(&f.ty))))
            .collect();
        let settings = json!({"allow_http": true, "headers": {"x-key": key}});
        let mut config = self.format.source_settings();
        config["path"] = format!("{server}{path}").into();
        config["storage"] = json!({server: settings});
        if self.format.needs_types() {
            config["types"] = types.into();
        }
        config
    }

    fn read(&self, config: &Value, name: &str) -> Result<driver::Got> {
        let source = driver::start(self.program, Role::Source, config, &[])?;
        source.call(Request::Check)?;
        let found = driver::discover(&source)?;
        assert_eq!(found.iter().map(|s| &*s.id.name).collect::<Vec<_>>(), [name]);
        let mut got = driver::read_table(&source, name, 4, 0)?;
        got.rows.sort();
        Ok(got)
    }
}

/// Reads files of this format from web servers of every kind, also those that end like this after
/// their usual ending.
pub fn reads(program: &str, format: &dyn Format, compressed: &[&str]) {
    let table = TableDef::new("t", &[("id", ColumnType::Int64), ("v", ColumnType::Text)], &[]);
    let rows: Vec<Row> =
        (0..5000).map(|i| vec![Cell::Int(i), Cell::text(format!("row {i}, \"ü\""))]).collect();
    let plain = format.encode(&table, &rows).unwrap();
    let ending = format!(".{}", format.extension());
    let setup = Setup { program, format, table };
    let file = |end: &&str| (format!("{ending}{end}"), packed(end, &plain).unwrap());
    let files: Vec<_> = [""].iter().chain(compressed).map(file).collect();
    for number in 0..8 {
        let on = |bit: u32| number >> bit & 1 == 1;
        let server = Server { parts: on(0), sizes: on(1), versions: on(2) };
        for (ending, body) in &files {
            let at = start(server, Arc::new(Mutex::new(body.clone())));
            let config =
                setup.config(&at, &format!("/data/a%20b{ending}?version=q7-hidden"), "s3cr3t-f00d");
            let got = setup.read(&config, "a b").map_err(|e| format!("{server:?} {ending}: {e}"));
            assert!(got.unwrap().rows == rows, "{server:?} {ending}");
        }
    }

    let all = Server { parts: true, sizes: true, versions: true };
    let at = start(all, Arc::new(Mutex::new(plain)));
    let refused = |path: &str, key: &str| {
        let e = setup.read(&setup.config(&at, path, key), "a").unwrap_err();
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(!e.message.contains("q7-hidden") && !e.message.contains("f00d"), "{e}");
        e.message
    };
    assert!(refused("/data/*.csv", "s3cr3t-f00d").contains("exactly one file"));
    assert!(refused("/data/export?version=q7-hidden", "s3cr3t-f00d").contains("set `stream`"));
    assert!(refused(&format!("/data/a{ending}?version=q7-hidden"), "bad-f00d").contains("403"));
    let gone = refused(&format!("/a{ending}?version=q7-hidden"), "s3cr3t-f00d");
    assert!(gone.contains("nothing at"), "{gone}");
    // Like a published Google Sheet.
    let mut named = setup.config(&at, "/data/export?format=x&version=q7-hidden", "s3cr3t-f00d");
    named["stream"] = "sheet".into();
    assert!(setup.read(&named, "sheet").unwrap().rows == rows);
}

/// The threads for the network exist once there is something for them to do, and not before.
#[cfg(target_os = "linux")]
pub fn local_files_need_no_network(program: &str, format: &dyn Format) {
    let table = TableDef::new("t", &[("id", ColumnType::Int64), ("v", ColumnType::Text)], &[]);
    let rows: Vec<Row> = (0..100).map(|i| vec![Cell::Int(i), Cell::text("x")]).collect();
    let body = format.encode(&table, &rows).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let name = format!("t.{}", format.extension());
    std::fs::write(dir.path().join(&name), &body).unwrap();
    let server = Server { parts: true, sizes: true, versions: true };
    let at = start(server, Arc::new(Mutex::new(body)));
    let setup = Setup { program, format, table };
    let threads = |client: &elver_protocol::client::Client| {
        let tasks = std::fs::read_dir(format!("/proc/{}/task", client.pid())).unwrap();
        let name = |task: std::io::Result<std::fs::DirEntry>| {
            std::fs::read_to_string(task.unwrap().path().join("comm")).unwrap_or_default()
        };
        tasks.map(name).filter(|name| name.starts_with("cloud")).count()
    };

    let far = setup.config(&at, &format!("/data/{name}"), "s3cr3t-f00d");
    let mut near = far.clone();
    near["path"] = json!(dir.path().join(&name));
    for (config, busy) in [(near, false), (far, true)] {
        let source = driver::start(program, Role::Source, &config, &[]).unwrap();
        source.call(Request::Check).unwrap();
        assert_eq!(driver::read_table(&source, "t", 4, 0).unwrap().rows.len(), 100);
        assert_eq!(threads(&source) > 0, busy);
    }
    let mut config = format.sink_settings();
    config["path"] = json!(dir.path().join("out"));
    config["storage"] = json!({"s3://lake": {}});
    let sink = driver::start(program, Role::Sink, &config, &[]).unwrap();
    let (load, status) = driver::Loader::lock(sink, "t", "r").unwrap();
    load.prepare(&setup.table, WriteMode::Append, &status).unwrap();
    load.write(&setup.table, 0, &rows).unwrap();
    load.commit(0, true, 100).unwrap();
    assert_eq!(threads(&load.client), 0);
}

/// A file that is too large to keep, from a server that only gives all of it.
pub fn large(program: &str, format: &dyn Format, in_one_go: bool) {
    let table = TableDef::new("t", &[("id", ColumnType::Int64), ("v", ColumnType::Text)], &[]);
    let mut state = 1u64;
    let mut noise = || {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        format!("{state:016x}")
    };
    let mut text = || (0..60).map(|_| noise()).collect::<String>();
    let mut rows: Vec<Row> = (0..38_000).map(|i| vec![Cell::Int(i), Cell::text(text())]).collect();
    let mut body = format.encode(&table, &rows).unwrap();
    // A format that compresses needs more rows to be too large to keep.
    while body.len() <= 33 << 20 && rows.len() < 400_000 {
        let first = rows.len() as i64;
        rows.extend((first..first + 38_000).map(|i| vec![Cell::Int(i), Cell::text(text())]));
        body = format.encode(&table, &rows).unwrap();
    }
    assert!(body.len() > 33 << 20, "{}", body.len());
    let setup = Setup { program, format, table };
    for sizes in [true, false] {
        let body = Arc::new(Mutex::new(body.clone()));
        let at = start(Server { parts: false, sizes, versions: false }, body.clone());
        let path = format!("/data/t.{}", format.extension());
        let config = setup.config(&at, &path, "s3cr3t-f00d");
        let got = setup.read(&config, "t");
        if !in_one_go {
            let e = got.unwrap_err();
            assert!(e.class == ErrorClass::Config && e.message.contains("download it"), "{e}");
            continue;
        }
        let got = got.unwrap();
        assert!(got.rows == rows, "{} rows", got.rows.len());
        assert_eq!(got.partitions, 1);

        // It changes in between, and the server does not say so.
        let source = driver::start(program, Role::Source, &config, &[]).unwrap();
        driver::open(&source, &[driver::stream("t")], None, ReadMode::Table).unwrap();
        let plan = driver::plan(&source, 0, driver::spec(4)).unwrap();
        body.lock().unwrap()[100..110].fill(b'z');
        let e = driver::read(&source, 0, &plan).unwrap_err();
        assert!(e.class == ErrorClass::Transient && e.message.contains("changed"), "{e}");
    }
}
