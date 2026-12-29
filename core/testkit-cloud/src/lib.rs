//! What the tests of connectors for files share about files that are not on this machine. It is not
//! in `elver-testkit`, so that other connectors need not build a client for object stores.

pub mod web;

use elver_cloud::{look, Address, Look, Objects, Problem, Stores, Target, When};
use elver_protocol::{storage::Storage, *};
use elver_sdk::Cancel;
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, Loader};
use elver_testkit::errors;
use elver_testkit::files::{fetch, Bucket, Format};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

/// A new folder in a bucket of a server that runs for tests. It is deleted with this.
struct Folder {
    store: Arc<dyn Objects>,
    address: Address,
    storage: Value,
}

fn failed(problem: Problem) -> Error {
    Error::fatal(problem.to_string())
}

impl Folder {
    fn key(&self, name: &str) -> String {
        format!("{}/{name}", self.address.key)
    }
}

impl Bucket for Folder {
    fn url(&self) -> String {
        self.address.to_string()
    }
    fn storage(&self) -> Value {
        self.storage.clone()
    }
    fn put(&self, name: &str, content: &[u8]) -> Result<()> {
        let content = content.to_vec().into();
        let put = self.store.put(&self.key(name), content, When::Always, &Cancel::default());
        put.map(drop).map_err(failed)
    }
    fn delete(&self, name: &str) -> Result<()> {
        self.store.delete(&self.key(name), &Cancel::default()).map_err(failed)
    }
    fn list(&self, start: &str) -> Result<BTreeMap<String, String>> {
        let found = self.store.list(&self.key(start), &Cancel::default()).map_err(failed)?;
        let own = self.address.key.len() + 1;
        Ok(found.into_iter().map(|o| (o.key[own..].into(), o.version.tag)).collect())
    }
    fn settled(&self, folder: &str) -> Result<BTreeMap<String, String>> {
        let target =
            Target { store: self.store.clone(), address: self.address.at(self.key(folder)) };
        loop {
            let look = || look(&target, &Cancel::default());
            let before = look()?;
            let mut all = self.list(&format!("{folder}/"))?;
            if look()? != before {
                continue;
            }
            all.retain(|name, _| !name[folder.len()..].split('/').any(|n| n.starts_with('.')));
            if let Some(Look { adding, removing, .. }) = before {
                let new =
                    adding.iter().all(|key| all.contains_key(&key[self.address.key.len() + 1..]));
                let hidden = if new { removing } else { adding };
                hidden.iter().for_each(|key| drop(all.remove(&key[self.address.key.len() + 1..])));
            }
            return Ok(all);
        }
    }
    fn get(&self, name: &str) -> Result<Option<Vec<u8>>> {
        match self.store.get(&self.key(name), &Cancel::default()) {
            Err(Problem::Missing) => Ok(None),
            other => Ok(Some(other.map_err(failed)?.0.to_vec())),
        }
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let cancel = Cancel::default();
        for object in self.store.list(&self.key(""), &cancel).unwrap_or_default() {
            let _ = self.store.delete(&object.key, &cancel);
        }
    }
}

/// A new folder in every bucket of `ELVER_TEST_CLOUD`, which has the `storage` section for servers
/// on this machine as JSON. See `tools/cloud_service.py`.
pub fn buckets() -> Vec<Arc<dyn Bucket>> {
    let Ok(text) = std::env::var("ELVER_TEST_CLOUD") else {
        eprintln!("skipped, as ELVER_TEST_CLOUD is not set");
        return vec![];
    };
    let all: Map<String, Value> = serde_json::from_str(&text).expect("a storage section");
    let folder = |(url, settings): (String, Value)| -> Arc<dyn Bucket> {
        let endpoint = settings["endpoint"].as_str().unwrap_or_default();
        assert!(endpoint.starts_with("http://127.0.0.1:"), "only servers on this machine");
        let mut storage = Storage::default();
        storage.add(&url, settings).unwrap();
        let name = tempfile::tempdir().unwrap().path().to_string_lossy().replace(['/', '.'], "");
        let address = Address::parse(&format!("{url}/{name}")).unwrap();
        let stores = Stores::new(Arc::new(storage.clone()));
        let store = stores.at(&address, &Cancel::default()).unwrap();
        Arc::new(Folder { store, address, storage: serde_json::to_value(storage).unwrap() })
    };
    all.into_iter().map(folder).collect()
}

/// One connector and one bucket.
struct Setup<'a> {
    program: &'a str,
    format: &'a dyn Format,
    bucket: Arc<dyn Bucket>,
}

fn pair(i: i64, v: &str) -> Row {
    vec![Cell::Int(i), Cell::text(v)]
}

fn pairs() -> TableDef {
    TableDef::new("t", &[("id", ColumnType::Int64), ("v", ColumnType::Text)], &[])
}

fn sorted(mut rows: Vec<Row>) -> Vec<Row> {
    rows.sort();
    rows
}

impl Setup<'_> {
    fn config(&self, path: &str, more: Value) -> Value {
        let mut config = json!({"path": format!("{}/{path}", self.bucket.url())});
        config["storage"] = self.bucket.storage();
        for (name, value) in more.as_object().into_iter().flatten() {
            config[name] = value.clone();
        }
        config
    }

    /// The settings of a sink that writes this format.
    fn sink(&self, path: &str, more: Value) -> Value {
        let mut all = self.format.sink_settings();
        // Only where a test asks for several files.
        all.as_object_mut().map(|all| all.remove("max_file_rows"));
        for (name, value) in more.as_object().into_iter().flatten() {
            all[name] = value.clone();
        }
        self.config(path, all)
    }

    fn start(&self, role: Role, config: &Value) -> Result<elver_protocol::client::Client> {
        driver::start(self.program, role, config, &[])
    }

    fn load(
        &self,
        config: &Value,
        run: &str,
        mode: WriteMode,
        table: &TableDef,
        rows: &[Row],
    ) -> Result<()> {
        driver::load(self.start(Role::Sink, config)?, run, mode, table, rows)
    }

    /// Everything the connector itself reads there.
    fn read(&self, path: &str, more: Value, table: &TableDef) -> Result<Vec<Row>> {
        let mut config = self.config(path, self.format.source_settings());
        for (name, value) in more.as_object().into_iter().flatten() {
            config[name] = value.clone();
        }
        if self.format.needs_types() {
            let fields = table.schema.fields.iter();
            let name = |f: &Field| json!(elver_testkit::files::type_name(&f.ty));
            config["types"] =
                fields.map(|f| (f.name.clone(), name(f))).collect::<Map<_, _>>().into();
        }
        let source = self.start(Role::Source, &config)?;
        let got = match driver::read_table(&source, &table.name, 4, 0) {
            // Some formats do not say it if there are no rows.
            Err(e) if e.message.contains("has no columns") => return Ok(vec![]),
            other => other?,
        };
        // Those of folders come last.
        let at = |f: &Field| got.schema.fields.iter().position(|g| g.name == f.name).unwrap();
        let order: Vec<_> = table.schema.fields.iter().map(at).collect();
        let row = |row: Row| order.iter().map(|i| row[*i].clone()).collect();
        Ok(sorted(got.rows.into_iter().map(row).collect()))
    }

    /// The names of all visible objects.
    fn visible(&self, start: &str) -> Vec<String> {
        let all = self.bucket.list(start).unwrap().into_keys();
        all.filter(|name| !name.split('/').any(|part| part.starts_with('.'))).collect()
    }

    /// What is in some objects, read without the connector.
    fn content(&self, names: &[String], table: &TableDef) -> Vec<Row> {
        let dir = tempfile::tempdir().unwrap();
        let save = |name: &String| -> PathBuf {
            let path = dir.path().join(name.replace('/', "-"));
            std::fs::write(&path, self.bucket.get(name).unwrap().unwrap()).unwrap();
            path
        };
        let files: Vec<_> = names.iter().map(save).collect();
        sorted(self.format.read(table, &files).unwrap())
    }
}

/// What a connector for files can do, in every bucket there is. `files` are paths for one file of
/// each stream, like `{stream}.csv.gz`.
pub fn everything(program: &str, format: &dyn Format, files: &[&str]) {
    for bucket in buckets() {
        eprintln!("{}", bucket.url());
        let setup = Setup { program, format, bucket };
        setup.checks();
        setup.folders();
        setup.divided_folders();
        setup.refusals();
        setup.many_folders();
        for (i, file) in files.iter().enumerate() {
            setup.single_files(&format!("one{i}/{file}"));
            setup.chunks(&format!("chunks{i}/{file}"));
        }
        setup.chunks("chunks");
        setup.bad_rows(files[0]);
        setup.large_files();
        // Nothing private is left but the state.
        for name in setup.bucket.list("").unwrap().into_keys() {
            assert!(!name.contains(".elver/") || name.ends_with("/state"), "{name} is left");
        }
    }
}

impl Setup<'_> {
    fn checks(&self) {
        for role in [Role::Source, Role::Sink] {
            let config = match role {
                Role::Sink => self.sink("new", json!({})),
                _ => self.config("new", self.format.source_settings()),
            };
            let client = self.start(role, &config).unwrap();
            let checked = client.call(Request::Check);
            assert_eq!(
                checked.is_ok(),
                role == Role::Sink,
                "nothing is there to read: {checked:?}"
            );
        }
        assert!(self.bucket.list("").unwrap().is_empty(), "a check leaves nothing");
        let right = self.sink("new", json!({}));
        let mut wrong = right.clone();
        for settings in wrong["storage"].as_object_mut().unwrap().values_mut() {
            for name in ["secret_access_key", "account_key"] {
                if settings[name].is_string() {
                    settings[name] = "d3JvbmcgYnV0IHNlY3JldA==".into();
                }
            }
        }
        if wrong == right {
            return; // Its login is in a file.
        }
        let e = self.start(Role::Sink, &wrong).unwrap().call(Request::Check).unwrap_err();
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(!e.message.contains("d3Jvbmc"), "{e}");
    }

    fn folders(&self) {
        let (table, config) = (pairs(), self.sink("out", json!({})));
        let load = |run, mode, rows: &[Row]| self.load(&config, run, mode, &table, rows).unwrap();
        let read = || self.read("out", json!({}), &table).unwrap();
        load("a", WriteMode::Append, &[pair(1, "a")]);
        load("b", WriteMode::Append, &[pair(2, "ü\n\"x\",")]);
        // Only a receipt.
        load("c", WriteMode::Append, &[]);
        let all = [pair(1, "a"), pair(2, "ü\n\"x\",")];
        assert_eq!(self.visible("out/").len(), 2);
        assert_eq!(self.content(&self.visible("out/"), &table), all);
        assert_eq!(read(), all);
        assert_eq!(self.read("out/*", json!({}), &table).unwrap(), all);
        assert_eq!(self.read("o?t/t/t-0*", json!({"stream": "t"}), &table).unwrap(), all);

        load("d", WriteMode::Replace, &[pair(3, "c")]);
        let [first] = &self.visible("out/")[..] else { panic!("not one file") };
        assert_eq!(read(), [pair(3, "c")]);
        // One for one is one step, as the name stays.
        load("e", WriteMode::Replace, &[pair(4, "d")]);
        let [second] = &self.visible("out/")[..] else { panic!("not one file") };
        assert_eq!(second == first, self.format.keeps_name());
        assert_eq!(self.content(std::slice::from_ref(second), &table), [pair(4, "d")]);
        load("f", WriteMode::Append, &[pair(5, "e")]);
        assert_eq!(read(), [pair(4, "d"), pair(5, "e")]);

        // Whoever deletes everything starts from nothing.
        for name in self.visible("out/") {
            self.bucket.delete(&name).unwrap();
        }
        let status = Loader::lock(self.start(Role::Sink, &config).unwrap(), "t", "g").unwrap().1;
        assert!(status.schema.is_none() && status.last_commit.is_none());

        // The bucket also has files of others beside it.
        let other = TableDef { name: "u".into(), ..table.clone() };
        self.load(&config, "a", WriteMode::Replace, &other, &[pair(6, "f")]).unwrap();
        self.load(&config, "h", WriteMode::Replace, &table, &[]).unwrap();
        assert_eq!(read(), [] as [Row; 0]);
        assert_eq!(self.read("out", json!({}), &other).unwrap(), [pair(6, "f")]);
    }

    fn divided_folders(&self) {
        let columns = [("place", ColumnType::Text), ("n", ColumnType::Int64)];
        let table = TableDef::new("t", &columns, &[]);
        let row = |place: &str, n: i64| vec![Cell::text(place), Cell::Int(n)];
        let rows: Vec<_> = (0..20).map(|n| row(["IN", "a/b=c% ü", ""][n % 3], n as i64)).collect();
        let settings = json!({"partition_by": ["place"], "max_file_rows": 4});
        let config = self.sink("divided", settings.clone());
        self.load(&config, "a", WriteMode::Append, &table, &rows).unwrap();
        let files = self.visible("divided/");
        assert_eq!(files.len(), 6, "{files:?}");
        assert!(files.iter().any(|f| f.starts_with("divided/t/place=IN/t-0")), "{files:?}");
        let all = sorted(rows.clone());
        assert_eq!(self.read("divided", json!({}), &table).unwrap(), all);
        self.load(&config, "b", WriteMode::Append, &table, &[row("IN", 99)]).unwrap();
        let one = self.read("divided/t/place=IN", json!({"stream": "t"}), &pairs_of_n()).unwrap();
        assert_eq!(one.len(), 8);
        self.load(&config, "c", WriteMode::Replace, &table, &rows[..5]).unwrap();
        assert_eq!(self.read("divided", json!({}), &table).unwrap(), sorted(rows[..5].to_vec()));
        assert_eq!(self.visible("divided/").len(), 3);

        let moved = self.sink("divided", json!({}));
        let e = self.load(&moved, "d", WriteMode::Append, &table, &[]).unwrap_err();
        assert!(e.message.contains("another partition_by"), "{e}");
    }

    fn refusals(&self) {
        let (table, config) = (pairs(), self.sink("mine", json!({})));
        self.load(&config, "a", WriteMode::Append, &table, &[pair(1, "a")]).unwrap();
        self.bucket.put("mine/t/notes.txt", b"keep").unwrap();
        let e = self.load(&config, "b", WriteMode::Replace, &table, &[]).unwrap_err();
        assert!(e.message.contains("notes.txt") && e.class == ErrorClass::Config, "{e}");
        assert_eq!(self.visible("mine/").len(), 2);

        let mut web = self.format.sink_settings();
        web["path"] = "https://127.0.0.1/x".into();
        let e = self.start(Role::Sink, &web).err().unwrap();
        assert!(e.message.contains("can only be read"), "{e}");
    }

    /// More than are written at once.
    fn many_folders(&self) {
        let columns = [("n", ColumnType::Int64), ("v", ColumnType::Text)];
        let table = TableDef::new("t", &columns, &[]);
        let rows: Vec<_> = (0..400).map(|n| pair(n % 40, "x")).collect();
        let config = self.sink("many", json!({"partition_by": ["n"]}));
        self.load(&config, "a", WriteMode::Replace, &table, &rows).unwrap();
        // The first few rows may go into files of their own, before it is clear how many there are.
        let files = self.visible("many/").len();
        assert!((40..60).contains(&files), "{files} files");
        assert_eq!(self.read("many", json!({}), &table).unwrap(), sorted(rows));
    }

    fn single_files(&self, path: &str) {
        let (table, config) = (pairs(), self.sink(path, json!({})));
        let name = path.replace("{stream}", "t");
        for (run, rows) in [("a", vec![pair(1, "a")]), ("b", vec![]), ("c", vec![pair(2, "b")])] {
            self.load(&config, run, WriteMode::Replace, &table, &rows).unwrap();
            assert_eq!(self.content(std::slice::from_ref(&name), &table), rows, "{path}");
            let folder = name.split_once('/').unwrap().0;
            assert_eq!(self.read(&name, json!({}), &table).unwrap(), rows, "{path}");
            assert_eq!(self.read(folder, json!({}), &table).unwrap(), rows, "{path}");
        }
        let e = self.load(&config, "d", WriteMode::Append, &table, &[]).unwrap_err();
        assert!(e.message.contains("can only be replaced"), "{e}");
        let fixed = self.sink(&name, json!({}));
        let other = TableDef { name: "u".into(), ..table };
        let e = self.load(&fixed, "e", WriteMode::Replace, &other, &[]).unwrap_err();
        assert!(e.message.contains("holds stream \"t\""), "{e}");
    }

    /// Chunks of a replace survive the process, but only for the run they belong to.
    fn chunks(&self, path: &str) {
        let (table, config) = (pairs(), self.sink(path, json!({})));
        let rows = || {
            let folder = path.split('/').next().unwrap();
            self.content(&self.visible(&format!("{folder}/")), &table)
        };
        let old = [pair(0, "old")];
        self.load(&config, "old", WriteMode::Replace, &table, &old).unwrap();
        let begin = |run| {
            let sink = self.start(Role::Sink, &config).unwrap();
            let (l, status) = Loader::lock(sink, "t", run).unwrap();
            l.prepare(&table, WriteMode::Replace, &status).unwrap();
            (l, status)
        };
        let chunk = |l: &Loader, n: u32, last| -> Result<()> {
            l.write(&table, n, &[pair(n.into(), "new")])?;
            l.commit(n, last, 1)
        };
        let (l, _) = begin("long");
        chunk(&l, 0, false).unwrap();
        l.write(&table, 1, &[pair(99, "lost")]).unwrap();
        l.client.kill();
        drop(l);
        assert_eq!(rows(), old, "{path}");
        let (l, status) = begin("long");
        assert_eq!(status.last_commit.unwrap().chunk, 0);
        chunk(&l, 1, false).unwrap();
        l.client.call(Request::Abort).unwrap();
        drop(l);
        let (l, _) = begin("long");
        chunk(&l, 2, true).unwrap();
        drop(l);
        assert_eq!(rows(), [pair(0, "new"), pair(1, "new"), pair(2, "new")], "{path}");

        let (l, _) = begin("a");
        chunk(&l, 0, false).unwrap();
        drop(l);
        // The same run may start over.
        let (l, _) = begin("a");
        chunk(&l, 0, false).unwrap();
        drop(l);
        let (l, status) = begin("b");
        assert_eq!(status.last_commit.unwrap().run_id, "long");
        assert!(chunk(&l, 1, true).is_err());
        assert_eq!(rows().len(), 3);
    }

    fn bad_rows(&self, file: &str) {
        for path in ["errors", &format!("errors1/{file}")] {
            let config = self.sink(path, json!({}));
            let errors = self.start(Role::Errors, &config).unwrap();
            let lanes = driver::Lanes::new();
            let row = errors::keep(&errors, lanes.path(), "t_errors").unwrap();
            let folder = path.split('/').next().unwrap();
            assert_eq!(self.visible(&format!("{folder}/")).len(), 1);
            let own = [("t_errors", Value::Null)];
            let saved = driver::start(self.program, Role::Saved, &config, &own).unwrap();
            let got = driver::read_table(&saved, "t_errors", 1, 0).unwrap();
            assert_eq!(got.rows, [row], "{path}");
        }
    }

    /// Several parts to upload, and several lanes and requests to read.
    fn large_files(&self) {
        let table = pairs();
        let mut state = 1u64;
        let mut noise = || {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            format!("{:016x}", state)
        };
        let mut text = || (0..60).map(|_| noise()).collect::<String>();
        let rows: Vec<_> = (0..45_000).map(|i| pair(i, &text())).collect();
        let config = self.sink("large", json!({}));
        self.load(&config, "a", WriteMode::Replace, &table, &rows).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let local = dir.path().join("large");
        fetch(&*self.bucket, "large/t", &local).unwrap();
        let read = self.read("large", json!({}), &table).unwrap();
        assert!(read == rows, "{} rows, not {}", read.len(), rows.len());
        self.load(&config, "b", WriteMode::Append, &table, &rows[..10]).unwrap();
        assert_eq!(self.read("large", json!({}), &table).unwrap().len(), rows.len() + 10);
    }
}

fn pairs_of_n() -> TableDef {
    TableDef::new("t", &[("n", ColumnType::Int64)], &[])
}
