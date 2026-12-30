//! What the tests of connectors for files share: files made as other programs make them, the
//! conformance sandbox, and the tests that are the same for every format.

use crate::conformance::{Change, Harness, Sandbox, Staged};
use crate::data::{Cell, Row, TableDef};
use crate::driver::{self, Got, Loader};
use elver_protocol::{client::Client, *};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

/// The command `elver`, built from this repository into the folder where the program of a connector
/// is.
pub fn elver(connector: &str) -> &'static Path {
    static PROGRAM: OnceLock<PathBuf> = OnceLock::new();
    PROGRAM.get_or_init(|| {
        let profile = Path::new(connector).parent().expect("in a folder");
        let cargo = std::env::var_os("CARGO").expect("set by cargo");
        let mut build = Command::new(cargo);
        build.args(["build", "--locked", "--quiet", "-p", "elver-cli", "--target-dir"]);
        build.arg(profile.parent().expect("in a target folder"));
        if profile.ends_with("release") {
            build.arg("--release");
        }
        build.current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join(".."));
        assert!(build.status().expect("cargo starts").success(), "building elver");
        profile.join("elver")
    })
}

/// Writes a whole file and makes it visible at once, as a careful program does.
pub fn put(path: &Path, content: &[u8]) -> Result<()> {
    let new = path.with_file_name(".unfinished");
    fs::create_dir_all(path.parent().expect("a file in a folder"))?;
    fs::write(&new, content)?;
    Ok(fs::rename(new, path)?)
}

/// The content of a text file, whatever it is compressed with, going by its name.
pub fn content(path: &Path) -> std::io::Result<String> {
    let mut out = String::new();
    let file = fs::File::open(path)?;
    match path.extension().and_then(|e| e.to_str()) {
        Some("gz") => flate2::read::MultiGzDecoder::new(file).read_to_string(&mut out)?,
        Some("zst") => zstd::Decoder::new(file)?.read_to_string(&mut out)?,
        _ => std::io::BufReader::new(file).read_to_string(&mut out)?,
    };
    Ok(out)
}

/// Compresses a file whose name ends like this, if it says so.
pub fn packed(ending: &str, content: &[u8]) -> std::io::Result<Vec<u8>> {
    if ending.ends_with(".gz") {
        let mut out = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
        out.write_all(content)?;
        return out.finish();
    }
    match ending.ends_with(".zst") {
        true => zstd::bulk::compress(content, 1),
        false => Ok(content.to_vec()),
    }
}

/// The visible files and folders in a folder, by name.
pub fn visible(folder: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut out = vec![];
    for entry in fs::read_dir(folder)? {
        let path = entry?.path();
        let name = path.file_name().expect("a name in a folder");
        if !name.to_string_lossy().starts_with('.') {
            out.push(path);
        }
    }
    out.sort();
    Ok(out)
}

/// The visible files anywhere below a folder, by their path from there.
pub fn below(folder: &Path) -> Vec<String> {
    let mut out = vec![];
    for path in visible(folder).expect("a folder") {
        let name = path.file_name().expect("a name in a folder").to_string_lossy().into_owned();
        if path.is_dir() {
            out.extend(below(&path).into_iter().map(|inner| format!("{name}/{inner}")));
        } else {
            out.push(name);
        }
    }
    out.sort();
    out
}

/// The name a `types` setting has for a column type.
pub fn type_name(ty: &ColumnType) -> String {
    match ty {
        ColumnType::Bool => "bool".into(),
        ColumnType::Int16 => "smallint".into(),
        ColumnType::Int32 => "int".into(),
        ColumnType::Int64 => "bigint".into(),
        ColumnType::Float32 => "real".into(),
        ColumnType::Float64 => "double".into(),
        ColumnType::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
        ColumnType::NumericText => "numeric".into(),
        ColumnType::Text => "text".into(),
        ColumnType::Binary => "binary".into(),
        ColumnType::Date => "date".into(),
        ColumnType::Time => "time".into(),
        ColumnType::Timestamp { utc: false } => "timestamp".into(),
        ColumnType::Timestamp { utc: true } => "timestamptz".into(),
        ColumnType::Uuid => "uuid".into(),
        ColumnType::Json => "json".into(),
    }
}

/// One file format as the tests write and read it, without any code of the connector.
pub trait Format: Sync {
    /// Of the files that are made for a source.
    fn extension(&self) -> &'static str;
    fn encode(&self, table: &TableDef, rows: &[Row]) -> Result<Vec<u8>>;
    /// The rows of several files, as cells of `table`.
    fn read(&self, table: &TableDef, files: &[PathBuf]) -> Result<Vec<Row>>;
    /// A file with one row that the source cannot represent.
    fn corrupt(&self, table: &TableDef) -> Result<Vec<u8>>;
    /// Settings of the source besides its path, types and key.
    fn source_settings(&self) -> Value {
        json!({})
    }
    /// Settings of the sink besides its path.
    fn sink_settings(&self) -> Value {
        json!({})
    }
    /// Whether the files leave types open, so that a user sets them.
    fn needs_types(&self) -> bool {
        false
    }
    /// Whether the only file of a folder keeps its name when it is replaced in an object store.
    /// It cannot if the format itself begins another file when one is full.
    fn keeps_name(&self) -> bool {
        true
    }
    /// Whether a changed file keeps its name. Otherwise it is removed and a new one is made.
    fn changes_in_place(&self) -> bool {
        false
    }
}

/// A folder of an object store, reached without any code of the connector.
pub trait Bucket: Send + Sync {
    /// Like `s3://bucket/some/folder`.
    fn url(&self) -> String;
    /// How to reach it, as in a pipeline file.
    fn storage(&self) -> Value;
    fn put(&self, name: &str, content: &[u8]) -> Result<()>;
    fn delete(&self, name: &str) -> Result<()>;
    /// All objects whose names begin like this, and their versions.
    fn list(&self, start: &str) -> Result<BTreeMap<String, String>>;
    /// The visible files in a folder that is a target, as they were before or after a commit. The
    /// state beside them says which of them are just becoming visible.
    fn settled(&self, folder: &str) -> Result<BTreeMap<String, String>>;
    /// `None` if it is gone.
    fn get(&self, name: &str) -> Result<Option<Vec<u8>>>;
}

/// Copies the files of a target in a store to a folder on this machine, all as they were at one
/// moment.
pub fn fetch(bucket: &dyn Bucket, folder: &str, to: &Path) -> Result<()> {
    let start = format!("{folder}/");
    loop {
        let before = bucket.settled(folder)?;
        let _ = fs::remove_dir_all(to);
        for name in before.keys() {
            if let Some(content) = bucket.get(name)? {
                put(&to.join(&name[start.len()..]), &content)?;
            }
        }
        if bucket.settled(folder)? == before {
            return Ok(());
        }
    }
}

/// The conformance harness of a connector for files.
pub struct FileHarness<F> {
    /// Usually `env!("CARGO_BIN_EXE_…")`.
    pub program: &'static str,
    pub format: F,
    /// Where the files are, if they are not on this machine.
    pub bucket: Option<std::sync::Arc<dyn Bucket>>,
}

impl<F: Format + Clone + 'static> Harness for FileHarness<F> {
    fn command(&self) -> Command {
        Command::new(self.program)
    }
    fn sandbox(&self, dir: &Path) -> Result<Box<dyn Sandbox>> {
        Ok(Box::new(Folders {
            format: self.format.clone(),
            // Each sandbox has a folder of its own, whose name nobody else has.
            bucket: self.bucket.clone().map(|b| (b, dir.to_string_lossy().replace(['/', '.'], ""))),
            dir: dir.into(),
            source: dir.join("in"),
            sink: dir.join("out"),
            seeded: Mutex::default(),
            next: AtomicU32::new(0),
        }))
    }
}

/// Each source table is a folder of files, and so is each target.
struct Folders<F> {
    format: F,
    /// And the folder in there. What is in the one here is the same.
    bucket: Option<(std::sync::Arc<dyn Bucket>, String)>,
    dir: PathBuf,
    source: PathBuf,
    sink: PathBuf,
    seeded: Mutex<Seeded>,
    next: AtomicU32,
}

#[derive(Default)]
struct Seeded {
    /// Types and keys, by table, as a user would set them.
    types: Map<String, Value>,
    keys: Map<String, Value>,
    /// What was put into each source file.
    files: BTreeMap<PathBuf, Vec<Row>>,
}

impl<F: Format> Folders<F> {
    fn new_file(&self, table: &TableDef, content: &[u8]) -> Result<PathBuf> {
        let n = self.next.fetch_add(1, SeqCst);
        let name = format!("{n:05}.{}", self.format.extension());
        let path = self.source.join(&table.name).join(name);
        self.put(&path, content)?;
        Ok(path)
    }

    fn name_of(&self, path: &Path, folder: &str) -> String {
        let inside = path.strip_prefix(&self.dir).expect("a file of ours");
        format!("{folder}/{}", inside.display())
    }

    fn put(&self, path: &Path, content: &[u8]) -> Result<()> {
        put(path, content)?;
        match &self.bucket {
            Some((bucket, folder)) => bucket.put(&self.name_of(path, folder), content),
            None => Ok(()),
        }
    }

    fn remove(&self, path: &Path) -> Result<()> {
        fs::remove_file(path)?;
        match &self.bucket {
            Some((bucket, folder)) => bucket.delete(&self.name_of(path, folder)),
            None => Ok(()),
        }
    }

    /// The setting for a folder here.
    fn place(&self, path: &Path, settings: &mut Value) {
        settings["path"] = json!(path);
        if let Some((bucket, folder)) = &self.bucket {
            let url = format!("{}/{}", bucket.url(), self.name_of(path, folder));
            settings["path"] = url.into();
            settings["storage"] = bucket.storage();
        }
    }

    fn add(&self, table: &TableDef, rows: &[Row]) -> Result<()> {
        let path = self.new_file(table, &self.format.encode(table, rows)?)?;
        self.seeded.lock().unwrap().files.insert(path, rows.to_vec());
        Ok(())
    }

    /// The source files of a table and their rows.
    fn files(&self, table: &TableDef) -> Vec<(PathBuf, Vec<Row>)> {
        let folder = self.source.join(&table.name);
        let seeded = self.seeded.lock().unwrap();
        let mine = seeded.files.iter().filter(|(path, _)| path.starts_with(&folder));
        mine.map(|(path, rows)| (path.clone(), rows.clone())).collect()
    }

    fn replace(&self, table: &TableDef, path: PathBuf, rows: Vec<Row>) -> Result<()> {
        self.put(&path, &self.format.encode(table, &rows)?)?;
        self.seeded.lock().unwrap().files.insert(path, rows);
        Ok(())
    }

    /// Rewrites every file without the rows of this key.
    fn delete(&self, table: &TableDef, row: &Row) -> Result<()> {
        for (path, mut rows) in self.files(table) {
            let before = rows.len();
            rows.retain(|r| table.key_of(r) != table.key_of(row));
            if rows.len() == before {
                continue;
            }
            if self.format.changes_in_place() {
                self.replace(table, path, rows)?;
            } else {
                self.remove(&path)?;
                self.seeded.lock().unwrap().files.remove(&path);
                self.add(table, &rows)?;
            }
        }
        Ok(())
    }
}

impl<F: Format> Sandbox for Folders<F> {
    fn source_settings(&self) -> Value {
        let seeded = self.seeded.lock().unwrap();
        let mut settings = self.format.source_settings();
        settings["key"] = seeded.keys.clone().into();
        self.place(&self.source, &mut settings);
        if self.format.needs_types() {
            settings["types"] = seeded.types.clone().into();
        }
        settings
    }
    fn sink_settings(&self) -> Value {
        let mut settings = self.format.sink_settings();
        self.place(&self.sink, &mut settings);
        settings
    }
    fn seed(&self, table: &TableDef, rows: &[Row]) -> Result<()> {
        {
            let fields = table.schema.fields.iter();
            let types: Map<_, _> =
                fields.map(|f| (f.name.clone(), json!(type_name(&f.ty)))).collect();
            let mut seeded = self.seeded.lock().unwrap();
            seeded.types.insert(table.name.clone(), types.into());
            seeded.keys.insert(table.name.clone(), json!(table.key));
        }
        // Two files, so that every read has several.
        let (first, second) = rows.split_at(rows.len() / 3);
        self.add(table, first)?;
        self.add(table, second)
    }
    fn apply(&self, table: &TableDef, changes: &[Change]) -> Result<()> {
        for change in changes {
            let (gone, new) = change.parts();
            if let Some(row) = gone {
                self.delete(table, row)?;
            }
            if let Some(row) = new {
                self.add(table, std::slice::from_ref(row))?;
            }
        }
        Ok(())
    }
    fn read_target(&self, table: &TableDef) -> Result<Option<Vec<Row>>> {
        let folder = self.sink.join(&table.name);
        if let Some((bucket, own)) = &self.bucket {
            fetch(&**bucket, &self.name_of(&folder, own), &folder)?;
        }
        // A reader that opens one file after the other must notice if the folder is swapped.
        loop {
            let look =
                || -> std::io::Result<_> { Ok((fs::metadata(&folder)?.ino(), visible(&folder)?)) };
            let before = match look() {
                Ok(before) => before,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(e.into()),
            };
            if before.1.is_empty() {
                return Ok(None);
            }
            let rows = self.format.read(table, &before.1);
            if look().is_ok_and(|after| after == before) {
                return rows.map(Some);
            }
        }
    }
    fn keeps_old_content(&self) -> bool {
        self.bucket.is_none()
    }
    fn corrupt(&self, table: &TableDef) -> Result<Staged> {
        self.new_file(table, &self.format.corrupt(table)?)?;
        Ok(Staged::Done)
    }
    fn lose_position(&self, table: &TableDef) -> Result<Staged> {
        // A file that was loaded is written again, with one row more.
        let (path, mut rows) = self.files(table).remove(0);
        rows.push(vec![Cell::Int(777), Cell::text("late")]);
        self.replace(table, path, rows)?;
        Ok(Staged::Done)
    }
}

/// Chunks of a replace survive the process, but only for the run they belong to. Each case is a
/// sink's path below a new folder, `out` for a folder, and its other settings.
pub fn a_replace_goes_on_after_a_crash(
    program: &str,
    format: &dyn Format,
    cases: &[(&str, Value)],
) {
    for (path, settings) in cases {
        let dir = tempfile::tempdir().unwrap();
        let mut config = settings.clone();
        config["path"] = json!(dir.path().join(path));
        let table = TableDef::new("t", &[("id", ColumnType::Int64), ("v", ColumnType::Text)], &[]);
        let pair = |i: i64, v: &str| vec![Cell::Int(i), Cell::text(v)];
        let files = || {
            if *path == "out" {
                visible(&dir.path().join("out/t")).unwrap()
            } else {
                vec![dir.path().join(path.replace("{stream}", "t"))]
            }
        };
        let rows = || format.read(&table, &files()).unwrap();
        let sink = || driver::start(program, Role::Sink, &config, &[]).unwrap();
        let old = [pair(0, "old")];
        driver::load(sink(), "old", WriteMode::Replace, &table, &old).unwrap();
        let chunk = |l: &Loader, n: u32, last| -> Result<()> {
            l.write(&table, n, &[pair(n.into(), "new")])?;
            l.commit(n, last, 1)
        };
        let begin = |run| {
            let (l, status) = Loader::lock(sink(), "t", run).unwrap();
            l.prepare(&table, WriteMode::Replace, &status).unwrap();
            (l, status)
        };
        let (l, _) = begin("long");
        chunk(&l, 0, false).unwrap();
        l.write(&table, 1, &[pair(99, "lost")]).unwrap();
        l.client.kill();
        drop(l);
        assert_eq!(rows(), old);

        let (l, status) = begin("long");
        assert_eq!(status.last_commit.unwrap().chunk, 0);
        chunk(&l, 1, false).unwrap();
        l.client.call(Request::Abort).unwrap();
        drop(l);
        let (l, _) = begin("long");
        chunk(&l, 2, true).unwrap();
        assert!(crate::lookup(&l.client, "long", 1).unwrap().is_some());
        drop(l);
        let mut got = rows();
        got.sort();
        assert_eq!(got, [pair(0, "new"), pair(1, "new"), pair(2, "new")], "{path}");

        // Another run starts from nothing, and cannot leave out the chunks before.
        let (l, _) = begin("a");
        chunk(&l, 0, false).unwrap();
        drop(l);
        let (l, status) = begin("b");
        assert_eq!(status.last_commit.unwrap().run_id, "long");
        assert!(chunk(&l, 1, true).is_err());
        assert_eq!(rows().len(), 3);
    }
}

/// Saves one bad row through `errors`, expects it to be in `file`, and reads it back through
/// `saved`. Returns what was read, after checking its rows and the names of its columns.
pub fn saved_rows_are_found_again(
    errors: &Client,
    saved: impl FnOnce() -> Result<Client>,
    lanes: &Path,
    file: &Path,
) -> Got {
    let name = "t_errors";
    let row = crate::errors::keep(errors, lanes, name).unwrap();
    assert!(file.exists(), "{file:?}");
    let got = driver::read_table(&saved().unwrap(), name, 1, 0).unwrap();
    let names = |s: &Schema| s.fields.iter().map(|f| f.name.clone()).collect::<Vec<_>>();
    assert_eq!(names(&got.schema), names(&errors_schema()), "{file:?}");
    assert_eq!(got.rows, [row], "{file:?}");
    got
}

/// Reads one file to lanes nobody looks at, and prints time, CPU and peak memory. Linux only.
pub fn print_read_speed(program: &str, file: &str, lanes: u32) {
    let config = json!({"path": file});
    let source = driver::start(program, Role::Source, &config, &[]).unwrap();
    let mut streams = driver::discover(&source).unwrap();
    println!("{:?}", streams[0]);

    let began = Instant::now();
    driver::open(&source, &[streams.remove(0).id], None, ReadMode::Table).unwrap();
    let plan = driver::plan(&source, 0, driver::spec(lanes)).unwrap();
    let planned = began.elapsed();
    let sockets = driver::Lanes::new();
    let mut waiting = vec![];
    for partition in plan.partitions {
        let lane = sockets.next();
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
    let proc = |file| fs::read_to_string(format!("/proc/{}/{file}", source.pid())).unwrap();
    let stat = proc("stat");
    let ticks: Vec<u64> =
        stat.rsplit(' ').rev().skip(13).take(2).map(|v| v.parse().unwrap()).collect();
    let status = proc("status");
    let peak = status.lines().find(|l| l.starts_with("VmHWM")).unwrap();
    println!(
        "{} rows in {took:.2?} ({planned:.2?} to open and plan), CPU {}0 ms user, {}0 ms system, \
         {peak}; rows by lane: {parts:?}",
        parts.iter().sum::<u64>(),
        ticks[0],
        ticks[1],
    );
}
