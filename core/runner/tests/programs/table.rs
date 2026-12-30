//! A database in one directory whose tables have a cursor column, to test what the connectors in
//! the testkit cannot do. Source: `source.json`. Sink: `target.json`, replaced atomically.
//!
//! A file `fault-<name>` holding a number makes the next so many processes fail there, so a retry
//! can succeed.

use elver_sdk::arrow::array::TimestampMicrosecondArray;
use elver_sdk::arrow::array::{Array, ArrayRef, AsArray, Int64Array, StringArray};
use elver_sdk::arrow::datatypes::{Int64Type, SchemaRef, TimestampMicrosecondType};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{self, *};
use elver_sdk::{
    serve, ByStream, Cancel, Config, Connector, LaneWriter, Snapshot, Source, StageWriter, Target,
};
use elver_sdk::{Raw, Reject};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn load<T: DeserializeOwned + Default>(path: &Path) -> Result<T> {
    match std::fs::read(path) {
        Ok(b) => serde_json::from_slice(&b).map_err(|e| Error::fatal(e.to_string())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(T::default()),
        Err(e) => Err(e.into()),
    }
}

fn store(path: &Path, v: &impl Serialize) -> Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, serde_json::to_vec(v).expect("serializable"))?;
    Ok(std::fs::rename(&tmp, path)?)
}

#[derive(Clone, Deserialize)]
struct Dir {
    #[serde(skip)]
    refuse: Option<ByStream<Option<String>>>,
    #[serde(skip)]
    filters: Option<ByStream<Option<String>>>,
    dir: PathBuf,
    /// Milliseconds to sleep per batch.
    slow: u64,
}

impl Dir {
    fn new(config: &Config) -> Result<Self> {
        let dir = serde_json::from_value(config.all()?.clone());
        let mut dir: Self = dir.map_err(|e| Error::config(e.to_string()))?;
        if !config.storage().is_empty() {
            let file = format!("storage-{}.json", std::process::id());
            store(&dir.dir.join(file), &**config.storage())?;
        }
        dir.refuse = Some(config.each(|c| Ok(c["refuse"].as_str().map(String::from)))?);
        dir.filters = Some(config.each(|c| Ok(c["where"].as_str().map(String::from)))?);
        Ok(dir)
    }

    /// The only condition it knows is `id < n`.
    fn filter(&self, stream: &StreamId) -> Result<Option<(String, Option<i64>)>> {
        let filter = self.filters.as_ref().map(|f| f.of(stream)).transpose()?.cloned().flatten();
        let below = |f: &String| f.strip_prefix("id < ").and_then(|n| n.parse().ok());
        Ok(filter.map(|f| (f.clone(), below(&f))))
    }

    /// Fails for a stream that has its own reason to.
    fn refused(&self, stream: &StreamId) -> Result<()> {
        match self.refuse.as_ref().map(|r| r.of(stream)).transpose()?.cloned().flatten() {
            Some(why) => Err(Error::config(why)),
            None => Ok(()),
        }
    }

    fn fault(&self, name: &str) -> bool {
        let path = self.dir.join(format!("fault-{name}"));
        let left = std::fs::read_to_string(&path).ok().and_then(|s| s.trim().parse::<u32>().ok());
        match left {
            None | Some(0) => return false,
            Some(n) => std::fs::write(&path, (n - 1).to_string()).unwrap(),
        }
        true
    }
    /// Like a database that only one process may open, if there is a file of this name.
    fn open_alone(&self, name: &str) -> Result<()> {
        let path = self.dir.join(name);
        let Ok(file) = File::open(&path) else { return Ok(()) };
        // Or else someone could see the lock before the name of its holder.
        let turn = File::open(&self.dir)?;
        turn.lock()?;
        if std::fs::read_to_string(&path)? == std::process::id().to_string() {
            return Ok(()); // It is this one.
        }
        if file.try_lock().is_err() {
            let holder = std::fs::read_to_string(path)?;
            let why = format!("another process has it open (PID {holder})");
            return Err(Error::new(ErrorClass::Transient, why));
        }
        std::fs::write(path, std::process::id().to_string())?;
        std::mem::forget(file); // Until this process ends.
        Ok(())
    }
    fn transient(&self, name: &str) -> Result<()> {
        if self.fault(name) {
            return Err(Error::new(ErrorClass::Transient, format!("injected {name}")));
        }
        Ok(())
    }
}

/// (id, cursor, value)
type Row = (i64, Option<i64>, String);

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default)]
struct SourceTable {
    rows: Vec<Row>,
    unique: bool,
    /// The cursor is a timestamp.
    time: bool,
    keyless: bool,
    /// An additional column, always null.
    extra: Option<String>,
}

type Tables = BTreeMap<String, SourceTable>;

impl SourceTable {
    fn schema(&self) -> protocol::Schema {
        let at = if self.time { ColumnType::Timestamp { utc: true } } else { ColumnType::Int64 };
        let mut fields = vec![
            Field::new("id", ColumnType::Int64, false),
            Field::new("at", at, true),
            Field::new("v", ColumnType::Text, true),
        ];
        fields.extend(self.extra.iter().map(|e| Field::new(e, ColumnType::Text, true)));
        protocol::Schema { fields }
    }
    fn key(&self) -> Vec<String> {
        if self.keyless {
            vec![]
        } else {
            vec!["id".into()]
        }
    }
    fn value(&self, n: i64) -> CursorValue {
        if self.time {
            CursorValue::TimestampMicros { micros: n, utc: true }
        } else {
            CursorValue::Int(n)
        }
    }
}

struct Table;

/// It cannot commit several targets together, and so has a lock for each.
fn apart() -> bool {
    std::env::var_os("TABLE_APART").is_some()
}

impl Connector for Table {
    fn name(&self) -> &str {
        "table"
    }
    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }
    fn capabilities(&self) -> Capabilities {
        let settings = vec![
            Setting::required("dir", SettingKind::Text, "Directory of the database").shared(),
            Setting::optional("slow", SettingKind::Int, "Milliseconds per batch")
                .default(0)
                .shared(),
            Setting::optional("refuse", SettingKind::Text, "Why a stream cannot be used"),
            Setting::optional("note", SettingKind::Text, "Nobody looks at this"),
        ];
        let mut source_settings = settings.clone();
        source_settings.push(elver_sdk::sql::Where::setting());
        let caps = Capabilities {
            source_settings,
            sink_settings: settings,
            max_readers: Some(3),
            storage: std::env::var_os("TABLE_STORAGE").is_some(),
            ..Capabilities::default()
        };
        let caps = caps.limit(Feature::Resume, "it keeps no log");
        let files = std::env::var_os("TABLE_STORAGE").is_some_and(|v| v == "files");
        let caps = if files { caps.limit(Feature::Merge, "it writes files") } else { caps };
        if apart() {
            caps.limit(Feature::CommitTogether, "this is a test")
                .limit(Feature::Merge, "this is a test")
        } else {
            caps
        }
    }
    fn source(&self, config: &Config) -> Result<Box<dyn Source>> {
        Ok(Box::new(Dir::new(config)?))
    }
    fn sink(&self, config: &Config) -> Result<Box<dyn elver_sdk::Sink>> {
        Ok(Box::new(Dir::new(config)?))
    }
}

struct View {
    dir: Dir,
    tables: Vec<SourceTable>,
    cursors: Vec<bool>,
    planned: Mutex<HashMap<usize, Vec<Row>>>,
    columns: Mutex<HashMap<usize, Vec<String>>>,
}

impl Source for Dir {
    fn check(&self, _: &Cancel) -> Result<()> {
        self.transient("check")?;
        self.open_alone("exclusive-check")
    }
    fn discover(&self, _: &Cancel) -> Result<Vec<StreamInfo>> {
        let tables: Tables = load(&self.dir.join("source.json"))?;
        let info = |(name, t): (String, SourceTable)| -> Result<StreamInfo> {
            let id = StreamId { namespace: None, name };
            let filter = self.filter(&id)?.map(|(condition, below)| Filter {
                condition,
                refused: below.is_none().then(|| "no such condition".into()),
                no_resume: None,
            });
            Ok(StreamInfo {
                id,
                schema: t.schema(),
                primary_key: t.key(),
                est_rows: Some(t.rows.len() as u64),
                est_bytes: None,
                filter,
                resume: Resume {
                    refused: self.fault("forgets").then(|| "it remembers no changes".into()),
                    note: None,
                },
                loses: None,
            })
        };
        tables.into_iter().map(info).collect()
    }
    fn open(&self, spec: &OpenSpec, _: &Cancel) -> Result<Box<dyn Snapshot>> {
        self.transient("open")?;
        self.open_alone("exclusive-use")?;
        let mut all: Tables = load(&self.dir.join("source.json"))?;
        let mut take = |s: &StreamOpen| {
            self.refused(&s.stream)?;
            let table = all.remove(&s.stream.name);
            let mut table = table.ok_or_else(|| Error::config("no such table"))?;
            if let Some((_, below)) = self.filter(&s.stream)? {
                table.rows.retain(|r| below.is_none_or(|n| r.0 < n));
            }
            Ok(table)
        };
        Ok(Box::new(View {
            dir: self.clone(),
            tables: spec.streams.iter().map(&mut take).collect::<Result<_>>()?,
            cursors: spec.streams.iter().map(|s| s.cursor.is_some()).collect(),
            planned: Mutex::default(),
            columns: Mutex::default(),
        }))
    }
}

fn inside(w: &Window, cursor: Option<i64>) -> bool {
    let Some(c) = cursor else { return w.include_nulls };
    let value = |b: &Bound| match b.value {
        CursorValue::Int(n) => n,
        CursorValue::TimestampMicros { micros, .. } => micros,
        _ => unreachable!("only offers these"),
    };
    w.lower.as_ref().is_none_or(|b| c > value(b) || (b.inclusive && c == value(b)))
        && w.upper.as_ref().is_none_or(|b| c < value(b) || (b.inclusive && c == value(b)))
}

impl Snapshot for View {
    fn bounds(&self, stream: usize) -> Option<CursorBounds> {
        let t = &self.tables[stream];
        self.cursors[stream].then(|| CursorBounds {
            max: t.rows.iter().filter_map(|r| r.1).max().map(|n| t.value(n)),
            unique: t.unique,
            has_nulls: t.rows.iter().any(|r| r.1.is_none()),
        })
    }
    fn plan(&self, stream: usize, spec: &ReadSpec) -> Result<StreamPlan> {
        let t = &self.tables[stream];
        let wanted = |r: &&Row| spec.window.as_ref().is_none_or(|w| inside(w, r.1));
        let rows = t.rows.iter().filter(wanted).cloned().collect();
        self.planned.lock().unwrap().insert(stream, rows);
        let mut schema = t.schema();
        if let Some(columns) = &spec.columns {
            schema.fields.retain(|f| columns.contains(&f.name));
        }
        let names = schema.fields.iter().map(|f| f.name.clone()).collect();
        self.columns.lock().unwrap().insert(stream, names);
        let n = spec.target_partitions;
        let partitions = (0..n).map(|index| Partition { index, descriptor: json!(n) }).collect();
        Ok(StreamPlan { schema, changes: false, key: t.key(), partitions })
    }
    fn read(
        &self,
        stream: usize,
        partition: &Partition,
        schema: SchemaRef,
        out: &mut LaneWriter,
        cancel: &Cancel,
    ) -> Result<()> {
        let n = partition.descriptor.as_u64().expect("made by plan") as usize;
        let mine = |(i, _): &(usize, &Row)| i % n == partition.index as usize;
        let planned = self.planned.lock().unwrap()[&stream].clone();
        let columns = self.columns.lock().unwrap()[&stream].clone();
        let mut rows = vec![];
        for (_, row) in planned.iter().enumerate().filter(mine) {
            if row.2 == "BAD" {
                let raw = format!("{{\"id\":{}}}", row.0).into_bytes();
                let raw = Raw { format: "json", bytes: raw.into(), header: None };
                out.reject(Reject::new("bad").at("row", row.0 as u64).raw(raw))?;
            } else {
                rows.push(row);
            }
        }
        for rows in rows.chunks(3) {
            if self.dir.fault("read_exit") {
                std::process::abort();
            }
            self.dir.transient("read_transient")?;
            if self.dir.fault("read_freeze") {
                std::thread::sleep(Duration::from_secs(600)); // Deaf to a cancel.
            }
            cancel.check()?;
            std::thread::sleep(Duration::from_millis(self.dir.slow));
            let at = rows.iter().map(|r| r.1);
            let column = |name: &String| -> ArrayRef {
                match (name.as_str(), self.tables[stream].time) {
                    ("id", _) => Arc::new(rows.iter().map(|r| Some(r.0)).collect::<Int64Array>()),
                    ("at", false) => Arc::new(at.clone().collect::<Int64Array>()),
                    ("at", true) => Arc::new(
                        at.clone().collect::<TimestampMicrosecondArray>().with_timezone("UTC"),
                    ),
                    ("v", _) => Arc::new(rows.iter().map(|r| Some(&r.2)).collect::<StringArray>()),
                    _ => Arc::new(StringArray::new_null(rows.len())),
                }
            };
            let columns = columns.iter().map(column).collect();
            out.send(&RecordBatch::try_new(schema.clone(), columns).expect("valid"))?;
        }
        Ok(())
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct TargetTable {
    schema: Option<protocol::Schema>,
    rows: Vec<Row>,
    /// Each with its pipeline.
    receipts: Vec<(String, CommitReceipt)>,
    /// The chunks of an unfinished replace, and its run.
    pending: Option<(String, Vec<Row>)>,
}

type Staged = Arc<Mutex<HashMap<(u32, u32), Vec<Row>>>>; // by chunk and stream

struct Locked {
    dir: Dir,
    pipeline: String,
    names: Vec<String>,
    run_id: String,
    loads: Mutex<Vec<StreamLoad>>,
    staged: Staged,
    _lock: File,
}

impl elver_sdk::Sink for Dir {
    fn check(&self, _: &Cancel) -> Result<()> {
        self.open_alone("exclusive-check")
    }
    fn lock(
        &self,
        pipeline: &str,
        streams: &[StreamId],
        run_id: &str,
        _: &Cancel,
    ) -> Result<Box<dyn Target>> {
        self.open_alone("exclusive-use")?;
        streams.iter().try_for_each(|s| self.refused(s))?;
        let name = if apart() { &streams[0].name } else { "target" };
        let lock = File::create(self.dir.join(format!("{name}.lock")))?;
        lock.try_lock().map_err(|e| Error::new(ErrorClass::Transient, format!("locked: {e}")))?;
        let path = self.dir.join("target.json");
        let mut all: BTreeMap<String, TargetTable> = load(&path)?;
        for s in streams {
            // Like the shared SQL sink: only the same run may continue.
            if let Some(t) = all.get_mut(&s.name) {
                t.pending.take_if(|p| p.0 != run_id || self.fault("lose_pending"));
            }
        }
        store(&path, &all)?;
        Ok(Box::new(Locked {
            dir: self.clone(),
            pipeline: pipeline.into(),
            names: streams.iter().map(|s| s.name.clone()).collect(),
            run_id: run_id.into(),
            loads: Mutex::default(),
            staged: Staged::default(),
            _lock: lock,
        }))
    }
}

impl Locked {
    fn tables(&self) -> Result<BTreeMap<String, TargetTable>> {
        load(&self.dir.dir.join("target.json"))
    }
    fn each<T>(&self, f: impl Fn(TargetTable) -> T) -> Result<Vec<T>> {
        let mut all = self.tables()?;
        Ok(self.names.iter().map(|n| f(all.remove(n).unwrap_or_default())).collect())
    }
}

impl Target for Locked {
    fn status(&self) -> Result<Vec<TargetStatus>> {
        self.each(|t| {
            let mut ours = t.receipts.into_iter().filter(|r| r.0 == self.pipeline);
            TargetStatus {
                schema: t.schema,
                last_commit: ours.next_back().map(|r| r.1),
                at_most_once: false,
            }
        })
    }
    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>> {
        if self.dir.fault("lookup") {
            return Err(Error::fatal("injected lookup failure"));
        }
        let wanted = |p: &str, r: &CommitReceipt| {
            p == self.pipeline && r.run_id == run_id && r.chunk == chunk
        };
        self.each(|t| t.receipts.into_iter().find(|(p, r)| wanted(p, r)).map(|r| r.1))
    }
    fn prepare(&self, streams: &[StreamLoad], _: &[SchemaRef]) -> Result<()> {
        *self.loads.lock().unwrap() = streams.to_vec();
        Ok(())
    }
    fn writer(&self, slot: Slot, _: &Cancel) -> Result<Box<dyn StageWriter>> {
        let loads = self.loads.lock().unwrap();
        let columns =
            loads[slot.stream as usize].schema.fields.iter().map(|f| f.name.clone()).collect();
        let (dir, staged) = (self.dir.clone(), self.staged.clone());
        Ok(Box::new(Writer { dir, slot, staged, columns, rows: vec![] }))
    }
    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>> {
        self.dir.transient("commit_transient")?;
        let (mut all, receipts) = (self.tables()?, spec.receipts(&self.run_id));
        let (mut staged, loads) = (self.staged.lock().unwrap(), self.loads.lock().unwrap());
        for (i, name) in self.names.iter().enumerate() {
            let mut rows = staged.remove(&(spec.chunk, i as u32)).unwrap_or_default();
            assert_eq!(rows.len() as u64, spec.streams[i].staged_rows);
            let table = all.entry(name.clone()).or_default();
            if loads[i].mode != WriteMode::Replace || spec.last {
                table.schema = Some(loads[i].schema.clone());
            }
            match loads[i].mode {
                WriteMode::Append => table.rows.append(&mut rows),
                WriteMode::Replace => {
                    let mut all = match (table.pending.take(), spec.chunk) {
                        (_, 0) => vec![],
                        (Some((_, earlier)), _) => earlier,
                        (None, _) => {
                            return Err(Error::fatal("chunks are missing; start it again"))
                        }
                    };
                    all.append(&mut rows);
                    if spec.last {
                        table.rows = all;
                    } else {
                        table.pending = Some((self.run_id.clone(), all));
                    }
                }
                WriteMode::Merge => {
                    rows.sort_by_key(|r| r.1);
                    for row in rows {
                        table.rows.retain(|r| r.0 != row.0);
                        table.rows.push(row);
                    }
                }
            }
            table.receipts.push((self.pipeline.clone(), receipts[i].clone()));
        }
        if self.dir.fault("commit_exit_before") {
            std::process::abort();
        }
        if self.dir.fault("commit_hang_before") {
            std::thread::sleep(Duration::from_secs(600));
        }
        store(&self.dir.dir.join("target.json"), &all)?;
        if self.dir.fault("commit_exit_after") {
            std::process::abort();
        }
        if self.dir.fault("commit_hang_after") {
            std::thread::sleep(Duration::from_secs(600));
        }
        Ok(receipts)
    }
    fn abort(&self) {
        self.staged.lock().unwrap().clear();
    }
}

struct Writer {
    dir: Dir,
    slot: Slot,
    staged: Staged,
    columns: Vec<String>,
    rows: Vec<Row>,
}

impl StageWriter for Writer {
    fn write(&mut self, b: RecordBatch) -> Result<()> {
        if self.dir.fault("write_exit") {
            std::process::abort();
        }
        if self.dir.fault("write_error") {
            return Err(Error::fatal("injected write_error, not a lane: Broken pipe"));
        }
        if let Some(reasons) = b.column_by_name("reason") {
            // Bad rows of another table: the numbers of row and run, and what the row was.
            let text = |name: &str| b.column_by_name(name).unwrap().as_string::<i32>().clone();
            let (id, raw) = (text("id"), text("raw"));
            let line = b.column_by_name("line").unwrap().as_primitive::<Int64Type>();
            assert!(reasons.null_count() == 0);
            self.rows.extend((0..b.num_rows()).map(|i| {
                let id = i64::from_str_radix(&id.value(i)[..15], 16).unwrap();
                (id, Some(line.value(i)), raw.value(i).into())
            }));
            return Ok(());
        }
        let column = |name| self.columns.iter().position(|c| c == name).map(|i| b.column(i));
        let (id, at, v) = (column("id").unwrap(), column("at"), column("v"));
        let at = |i| {
            let at = at.filter(|a| a.is_valid(i))?;
            Some(match at.as_primitive_opt::<Int64Type>() {
                Some(at) => at.value(i),
                None => at.as_primitive::<TimestampMicrosecondType>().value(i),
            })
        };
        let v = |i| v.map_or("", |v| v.as_string::<i32>().value(i)).to_string();
        let id = id.as_primitive::<Int64Type>();
        self.rows.extend((0..b.num_rows()).map(|i| (id.value(i), at(i), v(i))));
        Ok(())
    }
    fn finish(self: Box<Self>) -> Result<u64> {
        let n = self.rows.len() as u64;
        let key = (self.slot.chunk, self.slot.stream);
        self.staged.lock().unwrap().entry(key).or_default().extend(self.rows);
        Ok(n)
    }
}

fn main() -> ExitCode {
    serve(Table)
}
