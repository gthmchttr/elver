//! The command as a sink.
//!
//! Rows are staged where nobody can see them, then at commit each stream's command is run once
//! with all its rows on stdin. Exit code 0 after stdin closes is the acknowledgement. Anything
//! else — a non-zero exit, a signal, a timeout — is commit unknown: the program may have taken
//! some or all of the rows, and only it knows. Elver will not quietly retry that.
//!
//! A command cannot remember receipts, so the connector keeps them, with each target's schema,
//! in a state file (`.elver-command.json` unless `state` says otherwise). That is what makes a
//! rerun after a crash safe to reason about. With `state: none` receipts live only in this
//! process and a rerun may apply the same rows again. The lock is a lock on the state file, held
//! until the target is dropped and released by the operating system if this process dies.

use crate::config::Write as WriteConfig;
use crate::format::write_rows;
use crate::process::{check_program, run_sink};
use elver_sdk::arrow::ipc::reader::StreamReader;
use elver_sdk::arrow::ipc::writer::StreamWriter;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::*;
use elver_sdk::{ByStream, Cancel, Error, ErrorClass, Result, Sink, StageWriter, Target};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write as IoWrite};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, Weak};

/// What is kept between runs. No row contents: schemas and receipts only.
#[derive(Debug, Default, Serialize, Deserialize)]
struct State {
    targets: BTreeMap<String, Kept>,
    /// Commits whose commands were started but whose receipts were not yet confirmed. A
    /// program that writes its stream name to `ELVER_RECEIPT_OUT` after applying lets the next
    /// lock confirm the receipt even if this process died in between; without that, a pending
    /// commit is discarded and the rows may have been applied with no receipt, which is why a
    /// failed commit is commit unknown rather than a clean failure.
    #[serde(default)]
    pending: Vec<Pending>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Pending {
    pipeline: String,
    streams: Vec<String>,
    schemas: Vec<Schema>,
    receipts: Vec<CommitReceipt>,
    marker: String,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Kept {
    schema: Option<Schema>,
    /// By pipeline, then by `run_id` and chunk: one pipeline's receipts are not another's.
    receipts: BTreeMap<String, BTreeMap<String, CommitReceipt>>,
    last: BTreeMap<String, CommitReceipt>,
}

fn target_name(stream: &StreamId) -> String {
    match &stream.namespace {
        Some(namespace) => format!("{namespace}.{}", stream.name),
        None => stream.name.clone(),
    }
}

/// State shared by every sink in this process that names the same file, so the errors sink —
/// configured like the sink beside it — does not lock against itself.
struct Shared {
    path: Option<PathBuf>,
    state: Mutex<State>,
    /// The lock file, while a target holds it. Dropping it releases the lock.
    lock_file: Mutex<Option<File>>,
    locked: Mutex<u32>,
}

impl Shared {
    fn load(&self) -> Result<()> {
        let Some(path) = &self.path else { return Ok(()) };
        match std::fs::read(path) {
            Ok(bytes) => {
                let state: State = serde_json::from_slice(&bytes).map_err(|_| {
                    Error::config(format!(
                        "the state file {} is not readable as command connector state; move it \
                         aside only if no load is mid-commit",
                        path.display()
                    ))
                })?;
                *self.state.lock().unwrap() = state;
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(Error::from(e).context(format!("reading {}", path.display()))),
        }
    }

    /// Writes the state in one rename, so a crash leaves the old state or the new one.
    fn save(&self) -> Result<()> {
        let Some(path) = &self.path else { return Ok(()) };
        let bytes = serde_json::to_vec(&*self.state.lock().unwrap())
            .map_err(|e| Error::fatal(format!("writing state: {e}")))?;
        let temp = path.with_extension(format!("json.tmp-{}", std::process::id()));
        std::fs::write(&temp, &bytes)
            .map_err(|e| Error::from(e).context(format!("writing {}", temp.display())))?;
        std::fs::rename(&temp, path)
            .map_err(|e| Error::from(e).context(format!("writing {}", path.display())))?;
        Ok(())
    }

    /// Takes the exclusive lock. Another process holding it is a transient failure: worth
    /// retrying, and never a reason to write anyway.
    fn lock(&self) -> Result<()> {
        {
            let mut locked = self.locked.lock().unwrap();
            if *locked > 0 {
                // This process already holds it: the errors sink beside the data sink.
                *locked += 1;
                return Ok(());
            }
            *locked = 1;
        }
        if let Some(path) = &self.path {
            let lock_path = path.with_extension("json.lock");
            let file = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(&lock_path)
                .map_err(|e| {
                    *self.locked.lock().unwrap() = 0;
                    Error::from(e).context(format!("locking {}", lock_path.display()))
                })?;
            if file.try_lock().is_err() {
                *self.locked.lock().unwrap() = 0;
                let why = "another run holds the command connector's state lock; try again when \
                           it finishes";
                return Err(Error::new(ErrorClass::Transient, why));
            }
            *self.lock_file.lock().unwrap() = Some(file);
        }
        if let Err(e) = self.load().and_then(|()| self.reconcile()) {
            self.unlock();
            return Err(e);
        }
        Ok(())
    }

    fn unlock(&self) {
        let mut locked = self.locked.lock().unwrap();
        *locked = locked.saturating_sub(1);
        if *locked == 0 {
            *self.lock_file.lock().unwrap() = None;
        }
    }

    /// Settles commits a dead process left pending, by whether their programs confirmed.
    fn reconcile(&self) -> Result<()> {
        let pending = {
            let mut state = self.state.lock().unwrap();
            std::mem::take(&mut state.pending)
        };
        if pending.is_empty() {
            return Ok(());
        }
        for pending in pending {
            // The program may still be finishing after this connector's predecessor died:
            // give its marker a moment to arrive before deciding it never applied.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
            let confirmed = loop {
                let confirmed = std::fs::read_to_string(&pending.marker)
                    .map(|text| {
                        pending.streams.iter().all(|stream| text.lines().any(|line| line == stream))
                    })
                    .unwrap_or(false);
                if confirmed || std::time::Instant::now() >= deadline {
                    break confirmed;
                }
                std::thread::sleep(std::time::Duration::from_millis(5));
            };
            let _ = std::fs::remove_file(&pending.marker);
            if confirmed {
                self.confirm(&pending);
            }
        }
        self.save()
    }

    fn confirm(&self, pending: &Pending) {
        let mut state = self.state.lock().unwrap();
        for (i, receipt) in pending.receipts.iter().enumerate() {
            let kept = state.targets.entry(pending.streams[i].clone()).or_default();
            kept.schema = Some(pending.schemas[i].clone());
            kept.receipts
                .entry(pending.pipeline.clone())
                .or_default()
                .insert(format!("{}\u{1}{}", receipt.run_id, receipt.chunk), receipt.clone());
            kept.last.insert(pending.pipeline.clone(), receipt.clone());
        }
    }
}

fn shared(path: Option<PathBuf>) -> Arc<Shared> {
    static REGISTRY: OnceLock<Mutex<BTreeMap<PathBuf, Weak<Shared>>>> = OnceLock::new();
    let Some(path) = path else {
        return Arc::new(Shared {
            path: None,
            state: Mutex::new(State::default()),
            lock_file: Mutex::new(None),
            locked: Mutex::new(0),
        });
    };
    let key = std::path::absolute(&path).unwrap_or_else(|_| path.clone());
    let registry = REGISTRY.get_or_init(|| Mutex::new(BTreeMap::new()));
    let mut registry = registry.lock().unwrap();
    if let Some(existing) = registry.get(&key).and_then(Weak::upgrade) {
        return existing;
    }
    let shared = Arc::new(Shared {
        path: Some(path),
        state: Mutex::new(State::default()),
        lock_file: Mutex::new(None),
        locked: Mutex::new(0),
    });
    registry.insert(key, Arc::downgrade(&shared));
    shared
}

pub struct CommandSink {
    writes: ByStream<WriteConfig>,
    shared: Arc<Shared>,
}

impl CommandSink {
    pub fn new(writes: ByStream<WriteConfig>) -> Result<Self> {
        let state = writes.iter().next().map(|(_, write)| write.state.clone()).unwrap_or_default();
        // Every stream shares one state file; a stream naming another is a mistake, not a
        // second place for receipts to hide. `state` is shared, so this cannot happen through
        // per-stream settings, only through a whole second configuration.
        Ok(Self { writes, shared: shared(state) })
    }
}

impl Sink for CommandSink {
    fn check(&self, _cancel: &Cancel) -> Result<()> {
        for (_, write) in self.writes.iter() {
            check_program(&write.program)?;
            if let Some(path) = &write.state {
                if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                    if !parent.is_dir() {
                        return Err(Error::config(format!(
                            "state {} is in a folder that does not exist",
                            path.display()
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    fn lock(
        &self,
        pipeline: &str,
        streams: &[StreamId],
        run_id: &str,
        _cancel: &Cancel,
    ) -> Result<Box<dyn Target>> {
        let writes = streams
            .iter()
            .map(|stream| self.writes.of(stream).cloned())
            .collect::<Result<Vec<_>>>()?;
        self.shared.lock()?;
        Ok(Box::new(CommandTarget {
            shared: self.shared.clone(),
            pipeline: pipeline.into(),
            run_id: run_id.into(),
            streams: streams.to_vec(),
            writes,
            prepared: Mutex::new(None),
            staged: Arc::new(Mutex::new(BTreeMap::new())),
        }))
    }
}

struct Prepared {
    loads: Vec<StreamLoad>,
    schemas: Vec<elver_sdk::arrow::datatypes::SchemaRef>,
}

type StagedMap = Arc<Mutex<BTreeMap<(u32, u32, u32), Staged>>>;

struct Staged {
    path: PathBuf,
    rows: u64,
}

struct CommandTarget {
    shared: Arc<Shared>,
    pipeline: String,
    run_id: String,
    streams: Vec<StreamId>,
    writes: Vec<WriteConfig>,
    prepared: Mutex<Option<Prepared>>,
    staged: StagedMap,
}

impl Drop for CommandTarget {
    fn drop(&mut self) {
        self.abort();
        self.shared.unlock();
    }
}

impl Target for CommandTarget {
    fn status(&self) -> Result<Vec<TargetStatus>> {
        let state = self.shared.state.lock().unwrap();
        Ok(self
            .streams
            .iter()
            .map(|stream| {
                let kept = state.targets.get(&target_name(stream));
                TargetStatus {
                    schema: kept.and_then(|k| k.schema.clone()),
                    last_commit: kept.and_then(|k| k.last.get(&self.pipeline).cloned()),
                }
            })
            .collect())
    }

    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>> {
        let state = self.shared.state.lock().unwrap();
        Ok(self
            .streams
            .iter()
            .map(|stream| {
                state
                    .targets
                    .get(&target_name(stream))
                    .and_then(|k| k.receipts.get(&self.pipeline))
                    .and_then(|receipts| receipts.get(&format!("{run_id}\u{1}{chunk}")))
                    .cloned()
            })
            .collect())
    }

    fn prepare(
        &self,
        streams: &[StreamLoad],
        schemas: &[elver_sdk::arrow::datatypes::SchemaRef],
    ) -> Result<()> {
        for load in streams {
            match load.mode {
                WriteMode::Append | WriteMode::Replace => {}
                WriteMode::Merge => {
                    let why = "cannot merge: a command is given rows once and cannot be asked \
                               to find and change rows it took earlier";
                    return Err(Error::config(why));
                }
            }
            if !load.alter.is_empty() {
                let why = "cannot alter an existing target: the command owns what it did with \
                           earlier rows, so a changed schema needs a replace, or the command \
                           changed to match";
                return Err(Error::config(why));
            }
        }
        *self.prepared.lock().unwrap() =
            Some(Prepared { loads: streams.to_vec(), schemas: schemas.to_vec() });
        Ok(())
    }

    fn writer(&self, slot: Slot, _cancel: &Cancel) -> Result<Box<dyn StageWriter>> {
        let prepared = self.prepared.lock().unwrap();
        let prepared = prepared.as_ref().ok_or_else(|| Error::fatal("writer before prepare"))?;
        let schema = prepared.schemas[slot.stream as usize].clone();
        let path = temp_path(&format!("stage-{}-{}-{}", slot.stream, slot.partition, slot.chunk));
        let file = File::create(&path)
            .map_err(|e| Error::from(e).context(format!("staging in {}", path.display())))?;
        let writer = StreamWriter::try_new(BufWriter::new(file), &schema)
            .map_err(|e| Error::fatal(format!("staging rows: {e}")))?;
        Ok(Box::new(Stage {
            path,
            writer: Some(writer),
            rows: 0,
            done: None,
            staged: self.staged.clone(),
            slot,
        }))
    }

    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>> {
        let prepared = self.prepared.lock().unwrap();
        let prepared = prepared.as_ref().ok_or_else(|| Error::fatal("commit before prepare"))?;
        if spec.streams.len() != self.streams.len() {
            return Err(Error::fatal("commit names a different number of streams than the lock"));
        }
        // Counts are checked before any command runs, so a wrong count commits nothing.
        let mut per_stream: Vec<Vec<RecordBatch>> = Vec::with_capacity(self.streams.len());
        {
            let staged = self.staged.lock().unwrap();
            for (i, commit) in spec.streams.iter().enumerate() {
                let mut slots: Vec<(&(u32, u32, u32), &Staged)> =
                    staged.iter().filter(|(slot, _)| slot.0 as usize == i).collect();
                slots.sort_by_key(|(slot, _)| (slot.2, slot.1));
                let rows: u64 = slots.iter().map(|(_, s)| s.rows).sum();
                if rows != commit.staged_rows {
                    let why = format!(
                        "stream {:?}: {} rows were staged, but the commit says {}",
                        self.streams[i].name, rows, commit.staged_rows
                    );
                    return Err(Error::fatal(why));
                }
                let mut batches = vec![];
                for (_, staged) in slots {
                    let file = File::open(&staged.path).map_err(|e| {
                        Error::from(e).context(format!("reading {}", staged.path.display()))
                    })?;
                    let reader = StreamReader::try_new(file, None)
                        .map_err(|e| Error::fatal(format!("reading staged rows: {e}")))?;
                    for batch in reader {
                        batches.push(
                            batch.map_err(|e| Error::fatal(format!("reading staged rows: {e}")))?,
                        );
                    }
                }
                per_stream.push(batches);
            }
        }
        // The receipt is recorded as pending before any command runs, so a crash in between
        // can be settled by the marker a cooperating program writes after applying.
        let receipts = spec.receipts(&self.run_id);
        let marker = self.marker_path(spec.chunk);
        let _ = std::fs::remove_file(&marker);
        let pending = Pending {
            pipeline: self.pipeline.clone(),
            streams: self.streams.iter().map(target_name).collect(),
            schemas: prepared.loads.iter().map(|load| load.schema.clone()).collect(),
            receipts: receipts.clone(),
            marker: marker.to_string_lossy().into_owned(),
        };
        {
            let mut state = self.shared.state.lock().unwrap();
            state.pending.retain(|p| {
                !(p.pipeline == pending.pipeline
                    && p.receipts.first().map(|r| (&r.run_id, r.chunk))
                        == pending.receipts.first().map(|r| (&r.run_id, r.chunk)))
            });
            state.pending.push(Pending {
                pipeline: pending.pipeline.clone(),
                streams: pending.streams.clone(),
                schemas: pending.schemas.clone(),
                receipts: pending.receipts.clone(),
                marker: pending.marker.clone(),
            });
        }
        self.shared.save()?;
        // Each stream's command runs once, with all its rows. Several streams cannot commit
        // together: if a later command fails, an earlier one has already taken its rows, and
        // that is commit unknown rather than a clean failure.
        for (i, batches) in per_stream.into_iter().enumerate() {
            let load = &prepared.loads[i];
            let schema = load.lane_schema()?;
            let arrow_schema = prepared.schemas[i].clone();
            let write = self.writes[i].clone();
            let values: BTreeMap<&str, String> = [
                ("stream", self.streams[i].name.clone()),
                ("target", target_name(&self.streams[i])),
                ("position", String::new()),
                ("lower", String::new()),
                ("upper", String::new()),
                ("max_rows", String::new()),
                (
                    "mode",
                    match load.mode {
                        WriteMode::Append => "append",
                        WriteMode::Replace => "replace",
                        WriteMode::Merge => "merge",
                    }
                    .into(),
                ),
                ("run_id", self.run_id.clone()),
                ("chunk", spec.chunk.to_string()),
                ("rows", spec.streams[i].staged_rows.to_string()),
            ]
            .into_iter()
            .collect();
            let program = write.program.clone();
            let extra = [("ELVER_RECEIPT_OUT", marker.to_string_lossy().into_owned())];
            let outcome = run_sink(&program, &values, &extra, &Cancel::default(), move |out| {
                write_rows(&write, &schema, &arrow_schema, &batches, out).map(drop)
            })?;
            if !outcome.succeeded() {
                let failure =
                    outcome.failure(&format!("the command for stream {:?}", self.streams[i].name));
                if outcome.cancelled {
                    return Err(failure);
                }
                // It may have taken some or all of the rows. That is not a failure to retry
                // quietly, and no receipt is stored for it.
                let why = format!(
                    "{}; whether it took the rows is unknown, so the load must be checked \
                     before it is run again",
                    failure.message
                );
                return Err(Error::new(ErrorClass::CommitUnknown, why));
            }
        }
        {
            let mut state = self.shared.state.lock().unwrap();
            state.pending.retain(|p| p.marker != pending.marker);
        }
        self.shared.confirm(&pending);
        let _ = std::fs::remove_file(&marker);
        // The commands have taken the rows; if the receipts cannot be kept, that too is unknown
        // rather than done.
        self.shared.save().map_err(|e| {
            Error::new(
                ErrorClass::CommitUnknown,
                format!(
                    "the command took the rows, but the receipt could not be kept: {}",
                    e.message
                ),
            )
        })?;
        self.clear_staged();
        Ok(receipts)
    }

    fn abort(&self) {
        self.clear_staged();
    }
}

impl CommandTarget {
    fn marker_path(&self, chunk: u32) -> PathBuf {
        let mut hash = 0xcbf29ce484222325u64;
        for byte in format!("{}\u{1}{}\u{1}{chunk}", self.pipeline, self.run_id).bytes() {
            hash = (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3);
        }
        let name = format!(".elver-command-receipt-{hash:016x}");
        match &self.shared.path {
            Some(path) => path.with_file_name(name),
            None => std::env::temp_dir().join(name),
        }
    }

    fn clear_staged(&self) {
        let mut staged = self.staged.lock().unwrap();
        for (_, staged) in std::mem::take(&mut *staged) {
            let _ = std::fs::remove_file(staged.path);
        }
    }
}

struct Stage {
    path: PathBuf,
    writer: Option<StreamWriter<BufWriter<File>>>,
    rows: u64,
    done: Option<u64>,
    staged: StagedMap,
    slot: Slot,
}

impl StageWriter for Stage {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.rows += batch.num_rows() as u64;
        self.writer
            .as_mut()
            .expect("writer is open until finish")
            .write(&batch)
            .map_err(|e| Error::fatal(format!("staging rows: {e}")))
    }

    fn finish(mut self: Box<Self>) -> Result<u64> {
        let mut writer = self.writer.take().expect("writer is open until finish");
        writer.finish().map_err(|e| Error::fatal(format!("staging rows: {e}")))?;
        writer.into_inner().map_err(|e| Error::fatal(format!("staging rows: {e}")))?.flush()?;
        self.done = Some(self.rows);
        self.staged.lock().unwrap().insert(
            (self.slot.stream, self.slot.partition, self.slot.chunk),
            Staged { path: self.path.clone(), rows: self.rows },
        );
        Ok(self.rows)
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        // Dropped without finish: the staged rows are discarded, never committed.
        if self.done.is_none() {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

fn temp_path(what: &str) -> PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let n = NEXT.fetch_add(1, Relaxed);
    std::env::temp_dir().join(format!("elver-command-{what}-{}-{n}.arrow", std::process::id()))
}
