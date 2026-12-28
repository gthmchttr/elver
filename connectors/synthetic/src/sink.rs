//! The null sink. Rows are discarded as they arrive; what is kept is a small state file holding,
//! per target, the schema, the row count, a checksum of row hashes, key hashes with the hash of
//! the row under each, and commit receipts. Never a row value. That is enough to apply every
//! write mode honestly across runs: append adds, replace resets, merge upserts by key, deletes
//! remove by key, alter updates the stored schema, and commit-together is one atomic replace of
//! the state file covering every target.
//!
//! With `state: none` the same state lives in memory only, so receipts do not survive the
//! process and a commit whose outcome was unknown cannot be looked up afterwards.

use crate::generate::{cursor_cmp, decimal_cmp, hash64, splitmix};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::datatypes::{DataType, SchemaRef};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{
    ColumnType, CommitReceipt, CommitSpec, CursorValue, ErrorClass, Schema, SchemaChange, Slot,
    StreamId, StreamLoad, TargetStatus, WriteMode, DELETED, SEQUENCE,
};
use elver_sdk::{Cancel, Error, Result, Sink, StageWriter, Target};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct State {
    version: u32,
    #[serde(default)]
    targets: BTreeMap<String, TargetState>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct TargetState {
    schema: Option<Schema>,
    #[serde(default)]
    history: bool,
    #[serde(default)]
    rows: u64,
    /// XOR of the row hashes, hex. Order-free, so append and delete both just fold a hash in.
    #[serde(default)]
    checksum: String,
    #[serde(default)]
    key: Vec<String>,
    /// Whether `keys` holds every row. False after an unkeyed load, and merge then refuses
    /// rather than guess which rows it is updating.
    #[serde(default)]
    keys_complete: bool,
    #[serde(default)]
    keys: BTreeMap<String, KeyEntry>,
    #[serde(default)]
    pending: Option<Pending>,
    #[serde(default)]
    receipts: Vec<StoredReceipt>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct KeyEntry {
    row: String,
    count: u64,
}

/// A replace that has committed some chunks but not its last: staged where nobody can see it.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Pending {
    run_id: String,
    rows: u64,
    checksum: String,
    key: Vec<String>,
    keys_complete: bool,
    keys: BTreeMap<String, KeyEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredReceipt {
    pipeline: String,
    receipt: CommitReceipt,
}

/// State shared by every sink this process makes for one state file, so the errors sink beside
/// the data sink locks the same file once instead of fighting itself.
pub struct Shared {
    inner: Mutex<SharedInner>,
}

struct SharedInner {
    memory: Option<State>,
    lock_depth: usize,
    lock_file: Option<File>,
}

impl Shared {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(SharedInner { memory: None, lock_depth: 0, lock_file: None }),
        })
    }
}

pub struct SyntheticSink {
    /// `None` is `state: none`.
    path: Option<PathBuf>,
    shared: Arc<Shared>,
}

impl SyntheticSink {
    pub fn new(state: &str, shared: Arc<Shared>) -> Self {
        let path = if state == "none" { None } else { Some(PathBuf::from(state)) };
        Self { path, shared }
    }

    fn load(&self) -> Result<State> {
        match &self.path {
            None => Ok(self
                .shared
                .inner
                .lock()
                .expect("state lock")
                .memory
                .clone()
                .unwrap_or_else(|| State { version: 1, targets: BTreeMap::new() })),
            Some(path) => load_file(path),
        }
    }

    fn save(&self, state: &State) -> Result<()> {
        match &self.path {
            None => {
                self.shared.inner.lock().expect("state lock").memory = Some(state.clone());
                Ok(())
            }
            Some(path) => save_file(path, state),
        }
    }
}

fn load_file(path: &Path) -> Result<State> {
    match std::fs::read(path) {
        Ok(bytes) => {
            let state: State = serde_json::from_slice(&bytes).map_err(|e| {
                Error::config(format!(
                    "synthetic state file {} is corrupt ({e}); fix it or delete it to start \
                     again, it is never reset silently",
                    path.display()
                ))
            })?;
            if state.version != 1 {
                return Err(Error::config(format!(
                    "synthetic state file {} has version {}, this connector writes version 1",
                    path.display(),
                    state.version
                )));
            }
            Ok(state)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Ok(State { version: 1, targets: BTreeMap::new() })
        }
        Err(e) => Err(Error::fatal(format!("reading {}: {e}", path.display()))),
    }
}

/// One atomic replace: temp file beside the state, fsync, rename, fsync the directory. A failure
/// before the rename changed nothing; a failure after it may have applied, so it is reported as
/// commit unknown and the receipt can be looked up.
fn save_file(path: &Path, state: &State) -> Result<()> {
    let dir = path.parent().filter(|d| !d.as_os_str().is_empty()).unwrap_or(Path::new("."));
    let tmp = dir.join(format!(".elver-synthetic-{}.tmp", std::process::id()));
    let bytes = serde_json::to_vec(state).expect("state serialises");
    let write = (|| -> std::io::Result<()> {
        let mut file = File::create(&tmp)?;
        file.write_all(&bytes)?;
        file.sync_all()
    })();
    if let Err(e) = write {
        let _ = std::fs::remove_file(&tmp);
        return Err(Error::fatal(format!("writing synthetic state {}: {e}", path.display())));
    }
    if let Err(e) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(Error::fatal(format!("replacing synthetic state {}: {e}", path.display())));
    }
    if let Err(e) = File::open(dir).and_then(|d| d.sync_all()) {
        return Err(Error::new(
            ErrorClass::CommitUnknown,
            format!("synthetic state {} was replaced but not synced: {e}", path.display()),
        ));
    }
    Ok(())
}

impl Sink for SyntheticSink {
    fn check(&self, _cancel: &Cancel) -> Result<()> {
        if let Some(path) = &self.path {
            if let Some(parent) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
                if !parent.is_dir() {
                    return Err(Error::config(format!(
                        "synthetic state directory {} does not exist",
                        parent.display()
                    )));
                }
            }
            load_file(path)?;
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
        {
            let mut inner = self.shared.inner.lock().expect("state lock");
            if inner.lock_depth == 0 {
                if let Some(path) = &self.path {
                    let lock_path = path.with_extension("json.lock");
                    let file = File::create(&lock_path).map_err(|e| {
                        Error::fatal(format!("locking {}: {e}", lock_path.display()))
                    })?;
                    file.try_lock().map_err(|_| {
                        Error::new(
                            ErrorClass::Transient,
                            format!("synthetic state {} is locked by another run", path.display()),
                        )
                    })?;
                    inner.lock_file = Some(file);
                }
            }
            inner.lock_depth += 1;
        }
        // Clear a replace left half-committed by a dead run: it never became visible.
        let mut state = self.load()?;
        let mut cleared = false;
        for target in state.targets.values_mut() {
            if target.pending.as_ref().is_some_and(|p| p.run_id != run_id) {
                target.pending = None;
                cleared = true;
            }
        }
        if cleared {
            self.save(&state)?;
        }
        Ok(Box::new(SyntheticTarget {
            pipeline: pipeline.to_string(),
            run_id: run_id.to_string(),
            streams: streams.to_vec(),
            sink: SyntheticSink { path: self.path.clone(), shared: self.shared.clone() },
            loads: Mutex::new(Vec::new()),
            staging: Arc::new(Mutex::new(Staging::default())),
        }))
    }
}

struct SyntheticTarget {
    pipeline: String,
    run_id: String,
    streams: Vec<StreamId>,
    sink: SyntheticSink,
    loads: Mutex<Vec<StreamLoad>>,
    staging: Arc<Mutex<Staging>>,
}

impl Drop for SyntheticTarget {
    fn drop(&mut self) {
        let mut inner = self.sink.shared.inner.lock().expect("state lock");
        inner.lock_depth = inner.lock_depth.saturating_sub(1);
        if inner.lock_depth == 0 {
            inner.lock_file = None;
        }
    }
}

#[derive(Default)]
struct Staging {
    /// By (stream, chunk).
    parts: BTreeMap<(usize, u32), Staged>,
    order: u64,
}

#[derive(Default, Clone)]
pub(crate) struct Staged {
    count: u64,
    checksum: u128,
    rows: Vec<StagedRow>,
}

#[derive(Clone)]
struct StagedRow {
    key: Option<String>,
    row_hash: u128,
    deleted: bool,
    seq: i64,
    dedup: Option<CursorValue>,
    order: u64,
}

fn target_key(id: &StreamId) -> String {
    match &id.namespace {
        Some(namespace) => format!("{namespace}.{}", id.name),
        None => id.name.clone(),
    }
}

impl Target for SyntheticTarget {
    fn status(&self) -> Result<Vec<TargetStatus>> {
        let state = self.sink.load()?;
        Ok(self
            .streams
            .iter()
            .map(|id| match state.targets.get(&target_key(id)) {
                None => TargetStatus { schema: None, last_commit: None },
                Some(target) => TargetStatus {
                    schema: target.schema.clone(),
                    last_commit: target
                        .receipts
                        .iter()
                        .rev()
                        .find(|r| r.pipeline == self.pipeline)
                        .map(|r| r.receipt.clone()),
                },
            })
            .collect())
    }

    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>> {
        let state = self.sink.load()?;
        Ok(self
            .streams
            .iter()
            .map(|id| {
                state.targets.get(&target_key(id)).and_then(|target| {
                    target
                        .receipts
                        .iter()
                        .rev()
                        .find(|r| {
                            r.pipeline == self.pipeline
                                && r.receipt.run_id == run_id
                                && r.receipt.chunk == chunk
                        })
                        .map(|r| r.receipt.clone())
                })
            })
            .collect())
    }

    fn prepare(&self, streams: &[StreamLoad], _schemas: &[SchemaRef]) -> Result<()> {
        for load in streams {
            if load.mode == WriteMode::Merge && load.key.is_empty() {
                return Err(Error::config("merge needs a key"));
            }
            for key in &load.key {
                if load.schema.fields.iter().all(|f| &f.name != key) {
                    return Err(Error::config(format!("key column {key:?} is not in the load")));
                }
            }
        }
        *self.loads.lock().expect("target lock") = streams.to_vec();
        Ok(())
    }

    fn writer(&self, slot: Slot, _cancel: &Cancel) -> Result<Box<dyn StageWriter>> {
        let loads = self.loads.lock().expect("target lock");
        let load = loads
            .get(slot.stream as usize)
            .ok_or_else(|| Error::fatal(format!("no load prepared for stream {}", slot.stream)))?
            .clone();
        Ok(Box::new(SyntheticWriter {
            slot,
            load,
            staging: self.staging.clone(),
            staged: Staged::default(),
            order: 0,
        }))
    }

    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>> {
        let loads = self.loads.lock().expect("target lock").clone();
        let mut staging = self.staging.lock().expect("staging lock");
        // Verify every count before anything is applied or unstaged, so a refused commit
        // changes nothing and can be retried with the right counts.
        for (i, id) in self.streams.iter().enumerate() {
            let staged = staging.parts.get(&(i, spec.chunk)).map(|s| s.count).unwrap_or(0);
            let expected = spec.streams.get(i).map(|s| s.staged_rows).unwrap_or(0);
            if staged != expected {
                return Err(Error::fatal(format!(
                    "target {}: staged {staged} rows, commit says {expected}",
                    target_key(id)
                )));
            }
        }
        let mut state = self.sink.load()?;
        let receipts = spec.receipts(&self.run_id);
        for (i, id) in self.streams.iter().enumerate() {
            let load = loads.get(i).ok_or_else(|| Error::fatal("commit before prepare"))?.clone();
            let staged = staging.parts.get(&(i, spec.chunk)).cloned().unwrap_or_default();
            let entry = state.targets.entry(target_key(id)).or_default();
            apply(entry, &load, &staged, spec, &self.run_id)?;
            entry.receipts.push(StoredReceipt {
                pipeline: self.pipeline.clone(),
                receipt: receipts[i].clone(),
            });
            if entry.receipts.len() > 1000 {
                entry.receipts.drain(..entry.receipts.len() - 1000);
            }
        }
        self.sink.save(&state)?;
        for i in 0..self.streams.len() {
            staging.parts.remove(&(i, spec.chunk));
        }
        Ok(receipts)
    }

    fn abort(&self) {
        *self.staging.lock().expect("staging lock") = Staging::default();
    }
}

struct SyntheticWriter {
    slot: Slot,
    load: StreamLoad,
    staging: Arc<Mutex<Staging>>,
    staged: Staged,
    order: u64,
}

impl StageWriter for SyntheticWriter {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        let fields = &self.load.schema.fields;
        let column = |name: &str| batch.column_by_name(name);
        let deleted = if self.load.changes { column(DELETED) } else { None };
        let seq = if self.load.changes { column(SEQUENCE) } else { None };
        let keyed =
            !self.load.key.is_empty() || self.load.mode == WriteMode::Merge || self.load.changes;
        for row in 0..batch.num_rows() {
            let mut row_hash = 0u128;
            let mut cells: BTreeMap<&str, (Vec<u8>, bool)> = BTreeMap::new();
            for field in fields {
                let (bytes, null) = match column(&field.name) {
                    Some(array) => cell(array, row, Some(&field.ty)),
                    None => (vec![0], true),
                };
                row_hash ^= hash128(&field.name, &bytes);
                cells.insert(&field.name, (bytes, null));
            }
            self.staged.count += 1;
            self.staged.checksum ^= row_hash;
            if keyed {
                let key = if self.load.key.iter().any(|k| cells[k.as_str()].1) {
                    None
                } else {
                    let mut bytes = Vec::new();
                    for k in &self.load.key {
                        bytes.extend_from_slice(&cells[k.as_str()].0);
                        bytes.push(0xff);
                    }
                    Some(hex(hash128("key", &bytes)))
                };
                self.order += 1;
                self.staged.rows.push(StagedRow {
                    key,
                    row_hash,
                    deleted: deleted
                        .and_then(|a| a.as_any().downcast_ref::<BooleanArray>())
                        .is_some_and(|a| a.is_valid(row) && a.value(row)),
                    seq: seq
                        .and_then(|a| a.as_any().downcast_ref::<Int64Array>())
                        .map(|a| if a.is_valid(row) { a.value(row) } else { 0 })
                        .unwrap_or(0),
                    dedup: self.load.dedup_cursor.as_ref().and_then(|name| {
                        let field = fields.iter().find(|f| &f.name == name)?;
                        let array = column(name)?;
                        cursor_cell(array, row, &field.ty)
                    }),
                    order: self.order,
                });
            }
        }
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<u64> {
        let count = self.staged.count;
        {
            let mut staging = self.staging.lock().expect("staging lock");
            // Keep one order across writers of a chunk: later finishers stage later rows.
            let base = staging.order;
            let part =
                staging.parts.entry((self.slot.stream as usize, self.slot.chunk)).or_default();
            part.count += self.staged.count;
            part.checksum ^= self.staged.checksum;
            for mut row in self.staged.rows.clone() {
                row.order += base;
                part.rows.push(row);
            }
            staging.order += self.order;
        }
        Ok(count)
    }
}

fn apply(
    entry: &mut TargetState,
    load: &StreamLoad,
    staged: &Staged,
    spec: &CommitSpec,
    run_id: &str,
) -> Result<()> {
    match load.mode {
        WriteMode::Append => {
            entry.schema = Some(merged_schema(entry.schema.take(), load));
            entry.history = load.changes;
            if load.changes {
                entry.rows += staged.count;
                entry.checksum = hex(unhex(&entry.checksum) ^ staged.checksum);
                entry.keys_complete = false;
                entry.keys.clear();
                entry.key = load.key.clone();
            } else {
                let was_empty = entry.rows == 0;
                entry.rows += staged.count;
                entry.checksum = hex(unhex(&entry.checksum) ^ staged.checksum);
                if !load.key.is_empty()
                    && (was_empty || (entry.keys_complete && entry.key == load.key))
                {
                    entry.key = load.key.clone();
                    entry.keys_complete = true;
                    for row in &staged.rows {
                        if let Some(key) = &row.key {
                            let e = entry
                                .keys
                                .entry(key.clone())
                                .or_insert(KeyEntry { row: hex(row.row_hash), count: 0 });
                            e.row = hex(row.row_hash);
                            e.count += 1;
                        }
                    }
                } else if staged.count > 0 {
                    entry.keys_complete = false;
                }
            }
        }
        WriteMode::Replace => {
            entry.schema = Some(load.schema.clone());
            entry.history = false;
            if load.chunks && !spec.last {
                let pending = match entry.pending.take() {
                    Some(p) if p.run_id == run_id && spec.chunk > 0 => p,
                    _ => Pending {
                        run_id: run_id.to_string(),
                        rows: 0,
                        checksum: hex(0),
                        key: load.key.clone(),
                        keys_complete: !load.key.is_empty(),
                        keys: BTreeMap::new(),
                    },
                };
                let mut pending = pending;
                pending.rows += staged.count;
                pending.checksum = hex(unhex(&pending.checksum) ^ staged.checksum);
                if pending.key == load.key && pending.keys_complete {
                    for row in &staged.rows {
                        if let Some(key) = &row.key {
                            let e = pending
                                .keys
                                .entry(key.clone())
                                .or_insert(KeyEntry { row: hex(row.row_hash), count: 0 });
                            e.row = hex(row.row_hash);
                            e.count += 1;
                        }
                    }
                } else if staged.count > 0 {
                    pending.keys_complete = false;
                }
                entry.pending = Some(pending);
            } else {
                let base = match entry.pending.take() {
                    Some(p) if p.run_id == run_id && spec.chunk > 0 => p,
                    _ => Pending {
                        run_id: run_id.to_string(),
                        rows: 0,
                        checksum: hex(0),
                        key: load.key.clone(),
                        keys_complete: !load.key.is_empty(),
                        keys: BTreeMap::new(),
                    },
                };
                entry.rows = base.rows + staged.count;
                entry.checksum = hex(unhex(&base.checksum) ^ staged.checksum);
                entry.key = load.key.clone();
                entry.keys = base.keys;
                entry.keys_complete = base.keys_complete && base.key == load.key;
                if entry.keys_complete {
                    for row in &staged.rows {
                        if let Some(key) = &row.key {
                            let e = entry
                                .keys
                                .entry(key.clone())
                                .or_insert(KeyEntry { row: hex(row.row_hash), count: 0 });
                            e.row = hex(row.row_hash);
                            e.count += 1;
                        }
                    }
                }
                if load.key.is_empty() && entry.rows > 0 {
                    entry.keys_complete = false;
                    entry.keys.clear();
                }
            }
        }
        WriteMode::Merge => {
            if entry.rows > 0 && !(entry.keys_complete && entry.key == load.key) {
                return Err(Error::config(
                    "the synthetic state for this target does not hold its keys (an earlier \
                     load had none, or a different key), so merge cannot tell inserts from \
                     updates; replace the target or delete the state file",
                ));
            }
            entry.schema = Some(merged_schema(entry.schema.take(), load));
            entry.history = false;
            entry.key = load.key.clone();
            entry.keys_complete = true;
            // One winner per key: highest sequence for changes, highest dedup cursor otherwise,
            // then the latest staged.
            let mut winners: BTreeMap<String, &StagedRow> = BTreeMap::new();
            for row in &staged.rows {
                let Some(key) = &row.key else {
                    return Err(Error::new(ErrorClass::BadData, "a merge row has a null key"));
                };
                let better = match winners.get(key) {
                    None => true,
                    Some(old) => {
                        if load.changes {
                            (row.seq, row.order) > (old.seq, old.order)
                        } else {
                            match (&row.dedup, &old.dedup) {
                                (Some(a), Some(b)) => match cursor_cmp(a, b) {
                                    Some(std::cmp::Ordering::Greater) => true,
                                    Some(std::cmp::Ordering::Equal) => row.order > old.order,
                                    _ => false,
                                },
                                _ => row.order > old.order,
                            }
                        }
                    }
                };
                if better {
                    winners.insert(key.clone(), row);
                }
            }
            let mut checksum = unhex(&entry.checksum);
            for (key, row) in winners {
                match (row.deleted, entry.keys.remove(&key)) {
                    (true, Some(old)) => {
                        entry.rows -= old.count;
                        // The checksum folds each stored row once per key; duplicates under one
                        // key were folded per row on append, so fold the stored hash per count.
                        for _ in 0..old.count {
                            checksum ^= unhex(&old.row);
                        }
                    }
                    (true, None) => {}
                    (false, Some(old)) => {
                        for _ in 0..old.count {
                            checksum ^= unhex(&old.row);
                        }
                        checksum ^= row.row_hash;
                        entry.rows = entry.rows - old.count + 1;
                        entry.keys.insert(key, KeyEntry { row: hex(row.row_hash), count: 1 });
                    }
                    (false, None) => {
                        checksum ^= row.row_hash;
                        entry.rows += 1;
                        entry.keys.insert(key, KeyEntry { row: hex(row.row_hash), count: 1 });
                    }
                }
            }
            entry.checksum = hex(checksum);
        }
    }
    Ok(())
}

/// The stored schema after a load: alter first, then any column the load has that it does not.
fn merged_schema(existing: Option<Schema>, load: &StreamLoad) -> Schema {
    let Some(mut schema) = existing else { return load.schema.clone() };
    for change in &load.alter {
        match change {
            SchemaChange::AddColumn { field } => {
                if schema.fields.iter().all(|f| f.name != field.name) {
                    schema.fields.push(field.clone());
                }
            }
            SchemaChange::Widen { column, to } => {
                if let Some(f) = schema.fields.iter_mut().find(|f| &f.name == column) {
                    f.ty = to.clone();
                }
            }
            SchemaChange::AllowNull { column } => {
                if let Some(f) = schema.fields.iter_mut().find(|f| &f.name == column) {
                    f.nullable = true;
                }
            }
        }
    }
    for field in &load.schema.fields {
        if schema.fields.iter().all(|f| f.name != field.name) {
            let mut field = field.clone();
            field.nullable = true;
            schema.fields.push(field);
        }
    }
    schema
}

pub fn hex(v: u128) -> String {
    format!("{v:032x}")
}

pub fn unhex(s: &str) -> u128 {
    u128::from_str_radix(s, 16).unwrap_or(0)
}

/// Two independent 64-bit hashes, so a collision needs both to collide.
fn hash128(name: &str, bytes: &[u8]) -> u128 {
    let a = hash64(bytes, hash64(name.as_bytes(), 0xa5a5));
    let b = hash64(bytes, splitmix(hash64(name.as_bytes(), 0x5a5a)));
    (u128::from(a) << 64) | u128::from(b)
}

/// A cell as canonical bytes, and whether it is null. Numbers are normalised so widening a
/// column (int to decimal, a larger scale) does not change the hash of the same value.
fn cell(array: &ArrayRef, row: usize, ty: Option<&ColumnType>) -> (Vec<u8>, bool) {
    if array.is_null(row) {
        return (vec![0], true);
    }
    let any = array.as_any();
    let bytes = match array.data_type() {
        DataType::Boolean => {
            vec![1, u8::from(any.downcast_ref::<BooleanArray>().unwrap().value(row))]
        }
        DataType::Int16 => {
            numeric(i128::from(any.downcast_ref::<Int16Array>().unwrap().value(row)), 0)
        }
        DataType::Int32 => {
            numeric(i128::from(any.downcast_ref::<Int32Array>().unwrap().value(row)), 0)
        }
        DataType::Int64 => {
            numeric(i128::from(any.downcast_ref::<Int64Array>().unwrap().value(row)), 0)
        }
        DataType::Float32 => {
            float_bytes(f64::from(any.downcast_ref::<Float32Array>().unwrap().value(row)))
        }
        DataType::Float64 => float_bytes(any.downcast_ref::<Float64Array>().unwrap().value(row)),
        DataType::Decimal128(_, scale) => {
            numeric(any.downcast_ref::<Decimal128Array>().unwrap().value(row), i32::from(*scale))
        }
        DataType::Utf8 => {
            let text = any.downcast_ref::<StringArray>().unwrap().value(row);
            match ty {
                Some(ColumnType::NumericText) => match crate::config::parse_decimal(text, 38) {
                    Some(v) => numeric(v, 38),
                    None => tagged(2, text.as_bytes()),
                },
                _ => tagged(2, text.as_bytes()),
            }
        }
        DataType::Binary => tagged(3, any.downcast_ref::<BinaryArray>().unwrap().value(row)),
        DataType::Date32 => {
            tagged(4, &any.downcast_ref::<Date32Array>().unwrap().value(row).to_le_bytes())
        }
        DataType::Time64(_) => tagged(
            5,
            &any.downcast_ref::<Time64MicrosecondArray>().unwrap().value(row).to_le_bytes(),
        ),
        DataType::Timestamp(_, _) => tagged(
            6,
            &any.downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row).to_le_bytes(),
        ),
        DataType::FixedSizeBinary(_) => {
            tagged(7, any.downcast_ref::<FixedSizeBinaryArray>().unwrap().value(row))
        }
        other => tagged(9, format!("{other:?}").as_bytes()),
    };
    (bytes, false)
}

fn tagged(tag: u8, bytes: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend_from_slice(bytes);
    out
}

/// `mantissa * 10^-scale`, trailing zeros removed.
fn numeric(mut mantissa: i128, mut scale: i32) -> Vec<u8> {
    if mantissa == 0 {
        scale = 0;
    }
    while mantissa % 10 == 0 && mantissa != 0 {
        mantissa /= 10;
        scale -= 1;
    }
    let mut out = vec![8];
    out.extend_from_slice(&mantissa.to_le_bytes());
    out.extend_from_slice(&scale.to_le_bytes());
    out
}

fn float_bytes(v: f64) -> Vec<u8> {
    let v = if v == 0.0 {
        0.0
    } else if v.is_nan() {
        f64::NAN
    } else {
        v
    };
    tagged(10, &v.to_bits().to_le_bytes())
}

fn cursor_cell(array: &ArrayRef, row: usize, ty: &ColumnType) -> Option<CursorValue> {
    if array.is_null(row) {
        return None;
    }
    let any = array.as_any();
    Some(match ty {
        ColumnType::Int16 => {
            CursorValue::Int(i64::from(any.downcast_ref::<Int16Array>()?.value(row)))
        }
        ColumnType::Int32 => {
            CursorValue::Int(i64::from(any.downcast_ref::<Int32Array>()?.value(row)))
        }
        ColumnType::Int64 => CursorValue::Int(any.downcast_ref::<Int64Array>()?.value(row)),
        ColumnType::Date => CursorValue::Date(any.downcast_ref::<Date32Array>()?.value(row)),
        ColumnType::Timestamp { utc } => CursorValue::TimestampMicros {
            micros: any.downcast_ref::<TimestampMicrosecondArray>()?.value(row),
            utc: *utc,
        },
        ColumnType::Decimal { scale, .. } => CursorValue::Decimal(crate::generate::decimal_text(
            any.downcast_ref::<Decimal128Array>()?.value(row),
            *scale,
        )),
        ColumnType::NumericText => {
            CursorValue::Decimal(any.downcast_ref::<StringArray>()?.value(row).to_string())
        }
        ColumnType::Text => {
            CursorValue::Text(any.downcast_ref::<StringArray>()?.value(row).to_string())
        }
        _ => return None,
    })
}

// Decimal comparison is used through cursor_cmp; keep the import honest if that changes.
#[allow(dead_code)]
fn _decimal_cmp(a: &str, b: &str) -> Option<std::cmp::Ordering> {
    decimal_cmp(a, b)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::json;

    pub(crate) fn load(mode: WriteMode, key: &[&str], changes: bool) -> StreamLoad {
        StreamLoad {
            schema: Schema {
                fields: vec![
                    elver_sdk::protocol::Field::new("id", ColumnType::Int64, false),
                    elver_sdk::protocol::Field::new("v", ColumnType::Text, true),
                ],
            },
            mode,
            key: key.iter().map(|k| k.to_string()).collect(),
            changes,
            alter: vec![],
            dedup_cursor: None,
            errors: false,
            chunks: false,
        }
    }

    pub(crate) fn staged(rows: &[(u64, bool)]) -> Staged {
        let mut out = Staged::default();
        for (i, (id, deleted)) in rows.iter().enumerate() {
            let row_hash = hash128("id", &id.to_le_bytes());
            out.count += 1;
            out.checksum ^= row_hash;
            out.rows.push(StagedRow {
                key: Some(hex(hash128("key", &id.to_le_bytes()))),
                row_hash,
                deleted: *deleted,
                seq: i as i64 + 1,
                dedup: None,
                order: i as u64 + 1,
            });
        }
        out
    }

    pub(crate) fn spec(chunk: u32, last: bool) -> CommitSpec {
        CommitSpec {
            chunk,
            last,
            streams: vec![elver_sdk::protocol::StreamCommit { staged_rows: 0, state: json!(null) }],
        }
    }

    #[test]
    fn write_modes_move_counts_and_keys() {
        let mut entry = TargetState::default();
        apply(
            &mut entry,
            &load(WriteMode::Append, &["id"], false),
            &staged(&[(1, false), (2, false)]),
            &spec(0, true),
            "r1",
        )
        .unwrap();
        assert_eq!(entry.rows, 2);
        // Merge updates one, inserts one, deletes one.
        apply(
            &mut entry,
            &load(WriteMode::Merge, &["id"], true),
            &staged(&[(2, false), (3, false), (1, true)]),
            &spec(0, true),
            "r2",
        )
        .unwrap();
        assert_eq!(entry.rows, 2);
        assert_eq!(entry.keys.len(), 2);
        // Replace resets.
        apply(
            &mut entry,
            &load(WriteMode::Replace, &["id"], false),
            &staged(&[(9, false)]),
            &spec(0, true),
            "r3",
        )
        .unwrap();
        assert_eq!(entry.rows, 1);
        assert_eq!(entry.keys.len(), 1);
    }

    #[test]
    fn merge_without_keys_refuses() {
        let mut entry = TargetState::default();
        apply(
            &mut entry,
            &load(WriteMode::Append, &[], false),
            &staged(&[(1, false)]),
            &spec(0, true),
            "r1",
        )
        .unwrap();
        let e = apply(
            &mut entry,
            &load(WriteMode::Merge, &["id"], false),
            &staged(&[(1, false)]),
            &spec(0, true),
            "r2",
        )
        .unwrap_err();
        assert!(e.message.contains("does not hold its keys"), "{}", e.message);
    }

    #[test]
    fn corrupt_state_fails_clearly() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        std::fs::write(&path, "not json").unwrap();
        let e = load_file(&path).unwrap_err();
        assert!(e.message.contains("corrupt"), "{}", e.message);
    }

    #[test]
    fn state_round_trips_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let mut state = State { version: 1, targets: BTreeMap::new() };
        state.targets.insert("t".into(), TargetState { rows: 3, ..Default::default() });
        save_file(&path, &state).unwrap();
        assert_eq!(load_file(&path).unwrap().targets["t"].rows, 3);
    }
}

#[cfg(test)]
mod more_tests {
    use super::tests::*;
    use super::*;
    use elver_sdk::protocol::Field;
    use serde_json::json;

    #[test]
    fn append_changes_is_a_history() {
        let mut entry = TargetState::default();
        apply(
            &mut entry,
            &load(WriteMode::Append, &["id"], true),
            &staged(&[(1, false), (1, true)]),
            &spec(0, true),
            "r1",
        )
        .unwrap();
        assert_eq!(entry.rows, 2);
        assert!(entry.history);
        assert!(!entry.keys_complete);
    }

    #[test]
    fn replace_chunks_stage_until_the_last() {
        let mut entry = TargetState::default();
        let mut chunked = load(WriteMode::Replace, &["id"], false);
        chunked.chunks = true;
        apply(&mut entry, &chunked, &staged(&[(1, false)]), &spec(0, false), "r1").unwrap();
        assert_eq!(entry.rows, 0);
        assert!(entry.pending.is_some());
        apply(&mut entry, &chunked, &staged(&[(2, false)]), &spec(1, true), "r1").unwrap();
        assert_eq!(entry.rows, 2);
        assert!(entry.pending.is_none());
        // A chunk from another run does not join the pending replace.
        apply(&mut entry, &chunked, &staged(&[(3, false)]), &spec(0, false), "r2").unwrap();
        apply(&mut entry, &chunked, &staged(&[(4, false)]), &spec(1, true), "r3").unwrap();
        assert_eq!(entry.rows, 1);
    }

    #[test]
    fn merge_dedup_and_null_key() {
        let mut entry = TargetState::default();
        apply(
            &mut entry,
            &load(WriteMode::Append, &["id"], false),
            &staged(&[(1, false)]),
            &spec(0, true),
            "r1",
        )
        .unwrap();
        let mut merge = load(WriteMode::Merge, &["id"], false);
        merge.dedup_cursor = Some("id".into());
        let mut rows = staged(&[(1, false), (1, false)]);
        rows.rows[0].dedup = Some(CursorValue::Int(5));
        rows.rows[1].dedup = Some(CursorValue::Int(3));
        apply(&mut entry, &merge, &rows, &spec(0, true), "r2").unwrap();
        assert_eq!(entry.rows, 1);
        let mut null_key = staged(&[(2, false)]);
        null_key.rows[0].key = None;
        let e = apply(&mut entry, &merge, &null_key, &spec(0, true), "r3").unwrap_err();
        assert_eq!(e.class, ErrorClass::BadData);
        // Deleting a key that is not there is a no-op.
        apply(
            &mut entry,
            &load(WriteMode::Merge, &["id"], true),
            &staged(&[(99, true)]),
            &spec(0, true),
            "r4",
        )
        .unwrap();
        assert_eq!(entry.rows, 1);
    }

    #[test]
    fn alter_widens_and_allows_null() {
        let existing = Schema { fields: vec![Field::new("id", ColumnType::Int32, false)] };
        let mut load = load(WriteMode::Append, &["id"], false);
        load.alter = vec![
            SchemaChange::Widen { column: "id".into(), to: ColumnType::Int64 },
            SchemaChange::AllowNull { column: "id".into() },
            SchemaChange::AddColumn { field: Field::new("w", ColumnType::Text, true) },
        ];
        let schema = merged_schema(Some(existing), &load);
        assert_eq!(schema.fields[0].ty, ColumnType::Int64);
        assert!(schema.fields[0].nullable);
        assert!(schema.fields.iter().any(|f| f.name == "w"));
        assert!(schema.fields.iter().any(|f| f.name == "v" && f.nullable));
    }

    #[test]
    fn hashes_normalise_numbers() {
        assert_eq!(numeric(500, 2), numeric(5, 0));
        assert_eq!(numeric(0, 5), numeric(0, 0));
        assert_eq!(float_bytes(-0.0), float_bytes(0.0));
        assert_eq!(
            hex(unhex("000000000000000000000000000000ff")),
            "000000000000000000000000000000ff"
        );
        assert_eq!(unhex("junk"), 0);
        let _ = json!(null);
    }
}
