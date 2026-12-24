//! Writing: every load is prepared out of sight and becomes visible by one rename.
//!
//! # How a commit works
//!
//! For a target `out/orders` everything private is in `out/.elver/orders/`, on the same file
//! system:
//!
//! - `lock` is locked by the run that is loading. The system releases it when that process ends.
//! - `stage/` holds the rows of the current load.
//! - `state.json` holds the receipts, the state they carry and the columns.
//!
//! Data and receipt must become visible together, but a rename moves only one name. So the receipt
//! comes first, as `next.json`, which does not count yet: it names the staged file that belongs to
//! it. Then that file is renamed to its place. This is the commit, and it does two things at once:
//! readers see the data, and the staged file is gone. **`next.json` counts exactly if the staged
//! file it names is gone.** After that, and after a crash by the next run that takes the lock,
//! `next.json` is renamed to `state.json`. Someone may move or delete the data right after the
//! commit without making it look as if there was none. Everything is synced to disk before the
//! step that depends on it, so this also holds after a power failure.
//!
//! What is renamed is a file for append and for a single file. To replace a folder it is a new
//! folder that swaps places with the old one.

use crate::settings::{uncompressed, Compress, Place};
use crate::write::{compress, Target as Column};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::*;
use elver_sdk::{Cancel, StageWriter, Target};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{ErrorKind, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

/// Text collected by a lane before it is written.
const BLOCK: usize = 1 << 20;
/// Receipts kept. Only the outcome of the latest commits is ever in doubt.
const RECEIPTS: usize = 20;
const HOME: &str = ".elver";

/// How rows are written in one format. All of it is text, or can at least be cut anywhere between
/// two rows, because lanes write blocks of rows in any order.
pub trait Format: Clone + Send + Sync + 'static {
    /// For messages, like `CSV`.
    const NAME: &'static str;
    /// The endings of such files, like `.csv`.
    const ENDINGS: &'static [&'static str];
    /// A file says once which columns all its rows have.
    const HEADER: bool;

    /// The ending of new files in a folder, one of [`ENDINGS`](Self::ENDINGS).
    fn ending(&self) -> &'static str;

    /// Appends what comes before the first row.
    fn start(&self, names: &[String], out: &mut Vec<u8>);

    /// What stands between two rows, apart from what every row ends with.
    fn between(&self) -> &'static [u8] {
        b""
    }

    /// What comes after the last row.
    fn end(&self) -> &'static [u8] {
        b""
    }

    /// Appends all rows of a batch, with [`between`](Self::between) in front of each unless `out`
    /// is empty. Calls `full` after each row, which may take what is there.
    fn rows(
        &self,
        names: &[String],
        batch: &RecordBatch,
        columns: &[Column],
        out: &mut Vec<u8>,
        full: impl FnMut(&mut Vec<u8>) -> Result<()>,
    ) -> Result<()>;
}

/// A sink for files of one format.
pub struct Files<F> {
    pub place: Place,
    pub format: F,
}

/// What is known about a target.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct State {
    stream: Option<StreamId>,
    schema: Option<Schema>,
    /// The latest last.
    receipts: Vec<CommitReceipt>,
    /// Number of the newest file in a folder.
    sequence: u64,
    /// The staged file, relative to `stage/`, whose disappearance is the commit of this state.
    staged: Option<PathBuf>,
}

/// Chunks of a replace that are committed but not visible yet.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Pending {
    run_id: String,
    schema: Schema,
    /// Relative to `stage/`.
    files: Vec<PathBuf>,
    receipts: Vec<CommitReceipt>,
}

/// How the rows of the current load are written.
struct Load {
    mode: WriteMode,
    schema: Schema,
    names: Arc<Vec<String>>,
    columns: Arc<Vec<Column>>,
    altered: bool,
}

/// The file one chunk is staged in. All lanes share it, each writing whole blocks of rows.
struct Stage {
    path: PathBuf,
    file: File,
    end: Mutex<End>,
    rows: AtomicU64,
    /// A lane gave up, and its rows are somewhere in the file.
    broken: AtomicBool,
    compression: Compress,
    /// What stands between two blocks, compressed.
    between: Vec<u8>,
}

/// Where the next block goes.
struct End {
    at: u64,
    /// Rows come before it, in this file or in one that it will be joined to.
    rows: bool,
    /// The end of the file is written.
    complete: bool,
}

struct Locked<F> {
    config: Place,
    format: F,
    run_id: String,
    stream: StreamId,
    /// The name used in file names.
    name: String,
    target: PathBuf,
    home: PathBuf,
    state: Mutex<State>,
    pending: Mutex<Option<Pending>>,
    load: Mutex<Option<Load>>,
    stages: Mutex<HashMap<u32, Arc<Stage>>>,
    _lock: File,
}

trait Context<T> {
    fn at(self, path: &Path) -> Result<T>;
}
impl<T> Context<T> for std::io::Result<T> {
    fn at(self, path: &Path) -> Result<T> {
        self.map_err(|e| Error::from(e).context(path.display()))
    }
}

/// Makes the names in a folder survive a power failure.
fn sync(folder: &Path) -> Result<()> {
    File::open(folder).and_then(|f| f.sync_all()).at(folder)
}

/// The folder a path is in, which for a bare name is the current one.
fn parent(path: &Path) -> &Path {
    path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."))
}

fn load<T: DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    match fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| Error::fatal(format!("{} is damaged", path.display()))),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).at(path),
    }
}

/// All of it or nothing, even after a power failure.
fn store(path: &Path, value: &impl Serialize) -> Result<()> {
    let new = path.with_extension("new");
    let bytes = serde_json::to_vec(value).map_err(|e| Error::fatal(e.to_string()))?;
    let mut file = File::create(&new).at(&new)?;
    file.write_all(&bytes).and_then(|()| file.sync_all()).at(&new)?;
    fs::rename(&new, path).at(path)?;
    sync(parent(path))
}

fn remove(path: &Path) -> Result<()> {
    let removed = match fs::symlink_metadata(path) {
        Ok(m) if m.is_dir() => fs::remove_dir_all(path),
        Ok(_) => fs::remove_file(path),
        Err(e) => Err(e),
    };
    match removed {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        other => other.at(path),
    }
}

/// A stream's name as one file name. Different names must stay different.
fn file_name(stream: &StreamId) -> String {
    let safe = |part: &str, dot: bool| {
        let mut out = String::new();
        for (i, c) in part.chars().enumerate() {
            if c == '/' || c == '%' || c.is_control() || (c == '.' && (dot || i == 0)) {
                out += &format!("%{:02X}", u32::from(c));
            } else {
                out.push(c);
            }
        }
        out
    };
    match &stream.namespace {
        Some(space) => format!("{}.{}", safe(space, true), safe(&stream.name, false)),
        None => safe(&stream.name, false),
    }
}

impl<F: Format> elver_sdk::Sink for Files<F> {
    fn check(&self, _: &Cancel) -> Result<()> {
        let target = self.place.target("check");
        let mut folder = parent(&target);
        while !folder.exists() {
            folder = parent(folder);
        }
        if !folder.is_dir() {
            return Err(Error::config(format!("{} is not a folder", folder.display())));
        }
        let probe = folder.join(format!("{HOME}-check-{}", std::process::id()));
        File::create(&probe)
            .map_err(|e| Error::config(format!("cannot write to {}: {e}", folder.display())))?;
        remove(&probe)
    }

    fn lock(
        &self,
        _: &str,
        streams: &[StreamId],
        run_id: &str,
        _: &Cancel,
    ) -> Result<Box<dyn Target>> {
        let [stream] = streams else {
            return Err(Error::fatal("only one target can be locked at a time"));
        };
        let config = self.place.clone();
        let name = file_name(stream);
        let mut target = config.target(&name);
        if fs::symlink_metadata(&target).is_ok_and(|m| m.is_symlink()) {
            // Replace what the link points at, not the link.
            target = fs::canonicalize(&target).at(&target)?;
        }
        if fs::metadata(&target).is_ok_and(|m| m.is_dir() == config.one_file) {
            let expected = if config.one_file { "a file" } else { "a folder" };
            let why = format!("{} is in the way: it is not {expected}", target.display());
            return Err(Error::config(why));
        }
        let own = target.file_name().ok_or_else(|| Error::config("path has no file name"))?;
        let home = parent(&target).join(HOME).join(own);
        fs::create_dir_all(home.join("stage")).at(&home)?;
        let path = home.join("lock");
        let lock = OpenOptions::new().create(true).append(true).open(&path).at(&path)?;
        lock.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => {
                let why = format!("another run is loading {}", target.display());
                Error::new(ErrorClass::Transient, why)
            }
            TryLockError::Error(e) => Error::from(e).context(path.display()),
        })?;

        let mut locked = Locked {
            format: self.format.clone(),
            config,
            run_id: run_id.into(),
            stream: stream.clone(),
            name,
            target,
            home,
            state: Mutex::default(),
            pending: Mutex::default(),
            load: Mutex::default(),
            stages: Mutex::default(),
            _lock: lock,
        };
        locked.recover()?;
        Ok(Box::new(locked))
    }
}

impl<F: Format> Locked<F> {
    fn stage(&self) -> PathBuf {
        self.home.join("stage")
    }

    /// Finishes or forgets what the last run left, and reads the state.
    fn recover(&mut self) -> Result<()> {
        let next = self.home.join("next.json");
        if let Some(State { staged: Some(staged), .. }) = load(&next)? {
            if self.stage().join(staged).try_exists().at(&next)? {
                // Before the staged file goes, or its absence would look like a commit.
                remove(&next)?;
                sync(&self.home)?;
            } else {
                self.sync_target()?;
                self.settle()?;
            }
        }
        let state: State = load(&self.home.join("state.json"))?.unwrap_or_default();
        // If someone deleted the whole target, its state must not outlive it, or an incremental
        // load would go on as if the rows were still there.
        if self.target.try_exists().at(&self.target)? {
            if let Some(other) = state.stream.as_ref().filter(|s| **s != self.stream) {
                return Err(Error::config(format!(
                    "{} holds stream {:?}; put {{stream}} in the path to give each its own file",
                    self.target.display(),
                    other.name
                )));
            }
            self.state = Mutex::new(state);
        }
        let pending: Option<Pending> = load(&self.stage().join("chunks.json"))?;
        self.pending = Mutex::new(pending.filter(|p| p.run_id == self.run_id));
        self.clear()
    }

    /// Someone may have deleted the data since the commit.
    fn sync_target(&self) -> Result<()> {
        sync(parent(&self.target))?;
        if self.target.is_dir() {
            sync(&self.target)?;
        }
        Ok(())
    }

    /// The commit has happened; now its receipt is the state.
    fn settle(&self) -> Result<()> {
        let (next, state) = (self.home.join("next.json"), self.home.join("state.json"));
        fs::rename(&next, &state).at(&next)?;
        sync(&self.home)
    }

    /// Deletes everything staged that belongs to no committed chunk of this run.
    fn clear(&self) -> Result<()> {
        let stage = self.stage();
        if self.home.join("next.json").try_exists().at(&self.home)? {
            // An unfinished commit, whose outcome is told by what is staged.
            return Ok(());
        }
        let pending = self.pending.lock().unwrap();
        let keep: Vec<PathBuf> = match &*pending {
            Some(p) => {
                let list = [stage.join("chunks.json"), stage.join("new")];
                p.files.iter().map(|f| stage.join(f)).chain(list).collect()
            }
            None => {
                // First, because it refers to the files.
                remove(&stage.join("chunks.json"))?;
                sync(&stage)?;
                vec![]
            }
        };
        for folder in [stage.join("new"), stage] {
            let Ok(entries) = fs::read_dir(&folder) else { continue };
            for entry in entries {
                let path = entry.at(&folder)?.path();
                if !keep.contains(&path) {
                    remove(&path)?;
                }
            }
        }
        Ok(())
    }

    fn numbered(&self, sequence: u64) -> String {
        let compressed = match self.config.compression {
            Compress::None => "",
            Compress::Gzip => ".gz",
            Compress::Zstd => ".zst",
        };
        format!("{}-{sequence:06}{}{compressed}", self.name, self.format.ending())
    }

    /// The number in the name of a file this connector wrote to the folder.
    fn number_of(&self, file: &str) -> Option<u64> {
        let rest = file.strip_prefix(&self.name)?.strip_prefix('-')?;
        let digits = rest.find('.')?;
        F::ENDINGS.contains(&uncompressed(&rest[digits..])).then_some(())?;
        rest[..digits].parse().ok()
    }

    /// The highest number in the folder. `strict` refuses files of someone else.
    fn highest(&self, strict: bool) -> Result<u64> {
        let entries = match fs::read_dir(&self.target) {
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(0),
            other => other.at(&self.target)?,
        };
        let mut highest = 0;
        for entry in entries {
            let name = entry.at(&self.target)?.file_name();
            let name = name.to_string_lossy();
            match self.number_of(&name) {
                Some(n) => highest = highest.max(n),
                None if strict && !name.starts_with('.') => {
                    return Err(Error::config(format!(
                        "replacing {} would delete {name:?}, which this connector did not write; \
                         move it away or load to another path",
                        self.target.display()
                    )))
                }
                None => {}
            }
        }
        Ok(highest)
    }

    /// Fails early where a folder cannot be replaced in one step, before any row moves.
    fn check_swap(&self) -> Result<()> {
        let [a, b] = ["swap-a", "swap-b"].map(|n| self.stage().join(n));
        for folder in [&a, &b] {
            fs::create_dir_all(folder).at(folder)?;
        }
        let swapped = swap(&a, &b);
        remove(&a)?;
        remove(&b)?;
        swapped.map_err(|e| {
            Error::config(format!(
                "this file system cannot swap two folders, so {} cannot be replaced in one step \
                 ({e}); use one file for each stream instead, with a path like out/{{stream}}{}",
                self.target.display(),
                self.format.ending()
            ))
        })
    }

    /// The staging file of a chunk, made for the first lane that needs it.
    fn chunk(&self, chunk: u32) -> Result<Arc<Stage>> {
        let mut stages = self.stages.lock().unwrap();
        if let Some(stage) = stages.get(&chunk) {
            return Ok(stage.clone());
        }
        let load = self.load.lock().unwrap();
        let load = load.as_ref().ok_or_else(|| Error::fatal("write before prepare"))?;
        let (mut first, mut rows) = (true, false);
        let mut path = self.stage().join(format!("chunk-{chunk}"));
        if load.mode == WriteMode::Replace {
            if chunk == 0 && self.pending.lock().unwrap().take().is_some() {
                // The load starts over.
                self.clear()?;
            }
            let pending = self.pending.lock().unwrap();
            let before = pending.as_ref().and_then(|p| p.receipts.last()).map(|r| r.chunk + 1);
            if before.unwrap_or(0) != chunk {
                let why =
                    format!("chunk {chunk} does not follow the last one; start the load again");
                return Err(Error::fatal(why));
            }
            if self.config.one_file {
                first = chunk == 0;
                rows = pending.iter().flat_map(|p| &p.receipts).any(|r| r.rows > 0);
                let changed = pending.as_ref().is_some_and(|p| p.schema != load.schema);
                if F::HEADER && changed {
                    let why = "the columns changed during the load, and one file has one header; \
                               start the load again";
                    return Err(Error::new(ErrorClass::Schema, why));
                }
            } else {
                let sequence = self.state.lock().unwrap().sequence.max(self.highest(true)?);
                let folder = self.stage().join("new");
                fs::create_dir_all(&folder).at(&folder)?;
                path = folder.join(self.numbered(sequence + 1 + u64::from(chunk)));
            }
        }
        let compression = self.config.compression;
        let between = match self.format.between() {
            b"" => vec![], // which a compressed file would still give a size
            some => compress(compression, some)?,
        };
        let file = File::create(&path).at(&path)?;
        let stage = Arc::new(Stage {
            path,
            file,
            end: Mutex::new(End { at: 0, rows, complete: false }),
            rows: AtomicU64::new(0),
            broken: AtomicBool::new(false),
            compression,
            between,
        });
        if first {
            let mut out = vec![];
            self.format.start(&load.names, &mut out);
            stage.append(&out, false)?;
        }
        stages.insert(chunk, stage.clone());
        Ok(stage)
    }

    /// Makes `next` the state by calling `rename`, which must move away the staged file.
    fn publish(
        &self,
        mut next: State,
        staged: &Path,
        rename: impl FnOnce() -> Result<()>,
    ) -> Result<State> {
        let stage = self.stage();
        next.staged = staged.strip_prefix(&stage).ok().map(PathBuf::from);
        next.stream = Some(self.stream.clone());
        let excess = next.receipts.len().saturating_sub(RECEIPTS);
        next.receipts.drain(..excess);
        sync(parent(staged))?;
        sync(&stage)?;
        // The folders themselves may be new.
        for folder in [parent(&self.home), parent(&self.target)] {
            sync(folder)?;
        }
        let path = self.home.join("next.json");
        store(&path, &next)?;
        if let Err(e) = rename() {
            // Still there: nothing happened, and nothing may look as if it had.
            let undone = staged.try_exists().unwrap_or(false)
                && remove(&path).and_then(|()| sync(&self.home)).is_ok();
            return Err(if undone { e } else { unknown(e) });
        }
        self.sync_target().and_then(|()| self.settle()).map_err(unknown)?;
        Ok(next)
    }

    fn append(&self, load: &Load, stage: &Stage, receipt: CommitReceipt) -> Result<State> {
        let mut next = self.state.lock().unwrap().clone();
        let news = next.schema.is_none() || load.altered;
        next.receipts.push(receipt);
        next.schema = Some(load.schema.clone());
        next.stream = Some(self.stream.clone());
        next.staged = None;
        if stage.rows.load(SeqCst) == 0 && !news {
            // Nothing to show, only a receipt to keep. No file for that.
            let excess = next.receipts.len().saturating_sub(RECEIPTS);
            next.receipts.drain(..excess);
            store(&self.home.join("state.json"), &next).map_err(unknown)?;
            return Ok(next);
        }
        next.sequence = next.sequence.max(self.highest(false)?) + 1;
        fs::create_dir_all(&self.target).at(&self.target)?;
        let to = self.target.join(self.numbered(next.sequence));
        self.publish(next, &stage.path, || fs::rename(&stage.path, &to).at(&to))
    }

    /// Keeps the chunk until the last one, or replaces the target with all of them.
    fn replace(
        &self,
        load: &Load,
        stage: &Stage,
        receipt: CommitReceipt,
    ) -> Result<(Option<State>, Option<Pending>)> {
        let mut pending = self.pending.lock().unwrap().clone().unwrap_or_default();
        let folder = self.stage();
        let file = stage.path.strip_prefix(&folder).map_err(|_| Error::fatal("lost staging"))?;
        let last = receipt.last;
        pending.run_id = self.run_id.clone();
        pending.schema = load.schema.clone();
        pending.files.push(file.into());
        pending.receipts.push(receipt);
        if !last {
            sync(parent(&stage.path))?;
            store(&folder.join("chunks.json"), &pending).map_err(unknown)?;
            return Ok((None, Some(pending)));
        }
        let mut next = self.state.lock().unwrap().clone();
        next.receipts.extend(pending.receipts);
        next.schema = Some(load.schema.clone());
        if self.config.one_file {
            let whole = self.join(&pending.files)?;
            if let Ok(old) = fs::metadata(&self.target) {
                fs::set_permissions(&whole, old.permissions()).at(&whole)?;
            }
            let to = &self.target;
            let next = self.publish(next, &whole, || fs::rename(&whole, to).at(to))?;
            return Ok((Some(next), None));
        }
        let new = folder.join("new");
        // Something may have been put there since the load began.
        self.highest(true)?;
        if let Ok(old) = fs::metadata(&self.target) {
            fs::set_permissions(&new, old.permissions()).at(&new)?;
        }
        let name = stage.path.file_name().unwrap_or_default().to_string_lossy();
        next.sequence = self.number_of(&name).unwrap_or(next.sequence);
        let next = self.publish(next, &stage.path, || match fs::rename(&new, &self.target) {
            // Renaming works onto nothing or an empty folder. A full one has to swap places.
            Err(e)
                if [ErrorKind::DirectoryNotEmpty, ErrorKind::AlreadyExists].contains(&e.kind()) =>
            {
                swap(&new, &self.target).at(&self.target)
            }
            other => other.at(&self.target),
        })?;
        Ok((Some(next), None))
    }

    /// One file with the rows of all.
    fn join(&self, files: &[PathBuf]) -> Result<PathBuf> {
        let stage = self.stage();
        if let [file] = files {
            return Ok(stage.join(file));
        }
        let path = stage.join("whole");
        let mut whole = File::create(&path).at(&path)?;
        for file in files {
            let file = stage.join(file);
            let mut from = File::open(&file).at(&file)?;
            std::io::copy(&mut from, &mut whole).at(&path)?;
        }
        whole.sync_all().at(&path)?;
        Ok(path)
    }
}

/// The outcome of a commit that got this far is for the next run to find out.
fn unknown(e: Error) -> Error {
    Error::new(ErrorClass::CommitUnknown, e.message)
}

/// Exchanges two folders in one step.
fn swap(a: &Path, b: &Path) -> std::io::Result<()> {
    use rustix::fs::{renameat_with, RenameFlags, CWD};
    renameat_with(CWD, a, CWD, b, RenameFlags::EXCHANGE).map_err(Into::into)
}

/// The columns of the target after this load, in the order they have in new files: what was there
/// stays where it is, so that programs going by position are not confused.
fn altered(old: Option<&Schema>, load: &StreamLoad) -> Schema {
    let Some(old) = old else { return load.schema.clone() };
    let mut new = old.clone();
    for change in &load.alter {
        let mut each = |column: &str, change: &dyn Fn(&mut Field)| {
            new.fields.iter_mut().filter(|f| f.name == column).for_each(change);
        };
        match change {
            SchemaChange::Widen { column, to } => each(column, &|f| f.ty = to.clone()),
            SchemaChange::AllowNull { column } => each(column, &|f| f.nullable = true),
            SchemaChange::AddColumn { field } => new.fields.push(field.clone()),
        }
    }
    new
}

impl<F: Format> Target for Locked<F> {
    fn status(&self) -> Result<Vec<TargetStatus>> {
        let (state, pending) = (self.state.lock().unwrap(), self.pending.lock().unwrap());
        let chunk = pending.as_ref().and_then(|p| p.receipts.last());
        let last_commit = chunk.or(state.receipts.last()).cloned();
        Ok(vec![TargetStatus { schema: state.schema.clone(), last_commit }])
    }

    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>> {
        let (state, pending) = (self.state.lock().unwrap(), self.pending.lock().unwrap());
        let mut all = pending.iter().flat_map(|p| &p.receipts).chain(&state.receipts);
        Ok(vec![all.find(|r| r.run_id == run_id && r.chunk == chunk).cloned()])
    }

    fn prepare(&self, streams: &[StreamLoad], schemas: &[SchemaRef]) -> Result<()> {
        let ([load], [lane]) = (streams, schemas) else {
            return Err(Error::fatal("one target, one load"));
        };
        if load.mode == WriteMode::Append && self.config.one_file {
            return Err(Error::config(format!(
                "cannot append to {}: a single file can only be replaced, as adding to it is \
                 visible before it is complete; set path to a folder, where each load adds a file",
                self.target.display()
            )));
        }
        if load.mode == WriteMode::Replace && !self.config.one_file {
            self.highest(true)?;
            if self.target.exists() {
                self.check_swap()?;
            }
        }
        let schema = altered(self.state.lock().unwrap().schema.as_ref(), load);
        let find = |name: &str| lane.fields().iter().position(|f| f.name() == name);
        let mut names: Vec<String> = schema.fields.iter().map(|f| f.name.clone()).collect();
        let mut columns: Vec<Column> = schema
            .fields
            .iter()
            .map(|f| Column { from: find(&f.name), ty: f.ty.clone() })
            .collect();
        if load.changes {
            for (name, ty) in [(DELETED, ColumnType::Bool), (SEQUENCE, ColumnType::Int64)] {
                names.push(name.into());
                columns.push(Column { from: find(name), ty });
            }
        }
        *self.load.lock().unwrap() = Some(Load {
            mode: load.mode,
            schema,
            names: Arc::new(names),
            columns: Arc::new(columns),
            altered: !load.alter.is_empty(),
        });
        Ok(())
    }

    fn writer(&self, slot: Slot, _: &Cancel) -> Result<Box<dyn StageWriter>> {
        let stage = self.chunk(slot.chunk)?;
        let load = self.load.lock().unwrap();
        let load = load.as_ref().ok_or_else(|| Error::fatal("write before prepare"))?;
        let (names, columns) = (load.names.clone(), load.columns.clone());
        let (format, text) = (self.format.clone(), Vec::with_capacity(BLOCK + BLOCK / 4));
        Ok(Box::new(Lane { stage, format, names, columns, text, rows: 0, finished: false }))
    }

    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>> {
        let receipts = spec.receipts(&self.run_id);
        let receipt = receipts[0].clone();
        let stage = self.chunk(spec.chunk)?;
        let refuse = |why: String| Err(Error::fatal(format!("refusing to commit: {why}")));
        if stage.broken.load(SeqCst) {
            return refuse("a lane did not finish".into());
        }
        let rows = stage.rows.load(SeqCst);
        if rows != receipt.rows {
            return refuse(format!("{} rows expected, {rows} staged", receipt.rows));
        }
        let ends = spec.last || !self.config.one_file;
        // A commit that failed may be tried again.
        if ends && !std::mem::replace(&mut stage.end.lock().unwrap().complete, true) {
            stage.append(self.format.end(), false)?;
        }
        let end = stage.end.lock().unwrap().at;
        stage.file.sync_all().at(&stage.path)?;
        if stage.file.metadata().at(&stage.path)?.len() != end {
            return refuse("the staged file does not have the size that was written".into());
        }
        let load = self.load.lock().unwrap();
        let load = load.as_ref().ok_or_else(|| Error::fatal("commit before prepare"))?;
        let (state, pending) = match load.mode {
            WriteMode::Append => (Some(self.append(load, &stage, receipt)?), None),
            _ => self.replace(load, &stage, receipt)?,
        };
        if let Some(state) = state {
            *self.state.lock().unwrap() = state;
        }
        *self.pending.lock().unwrap() = pending;
        self.stages.lock().unwrap().remove(&spec.chunk);
        // The old rows are here now. If this fails, the next run does it.
        if spec.last && load.mode == WriteMode::Replace {
            let _ = self.clear();
        }
        Ok(receipts)
    }

    fn abort(&self) {
        // Chunks that are already committed stay, so that the same run can go on after them.
        let _ = self.clear();
    }
}

impl Stage {
    /// Whole rows only, or what comes before or after all rows. Lanes may do this at the same
    /// time: each gets its own place in the file.
    fn append(&self, text: &[u8], rows: bool) -> Result<()> {
        if text.is_empty() {
            return Ok(());
        }
        let packed;
        let bytes = match self.compression {
            Compress::None => text,
            how => {
                packed = compress(how, text)?;
                &packed
            }
        };
        let (at, between) = {
            let mut end = self.end.lock().unwrap();
            let between: &[u8] = if rows && end.rows { &self.between } else { b"" };
            let at = end.at;
            end.at += (between.len() + bytes.len()) as u64;
            end.rows |= rows;
            (at, between)
        };
        self.file.write_all_at(between, at).at(&self.path)?;
        self.file.write_all_at(bytes, at + between.len() as u64).at(&self.path)
    }
}

struct Lane<F> {
    stage: Arc<Stage>,
    format: F,
    names: Arc<Vec<String>>,
    columns: Arc<Vec<Column>>,
    text: Vec<u8>,
    rows: u64,
    finished: bool,
}

impl<F: Format> StageWriter for Lane<F> {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        let stage = &self.stage;
        self.format.rows(&self.names, &batch, &self.columns, &mut self.text, |text| {
            if text.len() >= BLOCK {
                stage.append(text, true)?;
                text.clear();
            }
            Ok(())
        })?;
        self.rows += batch.num_rows() as u64;
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> Result<u64> {
        self.stage.append(&self.text, true)?;
        self.stage.rows.fetch_add(self.rows, SeqCst);
        self.finished = true;
        Ok(self.rows)
    }
}

impl<F> Drop for Lane<F> {
    fn drop(&mut self) {
        if !self.finished {
            self.stage.broken.store(true, SeqCst);
        }
    }
}
