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
//! What is renamed is a file if there is only one new. To replace a folder it is a new folder that
//! swaps places with the old one. To add several files to a folder it is the same: the new folder
//! then has links to the old files too.

use crate::handle::Handle;
use crate::layout::{file_name, unfold, Part as Of};
use crate::out::Out;
use crate::remote::Remote;
use crate::settings::{Compress, End, Place, Writing};
use crate::stdout::Once;
use crate::tree::{sync_folders, Home, Names, Plan, Tree};
use crate::write::Target as Column;
use elver_cloud::Ready;
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::*;
use elver_sdk::{ByStream, Cancel, StageWriter, Target};
use rustix::io::Errno;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt::Display;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

/// Receipts kept for each pipeline. Only the outcome of the latest commits is ever in doubt.
const RECEIPTS: usize = 20;
const HOME: &str = ".elver";

/// How files of one format are written.
pub trait Format: Clone + Send + Sync + 'static {
    /// The endings of such files, like `.csv`.
    const ENDINGS: &'static [&'static str];
    /// A file says once which columns all its rows have.
    const HEADER: bool;
    type Body: Body;

    /// The ending of new files in a folder, one of [`ENDINGS`](Self::ENDINGS).
    fn ending(&self) -> &'static str;

    /// Begins the empty file `out`, which all lanes will share.
    fn begin(&self, out: Out, part: Part) -> Result<Self::Body>;

    /// Writes one file with the rows of all `parts`, in this order. Each part followed the one
    /// before, and only the last was completed.
    fn join(&self, parts: &[Input], whole: Out) -> Result<()>;
}

/// A part to join.
pub struct Input {
    /// For errors.
    pub name: String,
    pub file: Handle,
    pub size: u64,
}

/// A file that is complete and does not count yet.
#[derive(Debug, Clone)]
pub struct Staged {
    /// Relative to where all of them are.
    pub path: PathBuf,
    /// What to commit if it is in a store.
    pub ready: Option<Ready>,
}

/// What a format has to know about a file before the first row.
#[derive(Debug, Clone)]
pub struct Part {
    /// All columns, with those that say what happened to a row if the load has changes.
    pub fields: Vec<Field>,
    /// Where the lanes have them.
    pub columns: Vec<Column>,
    pub compression: Compress,
    /// Nothing comes before this in the file it will be joined to, and if something does, whether
    /// that has rows.
    pub first: bool,
    pub rows_before: bool,
    /// About how large it may get.
    pub max_bytes: u64,
}

/// A file while its rows are written.
pub trait Body: Send + Sync + 'static {
    type Lane: Lane;
    fn lane(self: &Arc<Self>) -> Result<Self::Lane>;
    /// Called when all lanes are finished, and again if the commit is tried again. Returns the size
    /// that the file must have now. Unless `complete`, another part follows.
    fn end(&self, complete: bool) -> Result<u64>;
    /// How large it is so far.
    fn size(&self) -> u64;
}

/// The rows of one lane. They need not be in the file before [`finish`](Self::finish).
pub trait Lane: Send + 'static {
    fn write(&mut self, batch: &RecordBatch) -> Result<()>;
    fn finish(&mut self) -> Result<()>;
}

/// A sink for files of one format.
pub struct Files<F>(pub ByStream<Writing<F>>);

/// What is known about a target.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct State {
    stream: Option<StreamId>,
    schema: Option<Schema>,
    /// The latest last.
    receipts: Vec<Kept>,
    /// Number of the newest file in a folder.
    sequence: u64,
    /// The names of its folders for values.
    #[serde(default)]
    partition_by: Vec<String>,
    /// The staged folder that got links to the old files and then took the target's place. What is
    /// in there now is the old folder.
    #[serde(default)]
    grown: Option<PathBuf>,
    /// The staged file, relative to `stage/`, whose disappearance is the commit of this state.
    staged: Option<PathBuf>,
}

/// A receipt belongs to the pipeline that made the commit. Others may load the same target.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Kept {
    pipeline: String,
    receipt: CommitReceipt,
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
pub(crate) struct Load {
    pub mode: WriteMode,
    pub schema: Schema,
    /// Of the files, which may have more than the stream.
    pub fields: Vec<Field>,
    pub columns: Vec<Column>,
    pub altered: bool,
    /// There may be several chunks.
    pub chunks: bool,
}

impl Load {
    /// Fails if this cannot be loaded into `target`, which had this schema and these folders.
    pub fn new(
        config: &Place,
        target: &dyn Display,
        schema: Option<&Schema>,
        partitions: &[String],
        load: &StreamLoad,
        lane: &SchemaRef,
    ) -> Result<Self> {
        if load.mode == WriteMode::Append && config.one_file {
            return Err(Error::config(format!(
                "cannot append to {target}: a single file can only be replaced, as adding to it is \
                 visible before it is complete; set path to a folder, where each load adds a file"
            )));
        }
        let moved = schema.is_some() && partitions != config.partitions();
        if moved && load.mode == WriteMode::Append {
            return Err(Error::config(format!(
                "{target} was loaded with another partition_by, and its files would not fit \
                 together; use write: replace, or another path"
            )));
        }
        let schema = altered(schema, load);
        let find = |name: &str| lane.fields().iter().position(|f| f.name() == name);
        let mut fields = schema.fields.clone();
        if load.changes {
            // A deleted row has nothing but its key, whatever the source requires of its rows.
            fields.iter_mut().for_each(|f| f.nullable |= !load.key.contains(&f.name));
            fields.push(Field::new(DELETED, ColumnType::Bool, false));
            fields.push(Field::new(SEQUENCE, ColumnType::Int64, false));
        }
        config.partition_by.iter().try_for_each(|by| by.check(&fields))?;
        let whole = |f: &Field| {
            config.partition_by.iter().any(|b| b.part == Of::Value && b.column == f.name)
        };
        if fields.iter().all(whole) {
            return Err(Error::config("partition_by must leave a column for the files"));
        }
        if let Some(by) = config
            .partition_by
            .iter()
            .find(|b| b.part != Of::Value && fields.iter().any(|f| f.name == b.name()))
        {
            let why = format!("partition_by needs the name {:?}, which is a column", by.name());
            return Err(Error::config(why));
        }
        let columns =
            fields.iter().map(|f| Column { from: find(&f.name), ty: f.ty.clone() }).collect();
        let (altered, chunks) = (!load.alter.is_empty(), load.chunks);
        Ok(Self { mode: load.mode, schema, fields, columns, altered, chunks })
    }

    pub fn part(&self, config: &Place, first: bool, rows_before: bool) -> Part {
        Part {
            fields: self.fields.clone(),
            columns: self.columns.clone(),
            compression: config.compression,
            first,
            rows_before,
            max_bytes: config.max_bytes,
        }
    }
}

/// One file has one header.
pub(crate) fn columns_changed() -> Error {
    let why = "the columns changed during the load, and one file has one header; start the load \
               again";
    Error::new(ErrorClass::Schema, why)
}

/// What nobody wrote with this connector is not deleted.
pub(crate) fn foreign(target: &dyn Display, name: &str) -> Error {
    Error::config(format!(
        "replacing {target} would delete {name:?}, which this connector did not write; move it \
         away or load to another path"
    ))
}

/// Chunks come one after the other.
pub(crate) fn follows(chunk: u32, last: Option<u32>) -> Result<()> {
    if last.map_or(0, |last| last + 1) == chunk {
        return Ok(());
    }
    Err(Error::fatal(format!("chunk {chunk} does not follow the last one; start the load again")))
}

/// The target already has another stream.
pub(crate) fn holds(target: &dyn Display, other: &StreamId) -> Error {
    Error::config(format!(
        "{target} holds stream {:?}; put {{stream}} in the path to give each its own file",
        other.name
    ))
}

/// Where the rows of one chunk are staged.
pub(crate) enum Chunk<F: Format> {
    /// For a target that is a single file.
    One(Arc<Stage<F::Body>>),
    Many(Arc<Tree<F>>),
}

impl<F: Format> Clone for Chunk<F> {
    fn clone(&self) -> Self {
        match self {
            Self::One(stage) => Self::One(stage.clone()),
            Self::Many(tree) => Self::Many(tree.clone()),
        }
    }
}

/// The file one chunk is staged in. All lanes share it.
pub(crate) struct Stage<B> {
    /// For errors.
    name: String,
    file: Out,
    body: Arc<B>,
    rows: AtomicU64,
    /// A lane gave up, and its rows are somewhere in the file.
    broken: AtomicBool,
}

impl<B: Body> Stage<B> {
    pub fn new<F: Format<Body = B>>(
        name: String,
        file: Out,
        format: &F,
        part: Part,
    ) -> Result<Arc<Self>> {
        let begun = file.try_clone().map_err(Error::from).and_then(|out| format.begin(out, part));
        let body = Arc::new(file.explain(begun).map_err(|e| e.context(&name))?);
        let (rows, broken) = (AtomicU64::new(0), AtomicBool::new(false));
        Ok(Arc::new(Self { name, file, body, rows, broken }))
    }

    fn failed<T>(&self, result: Result<T>) -> Result<T> {
        self.file.explain(result).map_err(|e| e.context(&self.name))
    }

    /// All lanes are done. Unless `complete`, another part follows.
    pub fn complete(&self, complete: bool) -> Result<Option<Ready>> {
        let size = self.end(complete)?;
        self.failed(self.file.complete(size))
    }

    /// The same without making it survive a power failure. Returns the size it must have.
    pub fn end(&self, complete: bool) -> Result<u64> {
        self.failed(self.body.end(complete))
    }
}

impl<F: Format> Chunk<F> {
    pub fn writer(&self) -> Result<Box<dyn StageWriter>> {
        let stage = match self {
            Self::One(stage) => stage.clone(),
            Self::Many(tree) => return Ok(Box::new(tree.writer())),
        };
        let lane = stage.failed(stage.body.lane())?;
        Ok(Box::new(Writer { stage, lane, rows: 0, finished: false }))
    }

    /// Fails unless exactly the expected rows are there.
    pub fn check(&self, expected: u64) -> Result<()> {
        let refuse = |why: String| Err(Error::fatal(format!("refusing to commit: {why}")));
        let (rows, broken) = match self {
            Self::One(stage) => (&stage.rows, &stage.broken),
            Self::Many(tree) => (&tree.rows, &tree.broken),
        };
        if broken.load(SeqCst) {
            return refuse("a lane did not finish".into());
        }
        match rows.load(SeqCst) {
            rows if rows != expected => refuse(format!("{expected} rows expected, {rows} staged")),
            _ => Ok(()),
        }
    }
}

struct Locked<F: Format> {
    config: Place,
    format: F,
    pipeline: String,
    run_id: String,
    stream: StreamId,
    names: Names,
    /// Of the newest file, also of those only staged.
    number: Arc<AtomicU64>,
    target: PathBuf,
    home: PathBuf,
    state: Mutex<State>,
    pending: Mutex<Option<Pending>>,
    load: Mutex<Option<Load>>,
    stages: Mutex<HashMap<u32, Chunk<F>>>,
    _lock: File,
}

pub(crate) trait Context<T> {
    fn at(self, path: &Path) -> Result<T>;
}
impl<T> Context<T> for std::io::Result<T> {
    fn at(self, path: &Path) -> Result<T> {
        self.map_err(|e| Error::from(e).context(path.display()))
    }
}

/// Makes a file, or the names in a folder, survive a power failure.
pub fn flush(file: &File) -> std::io::Result<()> {
    match file.sync_all() {
        // On macOS that also empties the cache of the disk, which network drives cannot do.
        Err(e) if Errno::from_io_error(&e) == Some(Errno::NOTSUP) => Ok(rustix::fs::fsync(file)?),
        other => other,
    }
}

/// The names in a folder.
fn sync(folder: &Path) -> Result<()> {
    File::open(folder).and_then(|f| flush(&f)).at(folder)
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
    file.write_all(&bytes).and_then(|()| flush(&file)).at(&new)?;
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

fn random() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let now = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos() as u64);
    // SplitMix64 of the time, the process and a counter.
    let mut z =
        now ^ (u64::from(std::process::id()) << 32) ^ NEXT.fetch_add(0x9e37_79b9_7f4a_7c15, SeqCst);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Fails if nothing can be written at a path, of which not even the folder needs to be there.
pub fn can_write(target: &Path) -> Result<()> {
    let mut folder = parent(target);
    while !folder.exists() {
        folder = parent(folder);
    }
    if !folder.is_dir() {
        return Err(Error::config(format!("{} is not a folder", folder.display())));
    }
    // A name nobody can plant in advance, and never an existing file: creating
    // it must not truncate or delete what someone else put there.
    for _ in 0..16 {
        let probe = folder.join(format!("{HOME}-check-{}-{:016x}", std::process::id(), random()));
        match OpenOptions::new().write(true).create_new(true).open(&probe) {
            Ok(_) => return remove(&probe),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
            Err(e) => {
                return Err(Error::config(format!("cannot write to {}: {e}", folder.display())))
            }
        }
    }
    Err(Error::config(format!("cannot write to {}: every probe name was taken", folder.display())))
}

impl<F: Format> elver_sdk::Sink for Files<F> {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        let example = StreamId { namespace: Some("check".into()), name: "check".into() };
        self.0.iter().try_for_each(|(_, Writing { place, .. })| match &place.end {
            // Writing even a byte to try it out would be too much.
            Some(End::Stdout(_)) => Ok(()),
            Some(End::Program(run)) => run.check(),
            None => match place.remote(&example, cancel)? {
                Some(target) => elver_cloud::try_out(&target, cancel),
                None => can_write(&place.target(&example)?),
            },
        })
    }

    fn lock(
        &self,
        pipeline: &str,
        streams: &[StreamId],
        run_id: &str,
        cancel: &Cancel,
    ) -> Result<Box<dyn Target>> {
        let [stream] = streams else {
            return Err(Error::fatal("only one target can be locked at a time"));
        };
        let Writing { place: config, format } = self.0.of(stream)?.clone();
        if let Some(end) = config.end.clone() {
            // Many may write to /dev/null at once, so there is no lock.
            let (run_id, load, cancel) = (run_id.into(), Mutex::default(), cancel.clone());
            return Ok(Box::new(Once { end, place: config, format, run_id, load, cancel }));
        }
        if let Some(target) = config.remote(stream, cancel)? {
            let remote = Remote::lock(target, config, format, pipeline, stream, run_id, cancel)?;
            return Ok(Box::new(remote));
        }
        let mut target = config.target(stream)?;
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
            names: Names {
                stream: file_name(stream),
                ending: format.ending(),
                endings: F::ENDINGS,
                compression: config.compression,
                unique: String::new(),
            },
            format,
            number: Arc::default(),
            config,
            pipeline: pipeline.into(),
            run_id: run_id.into(),
            stream: stream.clone(),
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
        if let Some(State { staged: Some(staged), grown, .. }) = load(&next)? {
            if self.stage().join(staged).try_exists().at(&next)? {
                // Before the staged file goes, or its absence would look like a commit.
                remove(&next)?;
                sync(&self.home)?;
            } else {
                self.arrived(grown.as_deref())?;
            }
        }
        let state: State = load(&self.home.join("state.json"))?.unwrap_or_default();
        // If someone deleted the whole target, its state must not outlive it, or an incremental
        // load would go on as if the rows were still there.
        if self.target.try_exists().at(&self.target)? {
            if let Some(other) = state.stream.as_ref().filter(|s| **s != self.stream) {
                let (theirs, ours) =
                    (self.config.target(other)?, self.config.target(&self.stream)?);
                let lower = |path: &Path| path.to_string_lossy().to_lowercase();
                if theirs != ours && lower(&theirs) == lower(&ours) {
                    return Err(Error::config(format!(
                        "{} holds stream {:?}, and this file system does not tell capital letters \
                         from small ones; give one of the two another name with `as`",
                        self.target.display(),
                        other.name
                    )));
                }
                return Err(holds(&self.target.display(), other));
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

    /// What is left to do after a commit.
    fn arrived(&self, grown: Option<&Path>) -> Result<()> {
        self.sync_target()?;
        if let Some(old) = grown {
            // Someone may have added a file between the links and the swap.
            link_missing(&self.stage().join(old), &self.target)?;
        }
        self.settle()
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
                p.files.iter().map(|f| stage.join(f)).chain([stage.join("chunks.json")]).collect()
            }
            None => {
                // First, because it refers to the files.
                remove(&stage.join("chunks.json"))?;
                sync(&stage)?;
                vec![]
            }
        };
        prune(&stage, &keep)
    }

    /// The highest number in the folder. `strict` refuses files of someone else.
    fn highest(&self, folder: &Path, strict: bool) -> Result<u64> {
        let entries = match fs::read_dir(folder) {
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(0),
            other => other.at(folder)?,
        };
        let mut highest = 0;
        for entry in entries {
            let entry = entry.at(folder)?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if unfold(&name).is_some() && entry.file_type().at(folder)?.is_dir() {
                highest = highest.max(self.highest(&entry.path(), strict)?);
                continue;
            }
            match self.names.number_of(&name) {
                Some(n) => highest = highest.max(n),
                None if strict && !name.starts_with('.') => {
                    return Err(foreign(&self.target.display(), &name))
                }
                None => {}
            }
        }
        Ok(highest)
    }

    /// Fails early where a folder cannot change in one step, before any row moves.
    fn check_swap(&self) -> Result<()> {
        let [a, b] = ["swap-a", "swap-b"].map(|n| self.stage().join(n));
        for folder in [&a, &b] {
            fs::create_dir_all(folder).at(folder)?;
        }
        let file = a.join("file");
        let linked = File::create(&file).and_then(|_| fs::hard_link(&file, b.join("file")));
        let swapped = linked.and_then(|()| swap(&a, &b));
        remove(&a)?;
        remove(&b)?;
        swapped.map_err(|e| {
            Error::config(format!(
                "this file system cannot swap two folders, so {} cannot change in one step \
                 ({e}); use one file for each stream instead, with a path like out/{{stream}}{}",
                self.target.display(),
                self.format.ending()
            ))
        })
    }

    /// Where a chunk is staged, made for the first lane that needs it.
    fn chunk(&self, chunk: u32) -> Result<Chunk<F>> {
        let mut stages = self.stages.lock().unwrap();
        if let Some(stage) = stages.get(&chunk) {
            return Ok(stage.clone());
        }
        let load = self.load.lock().unwrap();
        let load = load.as_ref().ok_or_else(|| Error::fatal("write before prepare"))?;
        let (mut first, mut rows) = (true, false);
        let mut path = self.stage().join(format!("chunk-{chunk}"));
        let replaces = load.mode == WriteMode::Replace;
        if replaces {
            if chunk == 0 && self.pending.lock().unwrap().take().is_some() {
                // The load starts over.
                self.clear()?;
            }
            let pending = self.pending.lock().unwrap();
            let last = pending.as_ref().and_then(|p| p.receipts.last());
            follows(chunk, last.map(|r| r.chunk))?;
            if self.config.one_file {
                first = chunk == 0;
                rows = pending.iter().flat_map(|p| &p.receipts).any(|r| r.rows > 0);
                let changed = pending.as_ref().is_some_and(|p| p.schema != load.schema);
                if F::HEADER && changed {
                    return Err(columns_changed());
                }
            } else {
                path = self.stage().join("new");
            }
        }
        let part = load.part(&self.config, first, rows);
        if !self.config.one_file {
            let used = self.state.lock().unwrap().sequence.max(self.highest(&path, false)?);
            let used = used.max(self.highest(&self.target, replaces)?);
            self.number.fetch_max(used, SeqCst);
            let tree = Chunk::Many(Arc::new(Tree::new(Plan {
                format: self.format.clone(),
                names: self.names.clone(),
                home: Home::Disk { root: path, joins: (!replaces).then(|| self.target.clone()) },
                number: self.number.clone(),
                part,
                by: self.config.partition_by.clone(),
                max_rows: self.config.max_rows,
                max_bytes: self.config.max_bytes,
            })?));
            stages.insert(chunk, tree.clone());
            return Ok(tree);
        }
        // A format may look at what it wrote.
        let mut how = OpenOptions::new();
        how.create(true).truncate(true).read(true).write(true);
        let file = Out::Disk(how.open(&path).at(&path)?);
        let stage = Chunk::One(Stage::new(path.display().to_string(), file, &self.format, part)?);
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
        next.partition_by = self.config.partitions();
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
        self.arrived(next.grown.as_deref()).map_err(unknown)?;
        Ok(next)
    }

    fn keep(&self, state: &mut State, new: impl IntoIterator<Item = CommitReceipt>) {
        let kept = |receipt| Kept { pipeline: self.pipeline.clone(), receipt };
        state.receipts.extend(new.into_iter().map(kept));
        let ours = |k: &Kept| k.pipeline == self.pipeline;
        let count = state.receipts.iter().filter(|k| ours(k)).count();
        let mut excess = count.saturating_sub(RECEIPTS);
        state.receipts.retain(|k| {
            let drop = excess > 0 && ours(k);
            excess -= usize::from(drop);
            !drop
        });
    }

    /// The receipts of this pipeline.
    fn receipts<'a>(&self, state: &'a State) -> impl DoubleEndedIterator<Item = &'a CommitReceipt> {
        let ours = state.receipts.iter().filter(|k| k.pipeline == self.pipeline);
        ours.map(|k| &k.receipt).collect::<Vec<_>>().into_iter()
    }

    fn append(
        &self,
        load: &Load,
        tree: &Arc<Tree<F>>,
        chunk: u32,
        receipt: CommitReceipt,
    ) -> Result<State> {
        let mut next = self.state.lock().unwrap().clone();
        let news = next.schema.is_none() || load.altered;
        self.keep(&mut next, [receipt]);
        next.schema = Some(load.schema.clone());
        next.stream = Some(self.stream.clone());
        (next.staged, next.grown) = (None, None);
        if tree.rows.load(SeqCst) == 0 && !news {
            // Nothing to show, only a receipt to keep. No file for that.
            store(&self.home.join("state.json"), &next).map_err(unknown)?;
            return Ok(next);
        }
        let files = tree.complete()?;
        next.sequence = self.number.load(SeqCst);
        let folder = self.stage().join(format!("chunk-{chunk}"));
        if let [Staged { path: file, .. }] = &files[..] {
            let one = self.stage().join("one");
            if folder.join(file).exists() {
                fs::rename(folder.join(file), &one).at(&one)?;
            }
            let to = self.target.join(file);
            fs::create_dir_all(parent(&to)).at(&self.target)?;
            for made in parent(&to).ancestors().take_while(|f| f.starts_with(&self.target)) {
                sync(made)?;
            }
            return self.publish(next, &one, || {
                fs::rename(&one, &to).at(&self.target)?;
                sync(parent(&to))
            });
        }
        if self.target.exists() {
            link_missing(&self.target, &folder)?;
            copy_permissions(&self.target, &folder)?;
            sync_folders(&folder)?;
        }
        next.grown = folder.strip_prefix(self.stage()).ok().map(PathBuf::from);
        self.publish(next, &folder.join(&files[0].path), || self.take_place(&folder))
    }

    /// Puts a staged folder where the target is. A folder that was there is where the staged one
    /// was, afterwards.
    fn take_place(&self, new: &Path) -> Result<()> {
        match fs::rename(new, &self.target) {
            // Renaming works onto nothing or an empty folder. A full one has to swap places.
            Err(e)
                if [ErrorKind::DirectoryNotEmpty, ErrorKind::AlreadyExists].contains(&e.kind()) =>
            {
                swap(new, &self.target).at(&self.target)
            }
            other => other.at(&self.target),
        }
    }

    /// Keeps the chunk until the last one, or replaces the target with all of them.
    fn replace(
        &self,
        load: &Load,
        files: Vec<PathBuf>,
        receipt: CommitReceipt,
    ) -> Result<(Option<State>, Option<Pending>)> {
        let mut pending = self.pending.lock().unwrap().clone().unwrap_or_default();
        let folder = self.stage();
        let last = receipt.last;
        pending.run_id = self.run_id.clone();
        pending.schema = load.schema.clone();
        pending.files.extend(files.iter().cloned());
        pending.receipts.push(receipt);
        if !last {
            sync(&folder)?;
            store(&folder.join("chunks.json"), &pending).map_err(unknown)?;
            return Ok((None, Some(pending)));
        }
        let mut next = self.state.lock().unwrap().clone();
        self.keep(&mut next, pending.receipts);
        next.grown = None;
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
        self.highest(&self.target, true)?;
        copy_permissions(&self.target, &new)?;
        next.sequence = self.number.load(SeqCst);
        // Its name is new, so it is not in the folder that comes back.
        let staged = files.first().ok_or_else(|| Error::fatal("lost staging"))?;
        let next = self.publish(next, &folder.join(staged), || self.take_place(&new))?;
        Ok((Some(next), None))
    }

    /// One file with the rows of all.
    fn join(&self, files: &[PathBuf]) -> Result<PathBuf> {
        let stage = self.stage();
        if let [file] = files {
            return Ok(stage.join(file));
        }
        let path = stage.join("whole");
        let whole = File::create(&path).at(&path)?;
        let part = |file: &PathBuf| {
            let path = stage.join(file);
            let file = File::open(&path).at(&path)?;
            let size = file.metadata().at(&path)?.len();
            Ok(Input { name: path.display().to_string(), file: file.into(), size })
        };
        let files = files.iter().map(part).collect::<Result<Vec<_>>>()?;
        let out = Out::Disk(whole.try_clone().at(&path)?);
        self.format.join(&files, out).map_err(|e| e.context(path.display()))?;
        flush(&whole).at(&path)?;
        Ok(path)
    }
}

fn copy_permissions(from: &Path, to: &Path) -> Result<()> {
    match fs::metadata(from) {
        Ok(old) => fs::set_permissions(to, old.permissions()).at(to),
        Err(_) => Ok(()),
    }
}

/// Links all files of a folder into another one, which may have some of them. Nothing happens if
/// one of the two is gone.
fn link_missing(from: &Path, to: &Path) -> Result<()> {
    if !from.is_dir() || !to.is_dir() {
        return Ok(());
    }
    // Errors do not name folders inside, as those are named after values.
    for entry in fs::read_dir(from).at(from)? {
        let entry = entry.at(from)?;
        let (old, new) = (entry.path(), to.join(entry.file_name()));
        if entry.file_type().at(from)?.is_dir() {
            if fs::symlink_metadata(&new).is_err() {
                fs::create_dir(&new).at(to)?;
                copy_permissions(&old, &new)?;
            }
            link_missing(&old, &new)?;
            continue;
        }
        match fs::hard_link(&old, &new) {
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
            other => other.at(to)?,
        }
    }
    sync(to)
}

/// Deletes everything below a folder that is not in `keep`.
fn prune(folder: &Path, keep: &[PathBuf]) -> Result<()> {
    let Ok(entries) = fs::read_dir(folder) else { return Ok(()) };
    for entry in entries {
        let path = entry.at(folder)?.path();
        if keep.contains(&path) {
            continue;
        }
        if keep.iter().any(|k| k.starts_with(&path)) {
            prune(&path, keep)?;
        } else {
            remove(&path)?;
        }
    }
    Ok(())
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
    // Every file says for itself whether it has nulls, whatever the ones before it said.
    for f in &mut new.fields {
        let ours = load.schema.fields.iter().find(|l| l.name == f.name);
        f.nullable = ours.is_none_or(|l| l.nullable);
    }
    new
}

impl<F: Format> Target for Locked<F> {
    fn status(&self) -> Result<Vec<TargetStatus>> {
        let (state, pending) = (self.state.lock().unwrap(), self.pending.lock().unwrap());
        let chunk = pending.as_ref().and_then(|p| p.receipts.last());
        let last_commit = chunk.or(self.receipts(&state).next_back()).cloned();
        // Nobody can forbid nulls in a file, so they are always possible.
        let mut schema = state.schema.clone();
        schema.iter_mut().flat_map(|s| &mut s.fields).for_each(|f| f.nullable = true);
        Ok(vec![TargetStatus { schema, last_commit, at_most_once: false }])
    }

    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>> {
        let (state, pending) = (self.state.lock().unwrap(), self.pending.lock().unwrap());
        let mut all = pending.iter().flat_map(|p| &p.receipts).chain(self.receipts(&state));
        Ok(vec![all.find(|r| r.run_id == run_id && r.chunk == chunk).cloned()])
    }

    fn prepare(&self, streams: &[StreamLoad], schemas: &[SchemaRef]) -> Result<()> {
        let ([load], [lane]) = (streams, schemas) else {
            return Err(Error::fatal("one target, one load"));
        };
        let state = self.state.lock().unwrap().clone();
        let target = self.target.display();
        let next = Load::new(
            &self.config,
            &target,
            state.schema.as_ref(),
            &state.partition_by,
            load,
            lane,
        )?;
        if load.mode == WriteMode::Replace && !self.config.one_file {
            self.highest(&self.target, true)?;
        }
        let swaps = load.mode == WriteMode::Replace || self.config.divided();
        if swaps && !self.config.one_file && self.target.exists() {
            self.check_swap()?;
        }
        *self.load.lock().unwrap() = Some(next);
        Ok(())
    }

    fn writer(&self, slot: Slot, _: &Cancel) -> Result<Box<dyn StageWriter>> {
        self.chunk(slot.chunk)?.writer()
    }

    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>> {
        let receipts = spec.receipts(&self.run_id);
        let receipt = receipts[0].clone();
        let chunk = self.chunk(spec.chunk)?;
        chunk.check(receipt.rows)?;
        let load = self.load.lock().unwrap();
        let load = load.as_ref().ok_or_else(|| Error::fatal("commit before prepare"))?;
        let (state, pending) = match &chunk {
            Chunk::Many(tree) if load.mode == WriteMode::Append => {
                (Some(self.append(load, tree, spec.chunk, receipt)?), None)
            }
            Chunk::Many(tree) => {
                let new = |file: Staged| Path::new("new").join(file.path);
                let files = tree.complete()?.into_iter().map(new);
                self.replace(load, files.collect(), receipt)?
            }
            Chunk::One(stage) => {
                stage.complete(spec.last)?;
                self.replace(load, vec![format!("chunk-{}", spec.chunk).into()], receipt)?
            }
        };
        if let Some(state) = state {
            *self.state.lock().unwrap() = state;
        }
        *self.pending.lock().unwrap() = pending;
        self.stages.lock().unwrap().remove(&spec.chunk);
        // The old files are here now. If this fails, the next run does it.
        if load.mode == WriteMode::Append {
            let _ = remove(&self.stage().join(format!("chunk-{}", spec.chunk)));
        } else if spec.last {
            let _ = self.clear();
        }
        Ok(receipts)
    }

    fn abort(&self) {
        // Chunks that are already committed stay, so that the same run can go on after them.
        let _ = self.clear();
    }
}

struct Writer<B: Body> {
    stage: Arc<Stage<B>>,
    lane: B::Lane,
    rows: u64,
    finished: bool,
}

impl<B: Body> StageWriter for Writer<B> {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.stage.failed(self.lane.write(&batch))?;
        self.rows += batch.num_rows() as u64;
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> Result<u64> {
        self.stage.failed(self.lane.finish())?;
        self.stage.rows.fetch_add(self.rows, SeqCst);
        self.finished = true;
        Ok(self.rows)
    }
}

impl<B: Body> Drop for Writer<B> {
    fn drop(&mut self) {
        if !self.finished {
            self.stage.broken.store(true, SeqCst);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Someone may add files between the links and the swap.
    #[test]
    fn files_added_late_are_linked_too() {
        let dir = tempfile::tempdir().unwrap();
        let (old, new) = (dir.path().join("old"), dir.path().join("new"));
        fs::create_dir_all(old.join("a=1/deep")).unwrap();
        fs::create_dir_all(new.join("a=1")).unwrap();
        fs::write(old.join("a=1/both"), "x").unwrap();
        fs::hard_link(old.join("a=1/both"), new.join("a=1/both")).unwrap();
        fs::write(old.join("a=1/deep/late"), "late").unwrap();
        for _ in 0..2 {
            link_missing(&old, &new).unwrap();
        }
        assert_eq!(fs::read_to_string(new.join("a=1/deep/late")).unwrap(), "late");
        assert_eq!(fs::read_dir(new.join("a=1")).unwrap().count(), 2);
        link_missing(&dir.path().join("gone"), &new).unwrap();

        prune(&new, &[new.join("a=1/both")]).unwrap();
        assert!(new.join("a=1/both").exists() && !new.join("a=1/deep").exists());
    }

    #[test]
    fn checking_a_target_deletes_nothing_that_was_there() {
        let dir = tempfile::tempdir().unwrap();
        let planted = dir.path().join(format!("{HOME}-check-{}", std::process::id()));
        fs::write(&planted, "important").unwrap();
        can_write(&dir.path().join("orders")).unwrap();
        assert_eq!(fs::read_to_string(&planted).unwrap(), "important");
        // And nothing of the probe is left behind.
        let left: Vec<_> = fs::read_dir(dir.path()).unwrap().flatten().collect();
        assert_eq!(left.len(), 1);
    }
}
