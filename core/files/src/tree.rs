//! The files of one chunk in a folder: one for each folder like `country=IN`, and a new one
//! whenever one is full. Lanes share them, so that there are not more than needed.

use crate::layout::{folder, By, Part as Of};
use crate::out::Out;
use crate::settings::{uncompressed, Compress};
use crate::sink::{flush, Body, Context, Format, Lane, Part, Staged};
use crate::write::{Cells, Target as Column};
use elver_cloud::{parallel, Held as Locked};
use elver_sdk::arrow::array::{Array, ArrayRef, UInt32Array};
use elver_sdk::arrow::compute::{concat_batches, take_record_batch};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::{Cancel, Error, ErrorClass, Result, StageWriter};
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// Files that are written at once, by all lanes and by one. Systems commonly allow 1024 open files,
/// and each lane keeps rows for each of its own in memory.
const OPEN: usize = 256;
const OPEN_IN_LANE: usize = 32;
/// The same for a store, where each has a part of its upload in memory too.
const OPEN_FAR: usize = 32;
const OPEN_IN_LANE_FAR: usize = 8;
/// Files that are written or completed at once there, mostly by waiting.
const AT_ONCE_FAR: usize = 16;
/// With more folders than that, rows wait until there are so many bytes of them. Otherwise every
/// batch would have a few rows for each folder, and each few rows would become a file.
const WAITING: usize = 256 << 20;
/// Into how many parts a file of limited size is written, by all lanes.
pub const STEPS: u64 = 32;
/// The longest name of a file or folder that file systems allow.
const LONGEST: usize = 255;

/// How files of one stream are called.
#[derive(Debug, Clone)]
pub struct Names {
    pub stream: String,
    pub ending: &'static str,
    pub endings: &'static [&'static str],
    pub compression: Compress,
    /// Makes sure that no name is ever used twice, where that matters.
    pub unique: String,
}

impl Names {
    pub fn numbered(&self, number: u64) -> String {
        let compressed = match self.compression {
            Compress::None => "",
            Compress::Gzip => ".gz",
            Compress::Zstd => ".zst",
        };
        format!("{}-{number:06}{}{}{compressed}", self.stream, self.unique, self.ending)
    }

    /// The number in the name of a file this connector wrote.
    pub fn number_of(&self, file: &str) -> Option<u64> {
        let rest = file.strip_prefix(&self.stream)?.strip_prefix('-')?;
        let (name, ending) = rest.split_at(rest.find('.')?);
        self.endings.contains(&uncompressed(ending)).then_some(())?;
        let (digits, unique) = name.split_once('-').unwrap_or((name, "0"));
        unique.bytes().all(|b| b.is_ascii_hexdigit()).then_some(())?;
        digits.parse().ok()
    }
}

/// Where files are written, before they count.
pub enum Home {
    Disk {
        root: PathBuf,
        /// The folder they are added to.
        joins: Option<PathBuf>,
    },
    Store(Far),
}

pub struct Far {
    pub held: Arc<Locked>,
    /// For errors.
    pub name: String,
    /// What the names of all files begin with.
    pub prefix: String,
    /// The only file there was, whose name the first new file keeps, so that replacing it
    /// changes in one step. Taken once: a load that rolls over into more files names the
    /// rest afresh.
    pub takes_place: Mutex<Option<String>>,
    pub max_bytes: u64,
    pub cancel: Cancel,
}

/// What decides about the files.
pub struct Plan<F> {
    pub format: F,
    pub names: Names,
    pub home: Home,
    /// The number of the newest file.
    pub number: Arc<AtomicU64>,
    /// With all columns.
    pub part: Part,
    pub by: Vec<By>,
    pub max_rows: u64,
    pub max_bytes: u64,
}

pub struct Tree<F: Format> {
    plan: Plan<F>,
    /// Without the columns that folders are named after.
    part: Part,
    /// Where the lanes have the columns to divide by.
    by: Vec<(By, Column)>,
    shelf: Mutex<Shelf<F::Body>>,
    /// Rows of all lanes that are not divided yet, and their size.
    waiting: Mutex<(Vec<RecordBatch>, usize)>,
    /// There are more folders than a lane can write at once.
    many: AtomicBool,
    pub rows: AtomicU64,
    /// A lane gave up, and its rows are somewhere in the files.
    pub broken: AtomicBool,
}

/// What is in the folders looked at so far.
type Listed = HashMap<PathBuf, HashSet<OsString>>;

struct Shelf<B> {
    /// By folder, relative to the root.
    open: HashMap<String, Arc<Shared<B>>>,
    clock: u64,
    done: Vec<Staged>,
    names: Listed,
}

struct Shared<B> {
    /// Relative to the root.
    path: PathBuf,
    file: Out,
    body: Arc<B>,
    usage: Mutex<Usage>,
}

#[derive(Default)]
struct Usage {
    rows: u64,
    lanes: usize,
    /// When a lane last began to use it.
    since: u64,
    /// Takes no more rows, and ends with its last lane.
    full: bool,
    ended: bool,
}

/// A lane that panicked is noticed by its missing rows.
fn hold<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<B> Shared<B> {
    /// How many of these rows fit.
    fn reserve(&self, rows: usize, most: u64) -> usize {
        let mut usage = hold(&self.usage);
        if usage.full {
            return 0;
        }
        let rows = (rows as u64).min(most - usage.rows);
        usage.rows += rows;
        usage.full = usage.rows >= most;
        rows as usize
    }
}

impl<F: Format> Tree<F> {
    pub fn new(plan: Plan<F>) -> Result<Self> {
        let find = |by: &By| {
            let at = plan.part.fields.iter().position(|f| f.name == by.column);
            at.map(|i| (by.clone(), plan.part.columns[i].clone()))
                .ok_or_else(|| Error::fatal("no column to divide by"))
        };
        let by = plan.by.iter().map(find).collect::<Result<Vec<_>>>()?;
        let mut part = plan.part.clone();
        let named: Vec<bool> = (part.fields.iter())
            .map(|f| plan.by.iter().any(|b| b.part == Of::Value && b.column == f.name))
            .collect();
        let mut named = named.iter();
        part.fields.retain(|_| !named.next().copied().unwrap_or(false));
        let left = |c: &str| part.fields.iter().any(|f| f.name == c);
        let columns = plan.part.fields.iter().zip(&plan.part.columns);
        part.columns = columns.filter(|(f, _)| left(&f.name)).map(|(_, c)| c.clone()).collect();
        if let Home::Disk { root, .. } = &plan.home {
            fs::create_dir_all(root).at(root)?;
        }
        let shelf = Mutex::new(Shelf {
            open: HashMap::new(),
            clock: 0,
            done: vec![],
            names: Listed::new(),
        });
        let (rows, broken) = (AtomicU64::new(0), AtomicBool::new(false));
        let (waiting, many) = (Mutex::default(), AtomicBool::new(false));
        Ok(Self { plan, part, by, shelf, waiting, many, rows, broken })
    }

    pub fn writer(self: &Arc<Self>) -> Writer<F> {
        Writer { tree: self.clone(), held: HashMap::new(), rows: 0, finished: false }
    }

    /// Errors name only the root, as folders are named after values.
    fn failed<T>(&self, result: Result<T>) -> Result<T> {
        result.map_err(|e| match &self.plan.home {
            Home::Disk { root, .. } => e.context(root.display()),
            Home::Store(far) => e.context(&far.name),
        })
    }

    /// Files that are written at once, by all lanes and by one.
    fn limits(&self) -> (usize, usize) {
        match self.plan.home {
            Home::Disk { .. } => (OPEN, OPEN_IN_LANE),
            Home::Store(_) => (OPEN_FAR, OPEN_IN_LANE_FAR),
        }
    }

    /// Calls `each` for all items, several at a time.
    fn side_by_side<T: Sync>(
        &self,
        items: &[T],
        each: impl Fn(&T) -> Result<()> + Sync,
    ) -> Result<()> {
        let threads = match self.plan.home {
            Home::Disk { .. } => std::thread::available_parallelism().map_or(2, usize::from),
            Home::Store(_) => AT_ONCE_FAR,
        };
        parallel::each(items, threads, each).map(drop)
    }

    /// Refuses a folder that the file system takes for one with another name. On most Macs `v=IN` is
    /// `v=in`, and its rows would come back with the wrong value.
    fn distinct(
        root: &PathBuf,
        joins: Option<&PathBuf>,
        inside: &str,
        names: &mut Listed,
    ) -> Result<()> {
        for base in std::iter::once(root).chain(joins) {
            let mut folder = base.clone();
            for part in inside.split('/').filter(|p| !p.is_empty()) {
                let there = match names.entry(folder.clone()) {
                    Entry::Occupied(e) => e.into_mut(),
                    Entry::Vacant(e) => e.insert(list(&folder).at(root)?),
                };
                folder.push(part);
                if there.insert(part.into()) && folder.symlink_metadata().is_ok() {
                    let why =
                        "partition_by: two values of a column differ only in capital letters \
                               or in how accents are stored, and this file system cannot keep a \
                               folder for each";
                    return Err(Error::new(ErrorClass::BadData, why));
                }
            }
        }
        Ok(())
    }

    fn create(&self, inside: &str, part: &Part, names: &mut Listed) -> Result<Shared<F::Body>> {
        let named = || {
            let number = self.plan.number.fetch_add(1, SeqCst) + 1;
            Path::new(inside).join(self.plan.names.numbered(number))
        };
        let (path, file) = match &self.plan.home {
            Home::Disk { root, joins } => {
                Self::distinct(root, joins.as_ref(), inside, names)?;
                fs::create_dir_all(root.join(inside)).at(root)?;
                let path = named();
                // A format may look at what it wrote.
                let mut how = OpenOptions::new();
                how.create(true).truncate(true).read(true).write(true);
                (path.clone(), Out::Disk(how.open(root.join(path)).at(root)?))
            }
            Home::Store(far) => {
                let (path, takes_place) = match hold(&far.takes_place).take() {
                    Some(old) => (old.into(), true),
                    None => (named(), false),
                };
                let key = format!("{}{}", far.prefix, path.display());
                let upload = far.held.upload(&key, takes_place, far.max_bytes, &far.cancel);
                (path, Out::upload(upload))
            }
        };
        let out = self.failed(file.try_clone().map_err(Error::from))?;
        let body = self.failed(file.explain(self.plan.format.begin(out, part.clone())))?;
        Ok(Shared { path, file, body: Arc::new(body), usage: Mutex::default() })
    }

    /// The file for the next rows of a folder. The lane must give it back.
    fn borrow(&self, inside: &str) -> Result<Arc<Shared<F::Body>>> {
        let mut shelf = hold(&self.shelf);
        shelf.clock += 1;
        let clock = shelf.clock;
        let take = |file: &Shared<F::Body>| {
            let mut usage = hold(&file.usage);
            if !usage.full {
                usage.lanes += 1;
                usage.since = clock;
            }
            !usage.full
        };
        if let Some(file) = shelf.open.get(inside).filter(|f| take(f)) {
            return Ok(file.clone());
        }
        // Its lanes end a full one. Any other has to go if there are too many.
        shelf.open.remove(inside);
        let mut old = None;
        if shelf.open.len() >= self.limits().0 {
            let oldest = shelf.open.iter().min_by_key(|(_, f)| hold(&f.usage).since);
            if let Some(name) = oldest.map(|(name, _)| name.clone()) {
                old = shelf.open.remove(&name);
            }
        }
        let file = Arc::new(self.create(inside, &self.part, &mut shelf.names)?);
        take(&file);
        shelf.open.insert(inside.into(), file.clone());
        drop(shelf);
        if let Some(old) = old {
            hold(&old.usage).full = true;
            self.end(&old)?;
        }
        Ok(file)
    }

    fn give_back(&self, file: &Shared<F::Body>) -> Result<()> {
        hold(&file.usage).lanes -= 1;
        self.end(file)
    }

    /// Completes a file that takes no more rows, once no lane has it. Syncing takes a while, so the
    /// others can go on meanwhile.
    fn end(&self, file: &Shared<F::Body>) -> Result<()> {
        let mut usage = hold(&file.usage);
        if !usage.full || usage.lanes > 0 || usage.ended {
            return Ok(());
        }
        let size = self.failed(file.file.explain(file.body.end(true)))?;
        let ready = self.failed(file.file.complete(size))?;
        usage.ended = true;
        drop(usage);
        hold(&self.shelf).done.push(Staged { path: file.path.clone(), ready });
        Ok(())
    }

    /// Completes all files, of which there is at least one, so that the columns are known without
    /// any rows.
    pub fn complete(self: &Arc<Self>) -> Result<Vec<Staged>> {
        let rest = std::mem::take(&mut *hold(&self.waiting));
        self.write_all(rest.0)?;
        let mut shelf = hold(&self.shelf);
        if shelf.open.is_empty() && shelf.done.is_empty() {
            // It is in no folder that could tell the others.
            let file = Arc::new(self.create("", &self.plan.part, &mut shelf.names)?);
            shelf.open.insert(String::new(), file);
        }
        // They stay until all are done, in case this is tried again.
        let open: Vec<_> = shelf.open.values().cloned().collect();
        drop(shelf);
        self.side_by_side(&open, |file| {
            hold(&file.usage).full = true;
            self.end(file)
        })?;
        let mut shelf = hold(&self.shelf);
        shelf.open.clear();
        if let Home::Disk { root, .. } = &self.plan.home {
            sync_folders(root)?;
        }
        Ok(shelf.done.clone())
    }

    /// Writes what waited, one folder after the other, so that each gets one file.
    fn write_all(self: &Arc<Self>, batches: Vec<RecordBatch>) -> Result<()> {
        let Some(first) = batches.first() else { return Ok(()) };
        let batch = concat_batches(&first.schema(), &batches);
        let batch = batch.map_err(|e| Error::fatal(e.to_string()))?;
        drop(batches);
        let mut groups = self.divide(&batch)?;
        drop(batch);
        groups.sort_by(|a, b| a.0.cmp(&b.0));
        self.side_by_side(&groups, |(inside, rows)| {
            let mut writer = self.writer();
            writer.finished = true;
            writer.put(inside, rows)?;
            writer.release(inside)
        })
    }

    /// The rows of each folder.
    fn divide(&self, batch: &RecordBatch) -> Result<Vec<(String, RecordBatch)>> {
        let cells: Vec<_> = self.by.iter().map(|(_, c)| Cells::of(c, batch)).collect();
        let mut groups: Vec<(String, Vec<u32>)> = vec![];
        let mut known: HashMap<Vec<u8>, usize> = HashMap::new();
        let (mut key, mut ends) = (vec![], vec![]);
        let mut last: (Vec<u8>, usize) = (vec![], 0);
        for row in 0..batch.num_rows() {
            key.clear();
            ends.clear();
            for ((by, _), cells) in self.by.iter().zip(&cells) {
                let start = key.len();
                // Tells null from text without letters, and where a value ends.
                key.extend([u8::from(cells.is_null(row)); 1]);
                if !cells.is_null(row) {
                    cells.show(row, b' ', &mut key)?;
                    let shown = key.len() - start - 1;
                    key.truncate(start + 1 + cut(by.part, &key[start + 1..start + 1 + shown]));
                }
                ends.push(key.len());
                key.extend((key.len() - start).to_le_bytes());
            }
            if row == 0 || key != last.0 {
                let group = match known.get(&key) {
                    Some(group) => *group,
                    None => {
                        groups.push((self.path(&key, &ends)?, vec![]));
                        known.insert(key.clone(), groups.len() - 1);
                        groups.len() - 1
                    }
                };
                last = (key.clone(), group);
            }
            groups[last.1].1.push(row as u32);
        }
        if let [(path, _)] = &mut groups[..] {
            return Ok(vec![(std::mem::take(path), batch.clone())]);
        }
        let rows = |(path, rows): (String, Vec<u32>)| {
            let rows = take_record_batch(batch, &UInt32Array::from(rows));
            Ok((path, rows.map_err(|e| Error::fatal(e.to_string()))?))
        };
        groups.into_iter().map(rows).collect()
    }

    /// The folder for a key of [`divide`](Self::divide), in which values end at `ends`.
    fn path(&self, key: &[u8], ends: &[usize]) -> Result<String> {
        let mut path = String::new();
        let mut start = 0;
        for ((by, _), end) in self.by.iter().zip(ends) {
            let shown = std::str::from_utf8(&key[start + 1..*end]);
            let shown = shown.map_err(|_| Error::fatal("a value is not text"))?;
            let name = folder(&by.name(), (key[start] == 0).then_some(shown));
            if name.len() > LONGEST {
                let why = format!(
                    "partition_by: a value of column {:?} is too long for the name of a folder",
                    by.column
                );
                return Err(Error::new(ErrorClass::BadData, why));
            }
            if !path.is_empty() {
                path.push('/');
            }
            path += &name;
            start = end + size_of::<usize>();
        }
        Ok(path)
    }
}

/// What the rows themselves take. Arrow's `get_array_memory_size` counts a buffer once for every
/// column that shares it, and all columns of a batch that came through a lane do.
fn size_of_rows(batch: &RecordBatch) -> usize {
    let size = |c: &ArrayRef| c.to_data().get_slice_memory_size().unwrap_or(0);
    batch.columns().iter().map(size).sum()
}

/// How much of `2026-01-31 10:30:00Z` says which part of the time it is. The year may be longer.
fn cut(part: Of, shown: &[u8]) -> usize {
    let date = shown.iter().position(|b| *b == b' ').unwrap_or(shown.len());
    match part {
        Of::Value => shown.len(),
        Of::Year => date - 6,
        Of::Month => date - 3,
        Of::Day => date,
        Of::Hour => date + 3,
    }
}

fn list(folder: &Path) -> std::io::Result<HashSet<OsString>> {
    match fs::read_dir(folder) {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(HashSet::new()),
        entries => entries?.map(|e| Ok(e?.file_name())).collect(),
    }
}

/// Makes all names below a folder survive a power failure.
pub fn sync_folders(root: &Path) -> Result<()> {
    for entry in fs::read_dir(root).at(root)? {
        let entry = entry.at(root)?;
        if entry.file_type().at(root)?.is_dir() {
            sync_folders(&entry.path())?;
        }
    }
    File::open(root).and_then(|f| flush(&f)).at(root)
}

struct Held<B: Body> {
    file: Arc<Shared<B>>,
    lane: B::Lane,
    since: u64,
}

/// The rows of one lane.
pub struct Writer<F: Format> {
    tree: Arc<Tree<F>>,
    held: HashMap<String, Held<F::Body>>,
    rows: u64,
    finished: bool,
}

impl<F: Format> Writer<F> {
    fn put(&mut self, inside: &str, batch: &RecordBatch) -> Result<()> {
        let tree = self.tree.clone();
        // In small steps if the size matters, as it is only known afterwards.
        let per_row = (size_of_rows(batch) / batch.num_rows().max(1)).max(1) as u64;
        let step = usize::try_from(tree.plan.max_bytes / STEPS / per_row).unwrap_or(usize::MAX);
        let mut at = 0;
        while at < batch.num_rows() {
            if !self.held.contains_key(inside) {
                if self.held.len() >= tree.limits().1 {
                    let oldest = self.held.iter().min_by_key(|(_, h)| h.since);
                    if let Some(name) = oldest.map(|(name, _)| name.clone()) {
                        self.release(&name)?;
                    }
                }
                let file = tree.borrow(inside)?;
                let lane = tree.failed(file.file.explain(file.body.lane()))?;
                self.held.insert(inside.into(), Held { file, lane, since: 0 });
            }
            let Some(held) = self.held.get_mut(inside) else { continue };
            held.since = self.rows + at as u64;
            let rows =
                held.file.reserve((batch.num_rows() - at).min(step.max(1)), tree.plan.max_rows);
            if rows == 0 {
                self.release(inside)?;
                continue;
            }
            let written = held.lane.write(&batch.slice(at, rows));
            tree.failed(held.file.file.explain(written))?;
            at += rows;
            if tree.plan.max_bytes < u64::MAX && held.file.body.size() >= tree.plan.max_bytes {
                hold(&held.file.usage).full = true;
            }
        }
        Ok(())
    }

    /// The rows of each folder, unless there are too many to write them at once.
    fn few(&self, batch: &RecordBatch) -> Result<Option<Vec<(String, RecordBatch)>>> {
        if self.tree.many.load(SeqCst) {
            return Ok(None);
        }
        let groups = self.tree.divide(batch)?;
        if groups.len() > self.tree.limits().1 {
            self.tree.many.store(true, SeqCst);
            return Ok(None);
        }
        Ok(Some(groups))
    }

    fn release(&mut self, inside: &str) -> Result<()> {
        let Some(mut held) = self.held.remove(inside) else { return Ok(()) };
        let finished = held.lane.finish();
        self.tree.failed(held.file.file.explain(finished))?;
        self.tree.give_back(&held.file)
    }
}

impl<F: Format> StageWriter for Writer<F> {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        if self.tree.by.is_empty() {
            self.put("", &batch)?;
        } else if let Some(groups) = self.few(&batch)? {
            for (inside, rows) in groups {
                self.put(&inside, &rows)?;
            }
        } else {
            let full = {
                let mut waiting = hold(&self.tree.waiting);
                waiting.1 += size_of_rows(&batch);
                waiting.0.push(batch.clone());
                (waiting.1 >= WAITING).then(|| std::mem::take(&mut *waiting))
            };
            if let Some((batches, _)) = full {
                self.tree.write_all(batches)?;
            }
        }
        self.rows += batch.num_rows() as u64;
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> Result<u64> {
        let all: Vec<_> = self.held.keys().cloned().collect();
        all.iter().try_for_each(|name| self.release(name))?;
        self.tree.rows.fetch_add(self.rows, SeqCst);
        self.finished = true;
        Ok(self.rows)
    }
}

impl<F: Format> Drop for Writer<F> {
    fn drop(&mut self) {
        if !self.finished {
            self.tree.broken.store(true, SeqCst);
        }
    }
}
