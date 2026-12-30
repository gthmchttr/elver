//! The folder of a table. Its files get their final names at once, because nobody looks at one that
//! the metadata of the table does not name.

use bytes::Bytes;
use elver_cloud::{Address, Held, Object, Options, Problem, Stores, Target, When, Writer};
use elver_files::handle::Handle;
use elver_files::layout;
use elver_files::list::modified;
use elver_files::sink::{can_write, flush};
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{BufWriter, ErrorKind, Write};
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;

/// Beside the table, for what only Elver needs.
const HOME: &str = ".elver";
/// Lanes that write many files at once must not need much memory for each.
const PART: usize = 8 << 20;

#[derive(Clone)]
enum Place {
    Disk(PathBuf),
    Store(Target),
}

/// The folder of a table, on disk or in a store. Names of files are relative to it.
#[derive(Clone)]
pub struct Folder {
    place: Place,
    cancel: Cancel,
}

/// A file as a listing has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item {
    pub name: String,
    pub size: u64,
    /// In milliseconds. A store does not say it, and then it is 0.
    pub modified: i64,
}

fn at(path: &Path) -> impl FnOnce(std::io::Error) -> Error + '_ {
    move |e| Error::from(e).context(path.display())
}

/// `None` in place of an error if there is no such file.
fn there<T>(result: std::io::Result<T>) -> std::io::Result<Option<T>> {
    match result {
        Ok(found) => Ok(Some(found)),
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => Ok(None),
        Err(e) => Err(e),
    }
}

/// The names in a folder survive a crash of the machine.
fn sync(folder: &Path) -> Result<()> {
    File::open(folder).and_then(|f| flush(&f)).map_err(at(folder))
}

/// Makes a folder and those above it, all of which survive a crash of the machine.
fn make(folder: &Path) -> Result<()> {
    if folder.is_dir() {
        return Ok(());
    }
    if let Some(above) = folder.parent().filter(|p| !p.as_os_str().is_empty()) {
        make(above)?;
    }
    match fs::create_dir(folder) {
        Err(e) if e.kind() != ErrorKind::AlreadyExists => return Err(at(folder)(e)),
        _ => {}
    }
    sync(folder.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new(".")))
}

impl Folder {
    pub fn new(path: &str, stores: &Stores, cancel: &Cancel) -> Result<Self> {
        let place = match layout::address(path)? {
            Some(address) => {
                let address = address.at(address.key.trim_end_matches('/'));
                Place::Store(Target { store: stores.at(&address, cancel)?, address })
            }
            None => {
                // The place it is in now, whatever links lead there.
                let path = Path::new(path);
                let path = there(fs::canonicalize(path))
                    .map_err(at(path))?
                    .map_or_else(|| std::path::absolute(path).map_err(at(path)), Ok)?;
                Place::Disk(path)
            }
        };
        Ok(Self { place, cancel: cancel.clone() })
    }

    /// The same for other work, which is cancelled by itself.
    pub fn with(&self, cancel: &Cancel) -> Self {
        Self { cancel: cancel.clone(), ..self.clone() }
    }

    pub fn cancel(&self) -> &Cancel {
        &self.cancel
    }

    /// A folder in this one.
    pub fn child(&self, name: &str) -> Self {
        let place = match &self.place {
            Place::Disk(path) => Place::Disk(path.join(name)),
            Place::Store(Target { store, .. }) => {
                Place::Store(Target { store: store.clone(), address: self.address(name) })
            }
        };
        Self { place, cancel: self.cancel.clone() }
    }

    /// Whether a request takes a while, so that several at once help.
    pub fn is_far(&self) -> bool {
        matches!(self.place, Place::Store(_))
    }

    /// The last part of the path.
    pub fn name(&self) -> String {
        match &self.place {
            Place::Disk(path) => path.file_name().unwrap_or_default().to_string_lossy().into(),
            Place::Store(Target { address, .. }) => {
                address.key.rsplit('/').next().unwrap_or_default().into()
            }
        }
    }

    fn address(&self, name: &str) -> Address {
        let Place::Store(Target { address, .. }) = &self.place else {
            unreachable!("only a store has addresses")
        };
        match &*address.key {
            "" => address.at(name),
            key => address.at(format!("{key}/{name}")),
        }
    }

    /// A file as messages show it.
    pub fn shown(&self, name: &str) -> String {
        match &self.place {
            Place::Disk(path) => path.join(name).display().to_string(),
            Place::Store(_) => self.address(name).to_string(),
        }
    }

    /// The files right in a folder of this one, by name.
    pub fn list(&self, folder: &str) -> Result<Vec<Item>> {
        let mut out = vec![];
        match &self.place {
            Place::Disk(path) => {
                let path = path.join(folder);
                let Some(found) = there(fs::read_dir(&path)).map_err(at(&path))? else {
                    return Ok(out);
                };
                for entry in found {
                    let entry = entry.map_err(at(&path))?;
                    // One may be deleted right now.
                    let Some(m) = there(entry.metadata()).map_err(at(&path))? else { continue };
                    if m.is_file() {
                        let name = entry.file_name().to_string_lossy().into();
                        out.push(Item { name, size: m.len(), modified: modified(&m) / 1_000_000 });
                    }
                }
            }
            Place::Store(Target { store, .. }) => {
                let folder = self.address(folder);
                let prefix = format!("{}/", folder.key.trim_end_matches('/'));
                let found = store.list(&prefix, &self.cancel).map_err(|e| e.reading(&folder))?;
                out.extend(found.into_iter().filter_map(|o| {
                    let name = o.key.strip_prefix(&prefix)?.to_string();
                    (!name.contains('/')).then_some(Item { name, size: o.size, modified: 0 })
                }));
            }
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }

    /// The names of the folders in this one that hold a file in a folder `inner`.
    pub fn folders_with(&self, inner: &str) -> Result<Vec<String>> {
        let mut out = vec![];
        match &self.place {
            Place::Disk(path) => {
                let found = there(fs::read_dir(path)).map_err(at(path))?;
                for entry in found.into_iter().flatten() {
                    let entry = entry.map_err(at(path))?;
                    if entry.path().join(inner).is_dir() {
                        out.push(entry.file_name().to_string_lossy().into());
                    }
                }
            }
            Place::Store(Target { store, address }) => {
                let prefix = match &*address.key {
                    "" => String::new(),
                    key => format!("{key}/"),
                };
                let found = store.list(&prefix, &self.cancel).map_err(|e| e.reading(address))?;
                out.extend(found.iter().filter_map(|o| {
                    let (name, rest) = o.key.strip_prefix(&prefix)?.split_once('/')?;
                    (rest.split_once('/')?.0 == inner).then(|| name.to_string())
                }));
            }
        }
        out.sort();
        out.dedup();
        Ok(out)
    }

    fn head(&self, name: &str) -> Result<Option<Object>> {
        let Place::Store(Target { store, .. }) = &self.place else {
            unreachable!("only a store has objects")
        };
        let address = self.address(name);
        match store.head(&address.key, &self.cancel) {
            Ok(found) => Ok(Some(found.object)),
            Err(Problem::Missing) => Ok(None),
            Err(e) => Err(e.reading(&address)),
        }
    }

    /// The size of a file, if there is one.
    pub fn size(&self, name: &str) -> Result<Option<u64>> {
        match &self.place {
            Place::Disk(path) => {
                let path = path.join(name);
                Ok(there(fs::metadata(&path)).map_err(at(&path))?.map(|m| m.len()))
            }
            Place::Store(_) => Ok(self.head(name)?.map(|o| o.size)),
        }
    }

    /// Opens a file to read parts of it, and says how large it is.
    pub fn open(&self, name: &str) -> Result<Option<(Handle, u64)>> {
        match &self.place {
            Place::Disk(path) => {
                let path = path.join(name);
                let Some(file) = there(File::open(&path)).map_err(at(&path))? else {
                    return Ok(None);
                };
                let size = file.metadata().map_err(at(&path))?.len();
                Ok(Some((Handle::Disk(Arc::new(file)), size)))
            }
            Place::Store(Target { store, .. }) => {
                let Some(object) = self.head(name)? else { return Ok(None) };
                let (size, address) = (object.size, self.address(name));
                Ok(Some((Handle::object(store.clone(), object, address, &self.cancel), size)))
            }
        }
    }

    /// A small file, or a part of one.
    pub fn read(&self, name: &str, range: Option<Range<u64>>) -> Result<Option<Bytes>> {
        match (&self.place, range) {
            (Place::Disk(path), None) => {
                let path = path.join(name);
                Ok(there(fs::read(&path)).map_err(at(&path))?.map(Bytes::from))
            }
            (Place::Disk(path), Some(range)) => {
                let path = path.join(name);
                let Some(file) = there(File::open(&path)).map_err(at(&path))? else {
                    return Ok(None);
                };
                let mut out = vec![0; (range.end - range.start) as usize];
                file.read_exact_at(&mut out, range.start).map_err(at(&path))?;
                Ok(Some(out.into()))
            }
            (Place::Store(Target { store, .. }), None) => {
                let address = self.address(name);
                match store.get(&address.key, &self.cancel) {
                    Ok((bytes, _)) => Ok(Some(bytes)),
                    Err(Problem::Missing) => Ok(None),
                    Err(e) => Err(e.reading(&address)),
                }
            }
            (Place::Store(Target { store, .. }), Some(range)) => {
                let Some(object) = self.head(name)? else { return Ok(None) };
                let read = store.read(&object, range, &self.cancel);
                read.map(Some).map_err(|e| e.reading(&self.address(name)))
            }
        }
    }

    /// Writes a small file in one step. If there must be none before, `false` says that there was.
    /// In a store that may even be this one, if the answer to a first try was lost. An error is
    /// `CommitUnknown` if the file may be there.
    pub fn put(&self, name: &str, body: &[u8], replace: bool) -> Result<bool> {
        match &self.place {
            Place::Disk(path) => {
                static COUNT: AtomicU64 = AtomicU64::new(0);
                let path = path.join(name);
                let folder = path.parent().unwrap_or(Path::new("."));
                make(folder)?;
                let count = COUNT.fetch_add(1, Relaxed);
                let part = folder.join(format!(".elver-{}-{count}.tmp", std::process::id()));
                let written = File::create(&part)
                    .and_then(|mut f| f.write_all(body).and_then(|()| flush(&f)))
                    .and_then(|()| match replace {
                        true => fs::rename(&part, &path),
                        // Unlike renaming, this fails if there is a file.
                        false => fs::hard_link(&part, &path),
                    });
                if written.is_err() || !replace {
                    let _ = fs::remove_file(&part);
                }
                match written {
                    Err(e) if e.kind() == ErrorKind::AlreadyExists => return Ok(false),
                    other => other.map_err(at(&path))?,
                }
                sync(folder).map_err(|e| Error::new(ErrorClass::CommitUnknown, e.message))?;
                Ok(true)
            }
            Place::Store(Target { store, .. }) => {
                let address = self.address(name);
                let when = if replace { When::Always } else { When::Absent };
                let body = Bytes::copy_from_slice(body);
                match store.put(&address.key, body, when, &self.cancel) {
                    Ok(_) => Ok(true),
                    Err(Problem::Changed) if !replace => Ok(false),
                    Err(Problem::Failed { error, maybe: true }) => {
                        Err(Error::new(ErrorClass::CommitUnknown, error.message))
                    }
                    Err(e) => Err(e.reading(&address)),
                }
            }
        }
    }

    /// It is no problem if there is none.
    pub fn delete(&self, name: &str) -> Result<()> {
        match &self.place {
            Place::Disk(path) => {
                let path = path.join(name);
                there(fs::remove_file(&path)).map(drop).map_err(at(&path))
            }
            Place::Store(Target { store, .. }) => {
                let address = self.address(name);
                store.delete(&address.key, &self.cancel).map_err(|e| e.reading(&address))
            }
        }
    }

    /// Fails if nothing can be loaded there.
    pub fn check(&self) -> Result<()> {
        match &self.place {
            Place::Disk(path) => can_write(path),
            Place::Store(target) => elver_cloud::try_out(target, &self.cancel),
        }
    }

    /// The folder this one is in.
    pub fn above(&self) -> Self {
        let place = match &self.place {
            Place::Disk(path) => Place::Disk(path.parent().unwrap_or(path).into()),
            Place::Store(Target { store, address }) => {
                let above = address.key.rsplit_once('/').map_or("", |(above, _)| above);
                Place::Store(Target { store: store.clone(), address: address.at(above) })
            }
        };
        Self { place, cancel: self.cancel.clone() }
    }

    /// Where Elver keeps what it needs to know about the table beside it.
    pub fn home(&self) -> Self {
        self.above().child(HOME).child(&self.name())
    }

    /// Takes the table for one run of Elver. Fails if another has it.
    pub fn lock(&self, pipeline: &str, run_id: &str) -> Result<Lock> {
        match &self.place {
            Place::Disk(path) => {
                let Place::Disk(home) = self.home().place else { unreachable!("also on disk") };
                make(&home)?;
                let name = home.join("lock");
                let file = OpenOptions::new().create(true).append(true).open(&name);
                let file = file.map_err(at(&name))?;
                file.try_lock().map_err(|e| match e {
                    TryLockError::WouldBlock => {
                        let why = format!("another run is loading {}", path.display());
                        Error::new(ErrorClass::Transient, why)
                    }
                    TryLockError::Error(e) => at(&name)(e),
                })?;
                Ok(Lock::Disk(file))
            }
            Place::Store(target) => {
                let options = Options { part: PART, ..Options::default() };
                let held = Held::lock(target, pipeline, run_id, options, &self.cancel)?;
                Ok(Lock::Store(Arc::new(held)))
            }
        }
    }

    /// Begins a file of a new name. `most` is about how large it may get.
    pub fn create(&self, lock: &Lock, name: &str, most: u64) -> Result<Out> {
        match (&self.place, lock) {
            (Place::Disk(path), _) => {
                let path = path.join(name);
                make(path.parent().unwrap_or(Path::new(".")))?;
                let file = OpenOptions::new().write(true).create_new(true).open(&path);
                let file = BufWriter::with_capacity(1 << 20, file.map_err(at(&path))?);
                Ok(Out(Way::Disk { file, path: Begun(Some(path)) }, 0))
            }
            (Place::Store(_), Lock::Store(held)) => {
                let key = self.address(name).key;
                let writer = held.upload(&key, false, most, &self.cancel);
                Ok(Out(Way::Store(writer, held.clone(), self.cancel.clone()), 0))
            }
            _ => Err(Error::fatal("a store needs its own lock")),
        }
    }
}

/// Keeps other runs away until it is dropped. It saves them work that would be for nothing. That
/// no commit gets lost does not depend on it, as other programs do not know it.
pub enum Lock {
    /// The system releases it when the process ends.
    Disk(#[allow(dead_code)] File),
    Store(Arc<Held>),
}

impl Lock {
    /// Gives up files that were begun and not finished.
    pub fn abort(&self) {
        if let Self::Store(held) = self {
            held.abort();
        }
    }
}

/// Removes a file that was not finished.
struct Begun(Option<PathBuf>);

impl Drop for Begun {
    fn drop(&mut self) {
        if let Some(path) = &self.0 {
            let _ = fs::remove_file(path);
        }
    }
}

enum Way {
    Disk { file: BufWriter<File>, path: Begun },
    Store(Writer, Arc<Held>, Cancel),
}

/// A file that is being written.
pub struct Out(Way, u64);

impl Out {
    /// Bytes so far.
    pub fn size(&self) -> u64 {
        self.1
    }

    /// Everything is there, and stays. Returns the size.
    pub fn finish(self) -> Result<u64> {
        match self.0 {
            Way::Disk { file, path: mut begun } => {
                let path = begun.0.clone().unwrap_or_default();
                let file = file.into_inner().map_err(|e| at(&path)(e.into_error()))?;
                flush(&file).map_err(at(&path))?;
                sync(path.parent().unwrap_or(Path::new(".")))?;
                begun.0 = None;
            }
            Way::Store(writer, held, cancel) => held.show(&writer.finish()?, &cancel)?,
        }
        Ok(self.1)
    }
}

impl Write for Out {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        match &mut self.0 {
            Way::Disk { file, .. } => file.write_all(bytes)?,
            Way::Store(writer, ..) => writer.write(bytes).map_err(std::io::Error::other)?,
        }
        self.1 += bytes.len() as u64;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn folder(path: &Path) -> Folder {
        let stores = Stores::new(Default::default());
        Folder::new(path.to_str().unwrap(), &stores, &Cancel::default()).unwrap()
    }

    #[test]
    fn a_file_is_there_completely_or_not() {
        let dir = tempfile::tempdir().unwrap();
        let table = folder(&dir.path().join("a/t"));
        assert!(table.list("log").unwrap().is_empty());
        assert!(table.read("log/1", None).unwrap().is_none());
        assert!(table.put("log/1", b"first", false).unwrap());
        assert!(!table.put("log/1", b"second", false).unwrap());
        assert_eq!(&table.read("log/1", None).unwrap().unwrap()[..], b"first");
        assert_eq!(&table.read("log/1", Some(1..3)).unwrap().unwrap()[..], b"ir");
        assert!(table.put("log/1", b"third", true).unwrap());
        assert_eq!(&table.read("log/1", None).unwrap().unwrap()[..], b"third");
        assert_eq!(table.size("log/1").unwrap(), Some(5));
        assert_eq!(table.open("log/1").unwrap().unwrap().1, 5);
        let items = table.list("log").unwrap();
        assert_eq!((items.len(), &*items[0].name, items[0].size), (1, "1", 5));
        assert!(items[0].modified > 1_600_000_000_000);
        assert_eq!(table.above().folders_with("log").unwrap(), ["t"]);
        assert!(table.above().folders_with("other").unwrap().is_empty());
        table.delete("log/1").unwrap();
        table.delete("log/1").unwrap();
        assert!(table.size("log/1").unwrap().is_none() && table.open("log/1").unwrap().is_none());
        table.check().unwrap();
        assert!(!table.is_far() && !table.with(&Cancel::default()).cancel().check().is_err());
    }

    #[test]
    fn one_run_at_a_time_writes_files() {
        let dir = tempfile::tempdir().unwrap();
        let table = folder(&dir.path().join("t"));
        assert_eq!(table.home().shown(""), dir.path().join(".elver/t").join("").to_str().unwrap());
        let lock = table.lock("p", "one").unwrap();
        assert!(table.lock("p", "two").is_err());
        let mut out = table.create(&lock, "part/x", 100).unwrap();
        out.write_all(b"rows").unwrap();
        assert_eq!((out.size(), out.finish().unwrap()), (4, 4));
        assert_eq!(table.size("part/x").unwrap(), Some(4));
        // One that is not finished leaves nothing.
        table.create(&lock, "part/y", 100).unwrap().write_all(b"rows").unwrap();
        assert_eq!(table.list("part").unwrap().len(), 1);
        lock.abort();
        drop(lock);
        table.lock("p", "two").unwrap();
    }
}
