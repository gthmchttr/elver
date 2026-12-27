//! An open file: on this machine, in an object store or at a web address.

use bytes::Bytes;
use elver_cloud::parallel::{each, ReadAhead, AT_ONCE, BLOCK};
use elver_cloud::web::{Page, Stream, Web};
use elver_cloud::{Address, Object, Objects, Problem};
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use std::fs::File;
use std::io::{Error as IoError, Read, Result as IoResult};
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex};

/// What is asked for at first, as many readers do not get further.
const SMALL: u64 = 1 << 20;
/// A file up to this size is kept in memory if its server only gives all of it.
const KEPT: u64 = 32 << 20;

/// Several threads may read it at the same time. A change since it was listed is an error.
#[derive(Clone)]
pub enum Handle {
    Disk(Arc<File>),
    Object(Arc<Remote>),
    /// All of it.
    Memory(Bytes),
    /// It can only be read from its start on.
    Stream(Arc<Whole>),
}

impl From<File> for Handle {
    fn from(file: File) -> Self {
        Self::Disk(Arc::new(file))
    }
}

/// An error that keeps its class while it goes through other libraries.
fn failed(problem: Problem, address: &Address) -> IoError {
    IoError::other(problem.reading(address))
}

/// The same for one that has gone through a reader of `elver_cloud`.
fn unwrap(e: IoError, address: &Address) -> IoError {
    e.downcast::<Problem>().map_or_else(|e| e, |problem| failed(problem, address))
}

fn copy(from: &[u8], to: &mut [u8]) -> usize {
    let n = from.len().min(to.len());
    to[..n].copy_from_slice(&from[..n]);
    n
}

/// `range` as far as `bytes` go.
fn within(bytes: &Bytes, range: Range<u64>) -> Bytes {
    let at = |n: u64| usize::try_from(n).unwrap_or(usize::MAX).min(bytes.len());
    bytes.slice(at(range.start)..at(range.end).max(at(range.start)))
}

pub struct Remote {
    store: Arc<dyn Objects>,
    object: Object,
    address: Address,
    cancel: Cancel,
    /// What was asked for last, and where that begins.
    window: Mutex<(u64, Bytes)>,
}

impl Remote {
    /// Some bytes from `at` on, none only at the end. Whoever goes on right after them gets more
    /// each time.
    fn window(&self, at: u64) -> IoResult<Bytes> {
        let mut window = self.window.lock().unwrap();
        let (start, size) = (window.0, window.1.len() as u64);
        if at >= start && at < start + size {
            return Ok(window.1.slice((at - start) as usize..));
        }
        let next = size > 0 && at == start + size;
        let size = if next { (size * 2).min(BLOCK) } else { SMALL };
        *window = (at, self.get(at..at.saturating_add(size))?);
        Ok(window.1.clone())
    }

    fn get(&self, range: Range<u64>) -> IoResult<Bytes> {
        let range = range.start..range.end.min(self.object.size);
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        self.store.read(&self.object, range, &self.cancel).map_err(|e| failed(e, &self.address))
    }
}

/// Reads a part of an object from front to back: a little first, and then ahead.
struct Ahead {
    from: Arc<Remote>,
    range: Range<u64>,
    first: Option<Bytes>,
    rest: Option<ReadAhead>,
}

impl Read for Ahead {
    fn read(&mut self, out: &mut [u8]) -> IoResult<usize> {
        if self.range.is_empty() || out.is_empty() {
            return Ok(0);
        }
        let first = match &mut self.first {
            Some(first) => first,
            none => {
                let size = self.range.end - self.range.start;
                none.insert(within(&self.from.window(self.range.start)?, 0..size))
            }
        };
        let n = if first.is_empty() {
            let Remote { store, object, cancel, address, .. } = &*self.from;
            let rest = self.rest.get_or_insert_with(|| {
                ReadAhead::new(store.clone(), object.clone(), self.range.clone(), cancel)
            });
            rest.read(out).map_err(|e| unwrap(e, address))?
        } else {
            let n = copy(first, out);
            let _ = first.split_to(n);
            n
        };
        self.range.start += n as u64;
        Ok(n)
    }
}

/// A file of a web server that only gives all of it, and that is too large to keep.
pub struct Whole {
    web: Web,
    page: Page,
    address: Address,
    cancel: Cancel,
    /// Its first bytes. If they are different later, so is the file, even if the server does not
    /// say so.
    start: Bytes,
}

struct FromStart {
    from: Arc<Whole>,
    range: Range<u64>,
    stream: Option<Stream>,
}

impl FromStart {
    fn open(&self) -> IoResult<Stream> {
        let Whole { web, page, address, cancel, start } = &*self.from;
        let mut stream = web.stream(page, cancel).map_err(|e| failed(e, address))?;
        let mut again = vec![0; start.len()];
        let n = crate::input::read_full(&mut stream, &mut again).map_err(|e| unwrap(e, address))?;
        if again[..n] != start[..] {
            return Err(failed(Problem::Changed, address));
        }
        let skip = self.range.start.saturating_sub(start.len() as u64);
        std::io::copy(&mut stream.by_ref().take(skip), &mut std::io::sink())
            .map_err(|e| unwrap(e, address))?;
        Ok(stream)
    }
}

impl Read for FromStart {
    fn read(&mut self, out: &mut [u8]) -> IoResult<usize> {
        let left = usize::try_from(self.range.end - self.range.start).unwrap_or(usize::MAX);
        let want = out.len().min(left);
        let out = &mut out[..want];
        let start = within(&self.from.start, self.range.start..self.range.end);
        let n = if start.is_empty() && !out.is_empty() {
            if self.stream.is_none() {
                self.stream = Some(self.open()?);
            }
            let stream = self.stream.as_mut().expect("just opened");
            stream.read(out).map_err(|e| unwrap(e, &self.from.address))?
        } else {
            copy(&start, out)
        };
        self.range.start += n as u64;
        Ok(n)
    }
}

impl Handle {
    /// Sends nothing yet, as every request says which version it wants.
    pub fn object(
        store: Arc<dyn Objects>,
        object: Object,
        address: Address,
        cancel: &Cancel,
    ) -> Self {
        let (cancel, window) = (cancel.clone(), Mutex::default());
        Self::Object(Arc::new(Remote { store, object, address, cancel, window }))
    }

    /// Of a server that does not give parts.
    pub(crate) fn web(web: &Web, page: &Page, address: &Address, cancel: &Cancel) -> Result<Self> {
        let read = || -> IoResult<Self> {
            let mut stream = web.stream(page, cancel).map_err(|e| failed(e, address))?;
            let large = page.size.is_some_and(|size| size > KEPT);
            let most = if large { SMALL } else { KEPT + 1 };
            let mut body = vec![];
            stream.by_ref().take(most).read_to_end(&mut body).map_err(|e| unwrap(e, address))?;
            if (body.len() as u64) < most {
                return Ok(Self::Memory(body.into()));
            }
            body.truncate(SMALL as usize);
            let (page, address, cancel) = (page.clone(), address.clone(), cancel.clone());
            let start = body.into();
            Ok(Self::Stream(Arc::new(Whole { web: web.clone(), page, address, cancel, start })))
        };
        Ok(read()?)
    }

    /// Only a file on disk costs something while it is open, and only it can be opened again
    /// without asking for it again.
    pub fn worth_keeping(&self, open: usize, most: usize) -> bool {
        match self {
            Self::Disk(_) => open <= most,
            // It would keep what was looked at.
            Self::Object(_) => false,
            Self::Memory(_) | Self::Stream(_) => true,
        }
    }

    /// `listed` is what the listing said, which may be 0 because nobody knew.
    pub fn size(&self, listed: u64) -> u64 {
        match self {
            Self::Memory(all) => all.len() as u64,
            _ => listed,
        }
    }

    pub(crate) fn knows_size(&self) -> bool {
        !matches!(self, Self::Stream(whole) if whole.page.size.is_none())
    }

    /// Fails for a file that can only be read from front to back. `what` needs more than that.
    pub fn in_parts(&self, what: &str) -> Result<()> {
        let Self::Stream(whole) = self else { return Ok(()) };
        Err(Error::new(
            ErrorClass::Config,
            format!(
                "{}: its server does not give parts of a file, which {what} needs beyond {} MB; \
                 download it first",
                whole.address,
                KEPT >> 20
            ),
        ))
    }

    /// Every request takes a while.
    pub fn is_far(&self) -> bool {
        matches!(self, Self::Object(_))
    }

    pub(crate) fn only_whole(&self) -> bool {
        matches!(self, Self::Stream(_))
    }

    /// Like [`FileExt::read_at`].
    pub fn read_at(&self, out: &mut [u8], at: u64) -> IoResult<usize> {
        match self {
            Self::Disk(file) => file.read_at(out, at),
            Self::Object(object) if !out.is_empty() => Ok(copy(&object.window(at)?, out)),
            Self::Object(_) => Ok(0),
            Self::Memory(all) => Ok(copy(&within(all, at..u64::MAX), out)),
            Self::Stream(whole) => {
                let range = at..u64::MAX;
                FromStart { from: whole.clone(), range, stream: None }.read(out)
            }
        }
    }

    /// Exactly these bytes.
    pub fn bytes(&self, range: Range<u64>) -> IoResult<Bytes> {
        let size = range.end.saturating_sub(range.start);
        let bytes = match self {
            Self::Disk(file) => {
                let mut out = vec![0; size as usize];
                file.read_exact_at(&mut out, range.start)?;
                return Ok(out.into());
            }
            Self::Object(object) => object.get(range)?,
            Self::Memory(all) => within(all, range),
            Self::Stream(_) => {
                let mut out = vec![0; size as usize];
                let mut from = self.reader(range);
                let n = crate::input::read_full(&mut from, &mut out)?;
                out.truncate(n);
                out.into()
            }
        };
        if bytes.len() as u64 != size {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        Ok(bytes)
    }

    /// Several parts, at once if it is far away.
    pub fn all_bytes(&self, ranges: &[Range<u64>]) -> IoResult<Vec<Bytes>> {
        let at_once = if self.is_far() { AT_ONCE } else { 1 };
        each(ranges, at_once, |range| self.bytes(range.clone()))
    }

    /// Reads from front to back, and ahead if it is far away.
    pub fn reader(&self, range: Range<u64>) -> Box<dyn Read> {
        match self {
            Self::Disk(_) | Self::Memory(_) => {
                Box::new(crate::input::At { file: self.clone(), at: range.start, end: range.end })
            }
            Self::Object(object) => {
                let range = range.start..range.end.min(object.object.size);
                Box::new(Ahead { from: object.clone(), range, first: None, rest: None })
            }
            Self::Stream(whole) => Box::new(FromStart { from: whole.clone(), range, stream: None }),
        }
    }
}
