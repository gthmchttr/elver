//! Many requests at once, and one file read ahead.

use crate::{Object, Objects, Problem};
use bytes::Bytes;
use elver_sdk::cancel::HookGuard;
use elver_sdk::Cancel;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::mpsc::{channel, Receiver};
use std::sync::{Arc, Mutex};

pub const AT_ONCE: usize = 32;
/// What is asked for in one request when reading a file from front to back.
pub const BLOCK: u64 = 8 << 20;
/// Blocks that are on their way while one is worked on.
const AHEAD: usize = 3;

/// Calls `f` for every item, many at a time, and returns the results in order. The first error
/// keeps further calls from starting.
pub fn each<T: Sync, R: Send, E: Send>(
    items: &[T],
    at_once: usize,
    f: impl Fn(&T) -> Result<R, E> + Sync,
) -> Result<Vec<R>, E> {
    let threads = at_once.min(items.len());
    if threads <= 1 {
        return items.iter().map(f).collect();
    }
    let (next, stop) = (AtomicUsize::new(0), AtomicBool::new(false));
    let done = Mutex::new((0..items.len()).map(|_| None).collect::<Vec<_>>());
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                while !stop.load(Relaxed) {
                    let i = next.fetch_add(1, Relaxed);
                    let Some(item) = items.get(i) else { return };
                    let result = f(item);
                    if result.is_err() {
                        stop.store(true, Relaxed);
                    }
                    done.lock().unwrap()[i] = Some(result);
                }
            });
        }
    });
    let done = done.into_inner().unwrap();
    // Those that never started are behind an error.
    let mut out = Vec::with_capacity(done.len());
    let mut skipped = false;
    for result in done {
        match result {
            Some(result) => out.push(result?),
            None => skipped = true,
        }
    }
    assert!(!skipped, "nothing is skipped without an error");
    Ok(out)
}

/// Looks at many objects. `None` for those that do not exist.
pub fn heads(
    store: &dyn Objects,
    keys: &[String],
    cancel: &Cancel,
) -> Result<Vec<Option<Object>>, Problem> {
    each(keys, AT_ONCE, |key| match store.head(key, cancel) {
        Ok(found) => Ok(Some(found.object)),
        Err(Problem::Missing) => Ok(None),
        Err(e) => Err(e),
    })
}

/// Reads parts of many objects. A part should not be much larger than [`BLOCK`].
pub fn reads(
    store: &dyn Objects,
    parts: &[(&Object, Range<u64>)],
    cancel: &Cancel,
) -> Result<Vec<Bytes>, Problem> {
    each(parts, AT_ONCE, |(object, range)| store.read(object, range.clone(), cancel))
}

/// Reads a part of an object from front to back. While one block is worked on, the next are
/// already on their way: at most four are in memory.
pub struct ReadAhead {
    store: Arc<dyn Objects>,
    object: Object,
    rest: Range<u64>,
    block: u64,
    coming: VecDeque<Receiver<Result<Bytes, Problem>>>,
    /// Of the requests under way, which nobody needs when this is dropped.
    stop: Cancel,
    _hook: HookGuard,
    /// What [`Read`](std::io::Read) has not handed out yet.
    current: Bytes,
}

impl ReadAhead {
    pub fn new(
        store: Arc<dyn Objects>,
        object: Object,
        range: Range<u64>,
        cancel: &Cancel,
    ) -> Self {
        Self::with_block(store, object, range, BLOCK, cancel)
    }

    fn with_block(
        store: Arc<dyn Objects>,
        object: Object,
        range: Range<u64>,
        block: u64,
        cancel: &Cancel,
    ) -> Self {
        let stop = Cancel::default();
        let hook = cancel.on_cancel({
            let stop = stop.clone();
            move || stop.cancel()
        });
        let rest = range.start..range.end.min(object.size);
        let (coming, current) = (VecDeque::new(), Bytes::new());
        Self { store, object, rest, block, coming, stop, _hook: hook, current }
    }

    fn ask(&mut self, blocks: usize) {
        while self.coming.len() < blocks && !self.rest.is_empty() {
            let end = (self.rest.start + self.block).min(self.rest.end);
            let range = self.rest.start..end;
            self.rest.start = end;
            let (tx, rx) = channel();
            let (store, object, stop) =
                (self.store.clone(), self.object.clone(), self.stop.clone());
            std::thread::spawn(move || {
                let _ = tx.send(store.read(&object, range, &stop));
            });
            self.coming.push_back(rx);
        }
    }

    /// The next block. `None` at the end.
    pub fn next_block(&mut self) -> Result<Option<Bytes>, Problem> {
        self.ask(1);
        let Some(first) = self.coming.pop_front() else { return Ok(None) };
        self.ask(AHEAD);
        // Its thread only ends without an answer if it panicked.
        first.recv().unwrap_or(Err(Problem::cancelled(false))).map(Some)
    }
}

impl std::io::Read for ReadAhead {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        while self.current.is_empty() {
            match self.next_block() {
                Ok(Some(block)) => self.current = block,
                Ok(None) => return Ok(0),
                // `ReadAhead` cannot say which store this is; the caller can, from the source.
                Err(e) => return Err(std::io::Error::other(e)),
            }
        }
        let n = out.len().min(self.current.len());
        out[..n].copy_from_slice(&self.current.split_to(n));
        Ok(n)
    }
}

impl Drop for ReadAhead {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::Memory;
    use crate::When;
    use std::io::Read;

    #[test]
    fn results_keep_their_order_and_errors_stop() {
        let items: Vec<usize> = (0..200).collect();
        for at_once in [1, 7, 500] {
            let doubled = each(&items, at_once, |i| Ok::<_, ()>(i * 2)).unwrap();
            assert!(doubled.iter().enumerate().all(|(i, n)| *n == i * 2));
            let calls = AtomicUsize::new(0);
            let failed = each(&items, at_once, |i| {
                calls.fetch_add(1, Relaxed);
                std::thread::sleep(std::time::Duration::from_micros(50));
                if *i == 3 {
                    Err(*i)
                } else {
                    Ok(())
                }
            });
            assert_eq!(failed, Err(3));
            assert!(at_once == 500 || calls.load(Relaxed) < 200);
        }
    }

    #[test]
    fn many_objects_at_once() {
        let store = Memory::default();
        let cancel = Cancel::default();
        for i in 0..50 {
            let body = Bytes::from(format!("body {i:02}"));
            store.put(&format!("k{i}"), body, When::Always, &cancel).unwrap();
        }
        let keys: Vec<_> = (0..60).map(|i| format!("k{i}")).collect();
        let found = heads(&store, &keys, &cancel).unwrap();
        assert!(found[..50].iter().all(|f| f.as_ref().unwrap().size == 7));
        assert!(found[50..].iter().all(Option::is_none));
        let parts: Vec<_> = found.iter().flatten().map(|o| (o, 5..7)).collect();
        assert_eq!(reads(&store, &parts, &cancel).unwrap()[42], "42");
        cancel.cancel();
        assert!(heads(&store, &keys, &cancel).is_err());
    }

    #[test]
    fn reading_ahead_gives_every_byte_once() {
        let store = Arc::new(Memory::default());
        let cancel = Cancel::default();
        let body: Vec<u8> = (0..1000u32).map(|i| (i % 251) as u8).collect();
        store.put("k", body.clone().into(), When::Always, &cancel).unwrap();
        let object = store.head("k", &cancel).unwrap().object;
        for (range, block) in
            [(0..1000, 64), (3..997, 100), (5..5, 9), (990..5000, 4), (0..1000, 9999)]
        {
            let store: Arc<dyn Objects> = store.clone();
            let ahead =
                |b| ReadAhead::with_block(store.clone(), object.clone(), range.clone(), b, &cancel);
            let mut got = vec![];
            ahead(block).read_to_end(&mut got).unwrap();
            assert_eq!(got, body[range.start as usize..(range.end as usize).min(1000)]);
        }

        // At most three blocks are asked for before they are needed.
        let before = store.calls();
        let mut ahead = ReadAhead::with_block(store.clone(), object.clone(), 0..1000, 10, &cancel);
        assert_eq!(ahead.next_block().unwrap().unwrap(), body[..10]);
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert_eq!(store.calls() - before, 1 + AHEAD as u64);

        store.put("k", Bytes::from("new"), When::Always, &cancel).unwrap();
        let mut late = ReadAhead::new(store.clone(), object, 0..1000, &cancel);
        let e = late.read(&mut [0; 9]).unwrap_err();
        let problem = e.get_ref().unwrap().downcast_ref::<Problem>().unwrap();
        assert!(matches!(problem, Problem::Changed));
    }
}
