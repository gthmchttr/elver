//! Loads files into a target so that every row arrives exactly once, whatever breaks.
//!
//! # How a commit works
//!
//! A store cannot rename, and cannot change several objects in one step. It can replace one object
//! only if nobody else did in the meantime. So one small object decides everything: for a target
//! `s3://lake/orders` this is `s3://lake/.elver/orders/state`. It says who is loading, what is
//! loaded, the receipts, and what is being published.
//!
//! 1. **Lock**: write our name into the state.
//! 2. **Recover**: if the state says that a load is being published, finish that first, as in 5.
//! 3. **Upload**: each file is an upload in its final place, which nobody sees until it is
//!    finished.
//! 4. **Decide**: write the new receipt and what to publish into the state. *This is the commit.*
//! 5. **Publish**: finish the uploads, then delete the files they replace, and then remove the note
//!    about it.
//!
//! Every write of the state requires that it is still the one we saw last. Whoever takes over a
//! target changes it, and from then on all that others try is refused. The holder also changes it
//! every few seconds. That shows it is alive, and only saves work: nothing depends on it.
//!
//! What follows from this:
//!
//! - Conditions are used for the state only, because some stores ignore them when an upload is
//!   finished or an object is deleted.
//! - New files need names that were never used. Then whatever a run that lost its lock still does
//!   to its files harms nobody. The exception is one file of a replace that takes the place of
//!   the only file there was: there the upload itself is the step in which it changes, and it is
//!   finished last, after every other file of the load, so that a load that cannot be completed
//!   can still be undone without having touched it.
//! - Stores forget uploads after some days. If that happens before step 5 is done, the commit is
//!   undone: what is visible of it is deleted and the state goes back.

#[cfg(test)]
pub(crate) mod histories;
mod holder;
#[cfg(test)]
mod tests;
mod upload;

pub use upload::{Ready, Writer};

use crate::objects::{Objects, Version, When};
use crate::parallel::each;
use crate::runtime::{pause, within};
use crate::Problem;
use bytes::Bytes;
use elver_sdk::protocol::storage::Address;
use elver_sdk::protocol::CommitReceipt;
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use holder::Holder;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::mpsc::{channel, RecvTimeoutError, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Receipts kept for each pipeline. Only the outcome of the latest commits is ever in doubt.
const RECEIPTS: usize = 20;
const HOME: &str = ".elver";
const FORMAT: u32 = 1;

/// A number nobody can guess.
pub(crate) fn random() -> u64 {
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u32(std::process::id());
    hasher.finish()
}

/// The defaults are right for everything but tests.
#[derive(Debug, Clone)]
pub struct Options {
    /// How often the holder shows that it is alive.
    pub beat: Duration,
    /// A holder that did not do so for this long has lost the target.
    pub patience: Duration,
    /// How often to look while waiting for that.
    pub poll: Duration,
    /// How often to write down which uploads were begun.
    pub note: Duration,
    /// Bytes in one part of an upload.
    pub part: usize,
    /// Parts of one file on their way at a time. 0 sends them without extra threads.
    pub parts: usize,
    /// Of all files.
    pub all_parts: usize,
    /// Files to finish or delete at a time.
    pub at_once: usize,
    #[cfg(test)]
    pub(crate) broken: Option<Broken>,
}

/// Mistakes that the tests must notice.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Broken {
    /// Decide without a condition.
    NoFence,
    /// Finish uploads before deciding.
    Early,
    /// Undo without having tried every upload, so that a late request can bring a file back.
    HastyUndo,
    /// Look a receipt up without making sure that it does not arrive later.
    LazyLookup,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            beat: Duration::from_secs(15),
            patience: Duration::from_secs(60),
            poll: Duration::from_secs(5),
            note: Duration::from_secs(2),
            part: 16 << 20,
            parts: 4,
            all_parts: 8,
            at_once: 32,
            #[cfg(test)]
            broken: None,
        }
    }
}

/// Where to load to: a folder or a single object.
#[derive(Clone)]
pub struct Target {
    pub store: Arc<dyn Objects>,
    pub address: Address,
}

/// What to commit.
#[derive(Debug)]
pub struct Commit {
    pub receipt: CommitReceipt,
    /// Whatever the caller wants to know about the target the next time.
    pub data: Value,
    pub files: Vec<Ready>,
    /// `None` adds the files. Otherwise they take the place of these, which are all there are. Until
    /// the receipt says that it is the last, nothing becomes visible.
    pub replaces: Option<Vec<String>>,
}

/// The part of the state that a commit changes.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Committed {
    data: Value,
    /// The latest last.
    receipts: Vec<Kept>,
}

/// A receipt belongs to the pipeline that made the commit. Others may load the same target.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Kept {
    pipeline: String,
    receipt: CommitReceipt,
}

/// Committed chunks of a replace, which nobody sees before the last one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Chunks {
    pipeline: String,
    run_id: String,
    data: Value,
    files: Vec<Ready>,
    receipts: Vec<CommitReceipt>,
}

/// Something is decided and has to be made visible.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Publishing {
    files: Vec<Ready>,
    delete: Vec<String>,
    /// To go back to if uploads are gone.
    before: Committed,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct State {
    format: u32,
    /// Different for every write, so that we recognise ours.
    write: String,
    holder: Option<Holder>,
    committed: Committed,
    chunks: Option<Chunks>,
    publishing: Option<Publishing>,
}

/// The state as we saw or wrote it last.
struct Seen {
    state: State,
    version: Version,
    /// A write of ours may still arrive.
    unsure: bool,
}

/// Why the state was not written.
enum Refused {
    /// Someone else has the target now. This is their state, if they left one.
    Lost(Option<Box<State>>),
    /// Nobody knows if it was.
    Unknown(Error),
    Failed(Error),
}

enum Published {
    Yes,
    /// Uploads were gone, and the state is what it was before.
    Undone,
}

/// Uploads this session has begun and not published.
#[derive(Default)]
struct Begun {
    all: Vec<(String, String)>,
    noted: Option<Instant>,
}

struct Shared {
    store: Arc<dyn Objects>,
    address: Address,
    home: String,
    pipeline: String,
    run_id: String,
    session: String,
    options: Options,
    seen: Mutex<Seen>,
    writes: AtomicU64,
    lost: AtomicBool,
    begun: Mutex<Begun>,
    /// Parts on their way.
    sending: Mutex<usize>,
    sent: Condvar,
}

/// A target that nobody else loads to, until this is dropped.
pub struct Held {
    shared: Arc<Shared>,
    heart: Option<(Sender<()>, Cancel, JoinHandle<()>)>,
}

/// What a reader should know about a target. See [`look`].
#[derive(Debug, Clone, PartialEq)]
pub struct Look {
    /// See [`Commit::data`].
    pub data: Value,
    /// Files that are becoming visible right now, and those that go when all of them are.
    pub adding: Vec<String>,
    pub removing: Vec<String>,
}

fn home(target: &Address) -> String {
    let key = target.key.trim_end_matches('/');
    match key.rsplit_once('/') {
        Some((parent, name)) => format!("{parent}/{HOME}/{name}"),
        None if key.is_empty() => format!("{HOME}/.bucket"),
        None => format!("{HOME}/{key}"),
    }
}

fn read_state(
    store: &dyn Objects,
    address: &Address,
    cancel: &Cancel,
) -> std::result::Result<Option<(State, Version)>, Problem> {
    let key = format!("{}/state", home(address));
    let (body, version) = match store.get(&key, cancel) {
        Err(Problem::Missing) => return Ok(None),
        other => other?,
    };
    let failed = |why: &str| {
        let error = Error::fatal(format!("{} {why}", address.at(&key)));
        Problem::Failed { error, maybe: false }
    };
    // Its format first, as another one may have other fields.
    #[derive(Deserialize)]
    struct Format {
        format: u32,
    }
    match serde_json::from_slice::<Format>(&body) {
        Ok(Format { format: FORMAT }) => {}
        Ok(_) => return Err(failed("was written by a newer version of Elver")),
        Err(_) => return Err(failed("is damaged")),
    }
    let state = serde_json::from_slice(&body).map_err(|_| failed("is damaged"))?;
    Ok(Some((state, version)))
}

/// What is loaded and what is changing. `None` if nothing was ever loaded there.
pub fn look(target: &Target, cancel: &Cancel) -> Result<Option<Look>> {
    let state = read_state(&*target.store, &target.address, cancel);
    let state = state.map_err(|e| e.unexpected(&target.address))?;
    Ok(state.map(|(state, _)| {
        let (files, removing) = state.publishing.map(|p| (p.files, p.delete)).unwrap_or_default();
        let adding = files.into_iter().map(|f| f.upload.key).collect();
        Look { data: state.committed.data, adding, removing }
    }))
}

/// Fails if nothing can be loaded there: without permission, or if the store lacks the one thing
/// that keeps two runs apart.
pub fn try_out(target: &Target, cancel: &Cancel) -> Result<()> {
    probe(target, cancel)
}

impl Held {
    /// Takes the target. Fails if another run has it. If nobody can say whether that is still alive,
    /// this waits for a sign of it.
    pub fn lock(
        target: &Target,
        pipeline: &str,
        run_id: &str,
        options: Options,
        cancel: &Cancel,
    ) -> Result<Self> {
        let session = format!("{:016x}{:016x}", random(), random());
        Self::lock_as(session, target, pipeline, run_id, options, cancel)
    }

    fn lock_as(
        session: String,
        target: &Target,
        pipeline: &str,
        run_id: &str,
        options: Options,
        cancel: &Cancel,
    ) -> Result<Self> {
        let seen = Seen { state: State::default(), version: none(), unsure: false };
        let shared = Arc::new(Shared {
            store: target.store.clone(),
            address: target.address.clone(),
            home: home(&target.address),
            pipeline: pipeline.into(),
            run_id: run_id.into(),
            session,
            options,
            seen: Mutex::new(seen),
            writes: AtomicU64::new(0),
            lost: AtomicBool::new(false),
            begun: Mutex::default(),
            sending: Mutex::default(),
            sent: Condvar::new(),
        });
        shared.take(cancel)?;
        let heart = shared.start_heart();
        let held = Self { shared, heart };
        held.shared.publish(cancel)?;
        held.shared.clean(cancel);
        cancel.check()?;
        Ok(held)
    }

    pub fn run_id(&self) -> &str {
        &self.shared.run_id
    }

    /// See [`Commit::data`]. Null if there was none.
    pub fn data(&self) -> Result<Value> {
        self.shared.settle()?;
        Ok(self.shared.seen.lock().unwrap().state.committed.data.clone())
    }

    /// The same for the chunks this run has committed and nobody sees yet, if there are any.
    pub fn chunk_data(&self) -> Result<Option<Value>> {
        self.shared.settle()?;
        Ok(self.shared.seen.lock().unwrap().state.chunks.as_ref().map(|c| c.data.clone()))
    }

    /// The latest commit of this pipeline.
    pub fn last_commit(&self) -> Result<Option<CommitReceipt>> {
        Ok(self.shared.receipts()?.pop())
    }

    pub fn lookup(&self, run_id: &str, chunk: u32) -> Result<Option<CommitReceipt>> {
        let all = self.shared.receipts()?;
        Ok(all.into_iter().rev().find(|r| r.run_id == run_id && r.chunk == chunk))
    }

    /// Someone deleted all files of the target, so nothing is known about it any more.
    pub fn forget(&self) -> Result<()> {
        let done = self.shared.write(&Cancel::default(), &|s| s.committed = Committed::default());
        done.map_err(|e| self.shared.error(e))
    }

    /// Drops the chunks this run has committed, to begin again.
    pub fn restart(&self) -> Result<()> {
        if self.chunk_data()?.is_none() {
            return Ok(());
        }
        let cancel = Cancel::default();
        self.shared.write(&cancel, &|s| s.chunks = None).map_err(|e| self.shared.error(e))?;
        self.shared.abort(&cancel);
        self.shared.clean(&cancel);
        Ok(())
    }

    /// A name for an object that only this run needs, until it has made its last commit.
    pub fn private(&self, name: &str) -> String {
        format!("{}/chunks/{}-{name}", self.shared.home, self.shared.session)
    }

    /// Begins a file, which nobody sees before it is committed. Its name must never have been used,
    /// unless `takes_place`: then it is one file of a commit that replaces, and what has this
    /// name changes into it in one step. `most` is about how large it may get.
    pub fn upload(&self, key: &str, takes_place: bool, most: u64, cancel: &Cancel) -> Writer {
        Writer::new(self.shared.clone(), key, takes_place, most, cancel)
    }

    /// Finishes a [`private`](Self::private) file at once.
    pub fn finish(&self, file: &Ready, cancel: &Cancel) -> Result<()> {
        assert!(file.upload.key.starts_with(&self.shared.home), "others would see it");
        match self.shared.finish(file, cancel) {
            Ok(true) => Ok(()),
            Ok(false) => Err(self.shared.expired()),
            Err(e) => Err(e.unexpected(&self.shared.address)),
        }
    }

    /// Makes files, data and receipt count, all or none. Then makes the files visible, which is not
    /// one step if there are several.
    pub fn commit(&self, commit: Commit) -> Result<CommitReceipt> {
        self.shared.settle()?;
        self.shared.commit(commit)
    }

    /// Gives up what was uploaded and not committed. Whatever survives is cleared by the next run.
    pub fn abort(&self) {
        self.shared.abort(&Cancel::default());
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        if let Some((stop, cancel, thread)) = self.heart.take() {
            drop(stop);
            cancel.cancel();
            let _ = thread.join();
        }
        if !self.shared.lost.load(SeqCst) {
            // Others need not wait. If this fails, they do.
            let _ = within(Duration::from_secs(5), |c| self.shared.write(c, &|s| s.holder = None));
        }
    }
}

/// Finds out if the store has the one thing that all of this needs.
fn probe(Target { store, address }: &Target, cancel: &Cancel) -> Result<()> {
    for _ in 0..3 {
        let key = format!("{}/probe-{:016x}", home(address), random());
        let put = |body, old: Option<&Version>| {
            let when = old.map_or(When::Absent, When::Same);
            store.put(&key, Bytes::from_static(body), when, cancel)
        };
        let twice = put(b"1", None).and_then(|first| {
            let again = put(b"2", None);
            put(b"3", Some(&first))?;
            Ok([again, put(b"4", Some(&first))])
        });
        let _ = store.delete(&key, cancel);
        match twice {
            // Our own first try got there and its answer did not, which says nothing.
            Err(Problem::Changed) => continue,
            Err(e) => return Err(e.unexpected(address)),
            Ok([Err(Problem::Changed), Err(Problem::Changed)]) => return Ok(()),
            Ok([Err(e @ Problem::Failed { .. }), _] | [_, Err(e @ Problem::Failed { .. })]) => {
                return Err(e.unexpected(address))
            }
            Ok(_) => {
                return Err(Error::config(format!(
                    "{} writes an object even if told to do so only if it has not changed. \
                     Loads there are not safe, so they are refused; reading works",
                    address.store()
                )))
            }
        }
    }
    let why = format!("the connection to {} is too bad to load there", address.store());
    Err(Error::new(ErrorClass::Transient, why))
}

fn none() -> Version {
    Version { tag: String::new(), generation: None }
}

impl Shared {
    fn state_key(&self) -> String {
        format!("{}/state", self.home)
    }

    fn next_write(&self) -> String {
        format!("{}-{}", self.session, self.writes.fetch_add(1, SeqCst))
    }

    fn ours(&self, state: &State) -> bool {
        state.holder.as_ref().is_some_and(|h| h.session == self.session)
    }

    fn read(&self, cancel: &Cancel) -> std::result::Result<Option<(State, Version)>, Problem> {
        read_state(&*self.store, &self.address, cancel)
    }

    fn put(
        &self,
        state: &State,
        when: When<'_>,
        cancel: &Cancel,
    ) -> std::result::Result<Version, Problem> {
        let body = serde_json::to_vec(state).expect("a state is plain data");
        self.store.put(&self.state_key(), body.into(), when, cancel)
    }

    fn taken(&self) -> Error {
        let why = format!("another run is loading {}", self.address);
        Error::new(ErrorClass::Transient, why)
    }

    fn expired(&self) -> Error {
        let why = "the store has forgotten unfinished uploads to";
        let next = "which it does after some days; nothing of that load is visible, load it again";
        Error::new(ErrorClass::Transient, format!("{why} {}, {next}", self.address))
    }

    fn error(&self, refused: Refused) -> Error {
        match refused {
            Refused::Lost(_) => self.taken(),
            Refused::Unknown(e) | Refused::Failed(e) => e,
        }
    }

    /// Writes our name into the state.
    fn take(&self, cancel: &Cancel) -> Result<()> {
        let me = Holder::new(&self.session, &self.pipeline, &self.run_id);
        let failed = |e: Problem| e.unexpected(&self.address);
        let mut watched: Option<(Version, Instant)> = None;
        loop {
            let now = self.read(cancel).map_err(failed)?;
            if now.is_none() {
                let (store, address) = (self.store.clone(), self.address.clone());
                probe(&Target { store, address }, cancel)?;
            }
            let free = |h: &Holder| h.run_id == self.run_id || h.is_gone();
            if let Some((State { holder: Some(holder), .. }, version)) = &now {
                let since = match &watched {
                    None => watched.insert((version.clone(), Instant::now())).1,
                    Some((seen, since)) if seen == version => *since,
                    Some(_) => return Err(self.taken()),
                };
                if !free(holder) && holder.is_running() {
                    return Err(self.taken());
                }
                // Only our own clock is used, as others may be wrong.
                if !free(holder) && since.elapsed() < self.options.patience {
                    if !pause(cancel, self.options.poll) {
                        return Err(Error::cancelled());
                    }
                    continue;
                }
            }
            let (mut state, version) = now.map_or((State::default(), None), |(s, v)| (s, Some(v)));
            state.format = FORMAT;
            state.write = self.next_write();
            state.holder = Some(me.clone());
            let ours = |c: &Chunks| c.run_id == self.run_id && c.pipeline == self.pipeline;
            state.chunks = state.chunks.filter(ours);
            let when = version.as_ref().map_or(When::Absent, When::Same);
            let version = match self.put(&state, when, cancel) {
                Ok(version) => version,
                Err(Problem::Changed) => match self.read(cancel).map_err(failed)? {
                    // It was ours, tried again after the first answer was lost.
                    Some((now, version)) if now.write == state.write => version,
                    _ => continue,
                },
                Err(e) => return Err(failed(e)),
            };
            *self.seen.lock().unwrap() = Seen { state, version, unsure: false };
            return Ok(());
        }
    }

    /// Changes the state, only if it is still ours.
    fn write(
        &self,
        cancel: &Cancel,
        change: &dyn Fn(&mut State),
    ) -> std::result::Result<(), Refused> {
        self.write_when(&mut self.seen.lock().unwrap(), false, cancel, change)
    }

    fn write_when(
        &self,
        seen: &mut Seen,
        always: bool,
        cancel: &Cancel,
        change: &dyn Fn(&mut State),
    ) -> std::result::Result<(), Refused> {
        loop {
            if self.lost.load(SeqCst) {
                return Err(Refused::Lost(None));
            }
            let mut state = seen.state.clone();
            change(&mut state);
            state.write = self.next_write();
            let when = if always { When::Always } else { When::Same(&seen.version) };
            match self.put(&state, when, cancel) {
                Ok(version) => {
                    // Whatever was still on its way is refused from now on.
                    *seen = Seen { state, version, unsure: false };
                    return Ok(());
                }
                Err(Problem::Failed { error, maybe: false }) => return Err(Refused::Failed(error)),
                Err(Problem::Failed { error, maybe: true }) => {
                    seen.unsure = true;
                    return Err(Refused::Unknown(error));
                }
                Err(Problem::Missing | Problem::Changed) => {}
            }
            match self.read(cancel) {
                Ok(Some((now, version))) if now.write == state.write => {
                    *seen = Seen { state, version, unsure: false };
                    return Ok(());
                }
                // An earlier write of ours, which arrived late.
                Ok(Some((now, version))) if self.ours(&now) => {
                    *seen = Seen { state: now, version, unsure: false };
                }
                Ok(other) => {
                    self.lost.store(true, SeqCst);
                    return Err(Refused::Lost(other.map(|(state, _)| Box::new(state))));
                }
                Err(e) => {
                    seen.unsure = true;
                    return Err(Refused::Unknown(e.unexpected(&self.address)));
                }
            }
        }
    }

    /// Shows that we are alive.
    fn beat(&self, cancel: &Cancel) {
        // If this is locked, something is being written anyway.
        if let Ok(mut seen) = self.seen.try_lock() {
            let _ = self.write_when(&mut seen, false, cancel, &|_| {});
        }
    }

    fn start_heart(self: &Arc<Self>) -> Option<(Sender<()>, Cancel, JoinHandle<()>)> {
        let every = self.options.beat;
        if every == Duration::MAX {
            return None;
        }
        let (tx, rx) = channel();
        let cancel = Cancel::default();
        let (shared, stop) = (self.clone(), cancel.clone());
        let thread = std::thread::spawn(move || {
            while rx.recv_timeout(every) == Err(RecvTimeoutError::Timeout) {
                shared.beat(&stop);
            }
        });
        Some((tx, cancel, thread))
    }

    /// After a commit with an unknown outcome: finds it out, and completes it.
    fn settle(&self) -> Result<()> {
        if self.lost.load(SeqCst) {
            // What we saw last says nothing any more.
            return Err(self.taken());
        }
        let cancel = Cancel::default();
        let (unsure, publishing) = {
            let seen = self.seen.lock().unwrap();
            (seen.unsure, seen.state.publishing.is_some())
        };
        #[cfg(test)]
        if unsure && self.options.broken == Some(Broken::LazyLookup) {
            if let Ok(Some((state, version))) = self.read(&cancel) {
                *self.seen.lock().unwrap() = Seen { state, version, unsure: false };
            }
            return Ok(());
        }
        if unsure {
            // Not only a look: a write that is still under way must not succeed later.
            self.write(&cancel, &|_| {}).map_err(|e| self.error(e))?;
        }
        if unsure || publishing {
            self.publish(&cancel)?;
        }
        Ok(())
    }

    /// Those of this pipeline, the latest last.
    fn receipts(&self) -> Result<Vec<CommitReceipt>> {
        self.settle()?;
        let seen = self.seen.lock().unwrap();
        let kept = seen.state.committed.receipts.iter().filter(|k| k.pipeline == self.pipeline);
        let chunks = seen.state.chunks.iter().flat_map(|c| &c.receipts);
        Ok(kept.map(|k| &k.receipt).chain(chunks).cloned().collect())
    }

    fn keep(&self, committed: &mut Committed, receipts: impl IntoIterator<Item = CommitReceipt>) {
        let kept = |receipt| Kept { pipeline: self.pipeline.clone(), receipt };
        committed.receipts.extend(receipts.into_iter().map(kept));
        let ours = |k: &Kept| k.pipeline == self.pipeline;
        let count = committed.receipts.iter().filter(|k| ours(k)).count();
        let mut excess = count.saturating_sub(RECEIPTS);
        committed.receipts.retain(|k| {
            let drop = excess > 0 && ours(k);
            excess -= usize::from(drop);
            !drop
        });
    }

    fn commit(&self, commit: Commit) -> Result<CommitReceipt> {
        let Commit { receipt, data, files, replaces } = commit;
        let earlier = self.seen.lock().unwrap().state.chunks.as_ref().map(|c| c.files.len());
        if replaces.is_none() && earlier.is_some() {
            return Err(Error::fatal("this run is replacing the target, so it cannot add to it"));
        }
        let whole = replaces.is_none() || receipt.last;
        let taking = files.iter().filter(|f| f.takes_place).count();
        if taking > 1 || (taking == 1 && !(replaces.is_some() && whole)) {
            let why = "only one file of a replace can take the place of another";
            return Err(Error::fatal(why));
        }
        let cancel = Cancel::default();
        #[cfg(test)]
        if self.options.broken == Some(Broken::Early) {
            for file in &files {
                let _ = self.finish(file, &cancel);
            }
        }
        let change = |state: &mut State| {
            let (receipt, mut files) = (receipt.clone(), files.clone());
            if !whole {
                let chunks = state.chunks.get_or_insert_with(|| Chunks {
                    pipeline: self.pipeline.clone(),
                    run_id: self.run_id.clone(),
                    data: Value::Null,
                    files: vec![],
                    receipts: vec![],
                });
                chunks.data = data.clone();
                chunks.files.append(&mut files);
                chunks.receipts.push(receipt);
                return;
            }
            let before = state.committed.clone();
            let mut receipts = vec![receipt];
            if replaces.is_some() {
                if let Some(mut chunks) = state.chunks.take() {
                    chunks.files.append(&mut files);
                    chunks.receipts.append(&mut receipts);
                    (files, receipts) = (chunks.files, chunks.receipts);
                }
            }
            self.keep(&mut state.committed, receipts);
            state.committed.data = data.clone();
            let mut delete = replaces.clone().unwrap_or_default();
            delete.retain(|key| files.iter().all(|f| f.upload.key != *key));
            if !files.is_empty() || !delete.is_empty() {
                state.publishing = Some(Publishing { files, delete, before });
            }
        };
        #[cfg(not(test))]
        let always = false;
        #[cfg(test)]
        let always = self.options.broken == Some(Broken::NoFence);
        let decided = self.write_when(&mut self.seen.lock().unwrap(), always, &cancel, &change);
        let unknown = |e: Error| Error::new(ErrorClass::CommitUnknown, e.message);
        match decided {
            Ok(()) => {}
            Err(Refused::Unknown(e)) => return Err(unknown(e)),
            Err(Refused::Failed(e)) => return Err(e),
            Err(Refused::Lost(state)) => {
                // It counts if it was written before the other run came, which then publishes it.
                let kept = Kept { pipeline: self.pipeline.clone(), receipt };
                let has = |s: Box<State>| s.committed.receipts.contains(&kept);
                let committed = state.is_some_and(has);
                return Err(if committed { unknown(self.taken()) } else { self.taken() });
            }
        }
        match self.publish(&cancel) {
            Ok(Published::Yes) => {}
            Ok(Published::Undone) => return Err(self.expired()),
            Err(e) => return Err(unknown(e)),
        }
        if whole {
            self.forget_begun(&cancel);
            if earlier.is_some() {
                self.clean(&cancel);
            }
        }
        Ok(receipt)
    }

    /// Makes visible what is decided.
    fn publish(&self, cancel: &Cancel) -> Result<Published> {
        let Some(todo) = self.seen.lock().unwrap().state.publishing.clone() else {
            return Ok(Published::Yes);
        };
        let failed = |e: Problem| e.unexpected(&self.address);
        let at_once = self.options.at_once;
        #[cfg(test)]
        let todo = {
            // Several are sent at a time, so any may be the first to arrive.
            let mut todo = todo;
            if self.next_write().ends_with(['1', '3', '5', '7', '9']) {
                todo.files.reverse();
            }
            todo
        };
        // All of them, even if one is gone: an upload that is finished or gone cannot be finished
        // by a request that arrives late, so what is deleted then stays away. The one that takes
        // the place of another is finished last: if any other is gone, the load is undone with
        // the file it would have replaced still untouched.
        let (taking, rest): (Vec<_>, Vec<_>) =
            todo.files.clone().into_iter().partition(|f| f.takes_place);
        let finish = |files: &[Ready]| {
            each(files, at_once, |f| {
                #[cfg(test)]
                if self.options.broken == Some(Broken::HastyUndo) && !self.finish(f, cancel)? {
                    return Err(Problem::Missing);
                }
                self.finish(f, cancel)
            })
        };
        for files in [&rest, &taking] {
            let done = finish(files);
            #[cfg(test)]
            if matches!(done, Err(Problem::Missing)) {
                self.undo(todo, cancel)?;
                return Ok(Published::Undone);
            }
            if done.map_err(failed)?.contains(&false) {
                self.undo(todo, cancel)?;
                return Ok(Published::Undone);
            }
        }
        each(&todo.delete, at_once, |key| self.store.delete(key, cancel)).map_err(failed)?;
        match self.write(cancel, &|s| s.publishing = None) {
            // Whoever came does all this again, which changes nothing.
            Ok(()) | Err(Refused::Lost(_)) => Ok(Published::Yes),
            Err(e) => Err(self.error(e)),
        }
    }

    /// `false` if the upload is gone without having been finished.
    fn finish(&self, file: &Ready, cancel: &Cancel) -> std::result::Result<bool, Problem> {
        match self.store.finish(&file.upload, cancel) {
            Ok(()) => return Ok(true),
            Err(Problem::Missing) => {}
            Err(e) => return Err(e),
        }
        // Some stores say this too if it is finished already.
        let found = match self.store.head(&file.upload.key, cancel) {
            Err(Problem::Missing) => return Ok(false),
            other => other?,
        };
        Ok(match found.load {
            Some(load) => load == file.load,
            None => Some(found.object.version.tag) != file.was,
        })
    }

    /// Goes back to before a commit that cannot be completed.
    fn undo(&self, todo: Publishing, cancel: &Cancel) -> Result<()> {
        // If someone else has the target, they do this, and may be done.
        self.write(cancel, &|_| {}).map_err(|e| self.error(e))?;
        // A file that takes the place of another is finished last, so it never got there.
        let new: Vec<_> = todo.files.iter().filter(|f| !f.takes_place).collect();
        let deleted = each(&new, self.options.at_once, |f| self.store.delete(f.key(), cancel));
        deleted.map_err(|e| e.unexpected(&self.address))?;
        let back = |s: &mut State| {
            s.committed = todo.before.clone();
            s.publishing = None;
        };
        self.write(cancel, &back).map_err(|e| self.error(e))
    }

    fn note_key(&self) -> String {
        format!("{}/uploads/{}", self.home, self.session)
    }

    /// Waits until there is room for another part.
    fn one_more(&self) {
        let sending = self.sending.lock().unwrap();
        let most = self.options.all_parts;
        *self.sent.wait_while(sending, |n| *n >= most).unwrap() += 1;
    }

    fn one_less(&self) {
        *self.sending.lock().unwrap() -= 1;
        self.sent.notify_one();
    }

    /// Remembers an upload, so that another run can give it up if this one is killed.
    fn begun(&self, key: &str, id: &str, cancel: &Cancel) -> std::result::Result<(), Problem> {
        let mut begun = self.begun.lock().unwrap();
        begun.all.push((key.into(), id.into()));
        if begun.noted.is_some_and(|t| t.elapsed() < self.options.note) {
            return Ok(());
        }
        let body = serde_json::to_vec(&begun.all).expect("names are plain data");
        self.store.put(&self.note_key(), body.into(), When::Always, cancel)?;
        begun.noted = Some(Instant::now());
        Ok(())
    }

    fn forget_begun(&self, cancel: &Cancel) {
        let begun = std::mem::take(&mut *self.begun.lock().unwrap());
        if begun.noted.is_some() {
            let _ = self.store.delete(&self.note_key(), cancel);
        }
    }

    /// The uploads that the state still needs.
    fn needed(&self) -> Vec<String> {
        let seen = self.seen.lock().unwrap();
        let chunks = seen.state.chunks.iter().flat_map(|c| &c.files);
        let publishing = seen.state.publishing.iter().flat_map(|p| &p.files);
        chunks.chain(publishing).map(|f| f.upload.id.clone()).collect()
    }

    fn abort(&self, cancel: &Cancel) {
        if self.seen.lock().unwrap().unsure || self.lost.load(SeqCst) {
            // The next run knows more.
            return;
        }
        let needed = self.needed();
        let all = self.begun.lock().unwrap().all.clone();
        let (keep, drop): (Vec<_>, Vec<_>) =
            all.into_iter().partition(|(_, id)| needed.contains(id));
        let gone =
            each(&drop, self.options.at_once, |(key, id)| self.store.give_up(key, id, cancel));
        if gone.is_ok() && keep.is_empty() {
            self.forget_begun(cancel);
        }
    }

    /// Clears what runs before us have left. If that fails, the next run tries again.
    fn clean(&self, cancel: &Cancel) {
        let Ok(found) = self.store.list(&format!("{}/", self.home), cancel) else { return };
        let needed = self.needed();
        let chunks = self.seen.lock().unwrap().state.chunks.is_some();
        for object in found {
            let name = &object.key[self.home.len() + 1..];
            let done = match name.split_once('/') {
                None => name != "state",
                Some(("uploads", session)) => {
                    session != self.session && self.clean_uploads(&object.key, &needed, cancel)
                }
                Some(("chunks", _)) => !chunks,
                Some(_) => false,
            };
            if done {
                let _ = self.store.delete(&object.key, cancel);
            }
        }
    }

    /// `true` if none of the uploads noted there is left.
    fn clean_uploads(&self, note: &str, needed: &[String], cancel: &Cancel) -> bool {
        let Ok((body, _)) = self.store.get(note, cancel) else { return false };
        let all: Vec<(String, String)> = serde_json::from_slice(&body).unwrap_or_default();
        let (keep, drop): (Vec<_>, Vec<_>) = all.iter().partition(|(_, id)| needed.contains(id));
        let gone =
            each(&drop, self.options.at_once, |(key, id)| self.store.give_up(key, id, cancel));
        gone.is_ok() && keep.is_empty()
    }
}
