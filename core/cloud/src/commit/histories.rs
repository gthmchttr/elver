//! Random histories of loads that crash, lose answers and get in each other's way, run with the
//! real code on a store in memory. Only one run moves at a time, and after every request it is
//! drawn who is next, so the same seed gives the same history.

use super::*;
use crate::memory::{Client, Fate, Memory, Network, Quirks};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::mpsc::{Receiver, SyncSender};

fn address(folder: &str) -> Address {
    Address::parse("s3://bucket").unwrap().at(format!("{folder}t"))
}

pub(crate) struct Dice(pub u64);

impl Dice {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    /// True this many times out of a thousand.
    fn often(&mut self, times: u64) -> bool {
        self.below(1000) < times
    }
}

type Shared<T> = Arc<Mutex<T>>;

/// What the runs were told, to compare with what the store has in the end.
#[derive(Default)]
struct Told {
    /// Loads that must be there, and those that must not.
    yes: Vec<String>,
    no: Vec<String>,
}

/// What every commit leaves as `data`: which rows of which pipeline should be visible, and all
/// loads so far.
#[derive(Clone, Default, Serialize, Deserialize)]
struct Books {
    rows: BTreeMap<String, (u64, u64)>,
    loads: Vec<String>,
}

/// All files of a target and its private ones.
fn names(store: &dyn Objects, folder: &str) -> std::result::Result<Vec<String>, Problem> {
    let found = store.list(folder, &Cancel::default())?;
    let mut names: Vec<_> = found.into_iter().map(|o| o.key).collect();
    names.sort();
    Ok(names)
}

fn visible(
    store: &dyn Objects,
    folder: &str,
) -> std::result::Result<BTreeMap<String, Vec<u64>>, Problem> {
    let mut rows: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    for key in names(store, folder)? {
        if !key.contains(HOME) {
            let (body, _) = store.get(&key, &Cancel::default())?;
            let file: (String, Vec<u64>, u64) = serde_json::from_slice(&body)
                .unwrap_or_else(|_| panic!("{key} is not a whole file"));
            rows.entry(file.0).or_default().extend(file.1);
        }
    }
    rows.values_mut().for_each(|r| r.sort_unstable());
    Ok(rows)
}

fn options(broken: Option<Broken>, small: bool) -> Options {
    Options {
        beat: Duration::MAX,
        patience: Duration::ZERO,
        poll: Duration::ZERO,
        note: Duration::ZERO,
        // Real stores want large ones, except for the last.
        part: if small { 16 } else { 5 << 20 },
        parts: 0,
        all_parts: 1,
        at_once: 1,
        broken,
    }
}

struct Run {
    target: Target,
    /// What the names of all objects begin with.
    folder: String,
    dice: Shared<Dice>,
    told: Shared<Told>,
    pipeline: String,
    id: String,
    session: String,
    broken: Option<Broken>,
    /// The target is one file.
    single: bool,
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Append,
    Replace,
    /// In this many chunks.
    Chunks(u32),
}

impl Run {
    fn draw(&self, n: u64) -> u64 {
        self.dice.lock().unwrap().below(n)
    }

    fn lock(&self, attempt: u32) -> Result<Held> {
        let session = format!("{}-{attempt}", self.session);
        let cancel = Cancel::default();
        let options = options(self.broken, self.folder.is_empty());
        Held::lock_as(session, &self.target, &self.pipeline, &self.id, options, &cancel)
    }

    /// As the runner does it: if the outcome is unknown, ask the same target and then a new one.
    fn go(&self, mode: Mode) -> Result<()> {
        let held = self.lock(0)?;
        let result = self.load(&held, mode);
        if result.is_err() && self.draw(2) == 0 {
            held.abort();
        }
        result
    }

    fn load(&self, held: &Held, mode: Mode) -> Result<()> {
        let chunks = if let Mode::Chunks(n) = mode { n } else { 1 };
        let last = held.last_commit()?;
        let going_on = last.as_ref().filter(|r| r.run_id == self.id && !r.last);
        // A run does not change what it does when it is started again.
        let mode = going_on.map_or(mode, |r| Mode::Chunks(r.chunk + 2));
        let (mut chunk, mut from) = match (going_on, &last, mode) {
            (Some(r), ..) => (r.chunk + 1, cursor(r)),
            (None, Some(r), Mode::Append) => (0, cursor(r)),
            _ => (0, 0),
        };
        if last.as_ref().is_some_and(|r| r.run_id == self.id && r.last) {
            return Ok(());
        }
        let chunks = chunks.max(chunk + 1);
        loop {
            let last = chunk + 1 == chunks;
            let to = from + self.draw(5) + u64::from(mode != Mode::Append);
            self.chunk(held, mode, chunk, last, from, to)?;
            if last {
                return Ok(());
            }
            (chunk, from) = (chunk + 1, to);
        }
    }

    fn chunk(
        &self,
        held: &Held,
        mode: Mode,
        chunk: u32,
        last: bool,
        from: u64,
        to: u64,
    ) -> Result<()> {
        let cancel = Cancel::default();
        let failed = |e: Problem| e.unexpected(&self.target.address);
        let replace = mode != Mode::Append;
        let chunks = held.chunk_data()?.is_some();
        let mut old = vec![];
        if replace && last {
            let all = self.target.store.list(&self.folder, &cancel).map_err(failed)?;
            old = all.into_iter().map(|o| o.key).filter(|k| !k.contains(HOME)).collect();
        }
        let rows: Vec<u64> = (from..to).collect();
        let mut count = (1 + self.draw(3)).min(rows.len() as u64) as usize;
        if self.single || (replace && !chunks) {
            count = count.max(1);
        }
        if self.single {
            count = 1;
        }
        let name = format!("{}-{}-{chunk}-{}", self.session, self.id, held.shared.next_write());
        let takes_place = replace && last && !chunks && old.len() == 1;
        let mut files = vec![];
        for i in 0..count {
            let part: Vec<_> = rows.iter().skip(i).step_by(count).collect();
            let key = match (self.single, takes_place && i == 0) {
                (true, _) => format!("{}t", self.folder),
                (_, true) => old[0].clone(),
                _ => format!("{}t/{name}-{i}", self.folder),
            };
            // With and without a difference between files of the same rows.
            let salt = self.draw(2);
            let body = serde_json::to_vec(&(&self.pipeline, part, salt)).unwrap();
            let taking = self.single || (takes_place && i == 0);
            let mut file = held.upload(&key, taking, 0, &cancel);
            file.write(&body)?;
            files.push(file.finish()?);
            if self.draw(8) == 0 {
                held.shared.beat(&cancel);
            }
        }
        let data = held.chunk_data()?.unwrap_or(held.data()?);
        let mut books: Books = serde_json::from_value(data).unwrap_or_default();
        let load = format!("{name}-load");
        let own = books.rows.entry(self.pipeline.clone()).or_default();
        let begin = if replace { 0 } else { own.0 };
        *own = (begin, to);
        if replace {
            // Rows of the others are gone, but they go on where they were.
            for (_, r) in books.rows.iter_mut().filter(|(p, _)| **p != self.pipeline) {
                r.0 = r.1;
            }
        }
        books.loads.push(load.clone());
        let state = json!({ "cursor": to, "load": load });
        let receipt =
            CommitReceipt { run_id: self.id.clone(), chunk, last, rows: to - from, state };
        let commit = Commit {
            receipt: receipt.clone(),
            data: serde_json::to_value(books).unwrap(),
            files,
            replaces: replace.then_some(old),
        };
        let done = match held.commit(commit) {
            Ok(same) => {
                assert_eq!(same, receipt);
                Ok(true)
            }
            Err(e) if e.class == ErrorClass::CommitUnknown => {
                let mut found = held.lookup(&self.id, chunk);
                for attempt in 1..3 {
                    if found.is_err() {
                        found = self.lock(attempt).and_then(|h| h.lookup(&self.id, chunk));
                    }
                }
                // If a second process of the same run made this commit, ours must have failed.
                found.map(|r| r.is_some_and(|r| r.state["load"] == load))
            }
            // The store said no, or another run was faster.
            Err(_) if self.crashed() => return Err(Error::fatal("crashed")),
            Err(_) => Ok(false),
        };
        // Chunks count with the last one. Until then another run may drop them.
        if last {
            let mut told = self.told.lock().unwrap();
            match done {
                Ok(true) => told.yes.push(load),
                Ok(false) => told.no.push(load),
                Err(_) => {}
            }
        }
        match done? {
            true => Ok(()),
            false => Err(Error::fatal("not committed")),
        }
    }

    fn crashed(&self) -> bool {
        CRASHED.with(|c| c.get().is_some_and(|c: &Arc<Client>| c.dead()))
    }
}

thread_local! {
    static CRASHED: std::cell::OnceCell<Arc<Client>> = const { std::cell::OnceCell::new() };
}

fn cursor(receipt: &CommitReceipt) -> u64 {
    receipt.state["cursor"].as_u64().unwrap()
}

/// A run in its own thread, which only moves when it is told to.
struct Live {
    go: SyncSender<()>,
    stopped: Receiver<bool>,
    thread: JoinHandle<()>,
}

struct History {
    network: Arc<Network>,
    folder: String,
    dice: Shared<Dice>,
    told: Shared<Told>,
    broken: Option<Broken>,
    single: bool,
    faults: bool,
    started: u32,
}

impl History {
    fn start(&mut self, faults: bool) -> Live {
        self.started += 1;
        let (go, wait) = std::sync::mpsc::sync_channel::<()>(0);
        let (stop, stopped) = std::sync::mpsc::sync_channel(0);
        let dice = self.dice.clone();
        let draw = |n| self.dice.lock().unwrap().below(n);
        let mode = match draw(8) {
            0..=3 if !self.single => Mode::Append,
            4 | 5 if !self.single => Mode::Chunks(1 + draw(3) as u32),
            _ => Mode::Replace,
        };
        let pipeline = if draw(3) == 0 { "q" } else { "p" };
        // Now and then a run is started again with its id.
        let again = if draw(4) == 0 { 1 } else { 0 };
        let session = self.started;
        let run = (
            self.told.clone(),
            format!("r{}", (self.started - again).max(1)),
            format!("s{session}"),
            self.broken,
            self.single,
        );
        let (network, folder) = (self.network.clone(), self.folder.clone());
        let faults = faults && self.faults;
        let thread = std::thread::spawn(move || {
            let turn = (Mutex::new(wait), stop.clone());
            let fate = {
                let dice = dice.clone();
                move |changes: bool| {
                    let _ = turn.1.send(false);
                    let _ = turn.0.lock().unwrap().recv();
                    let mut dice = dice.lock().unwrap();
                    if !faults {
                        return Fate::Fine;
                    }
                    match dice.below(1000) {
                        0..10 => Fate::CrashBefore,
                        10..15 => Fate::Busy,
                        15..40 if changes => Fate::CrashAfter,
                        40..50 if changes => Fate::CrashLate,
                        50..80 if changes => Fate::AnswerLost,
                        80..110 if changes => Fate::Late,
                        110..125 if changes => Fate::NoAnswer,
                        _ => Fate::Fine,
                    }
                }
            };
            let client = Arc::new(Client::new(network, fate));
            CRASHED.with(|c| drop(c.set(client.clone())));
            let address = address(&folder);
            let (told, id, session, broken, single) = run;
            let target = Target { store: client, address };
            let pipeline = pipeline.into();
            let run = Run { target, folder, dice, told, pipeline, id, session, broken, single };
            let _ = run.go(mode);
            let _ = stop.send(true);
        });
        assert_eq!(stopped.recv(), Ok(false), "every run begins with a request");
        Live { go, stopped, thread }
    }

    /// Lets a run make one request. `false` when it has ended.
    fn step(live: &Live) -> bool {
        live.go.send(()).unwrap();
        !live.stopped.recv().unwrap_or(true)
    }

    fn check(&self) -> std::result::Result<(), String> {
        let store = &*self.network.store;
        let state = read_state(store, &address(&self.folder), &Cancel::default());
        let state = state.map_err(|e| e.to_string())?.ok_or("there is no state")?.0;
        let books: Books = serde_json::from_value(state.committed.data).unwrap_or_default();
        let seen = visible(store, &self.folder).map_err(|e| e.to_string())?;
        for (pipeline, (from, to)) in &books.rows {
            let rows = seen.get(pipeline).cloned().unwrap_or_default();
            if !rows.iter().copied().eq(*from..*to) {
                return Err(format!("{pipeline} should have {from}..{to} and has {rows:?}"));
            }
            let mut ours = state.committed.receipts.iter().filter(|k| k.pipeline == *pipeline);
            let last = ours.next_back().map(|k| cursor(&k.receipt));
            if last != Some(*to) {
                return Err(format!("{pipeline} has rows to {to} and a receipt for {last:?}"));
            }
        }
        if seen.keys().any(|p| !books.rows.contains_key(p)) {
            return Err("there are rows of an unknown pipeline".into());
        }
        let told = self.told.lock().unwrap();
        if let Some(load) = told.yes.iter().find(|l| !books.loads.contains(l)) {
            return Err(format!("{load} was reported and is not there"));
        }
        if let Some(load) = told.no.iter().find(|l| books.loads.contains(l)) {
            return Err(format!("{load} was reported as failed and is there"));
        }
        Ok(())
    }
}

/// Runs one history on a store in memory and says what is wrong in the end.
fn history(seed: u64, broken: Option<Broken>) -> std::result::Result<(), String> {
    let mut dice = Dice(seed.wrapping_mul(0x2545_f491_4f6c_dd1d));
    let azure = dice.often(400);
    let finish_again = dice.often(500);
    let quirks =
        Quirks { azure, finish_again, same_tag: !azure && dice.often(500), careless: false };
    let expiry = [0, 3, 20][dice.below(3) as usize];
    let store = Arc::new(Memory::new(quirks));
    let expire = |pick| store.expire(pick);
    history_on(store.clone(), "", dice, broken, expiry, &expire, true)
}

/// The same on any store. `expire` is called this many times out of a thousand.
pub(crate) fn history_on(
    store: Arc<dyn Objects>,
    folder: &str,
    mut dice: Dice,
    broken: Option<Broken>,
    expiry: u64,
    expire: &dyn Fn(u64),
    tidy: bool,
) -> std::result::Result<(), String> {
    let single = dice.often(200);
    let faults = !dice.often(50);
    let network = Arc::new(Network::new(store.clone()));
    let dice = Arc::new(Mutex::new(dice));
    let mut history = History {
        network: network.clone(),
        folder: folder.into(),
        dice: dice.clone(),
        told: Shared::default(),
        broken,
        single,
        faults,
        started: 0,
    };
    let mut live: Vec<Live> = vec![];
    let draw = |n| dice.lock().unwrap().below(n);
    while history.started < 12 || !live.is_empty() {
        if history.started < 12 && (live.is_empty() || (live.len() < 3 && draw(1000) < 40)) {
            live.push(history.start(true));
        }
        if draw(1000) < 60 {
            network.arrive(draw(u64::MAX));
        }
        if draw(1000) < expiry {
            expire(draw(u64::MAX));
        }
        let pick = draw(live.len() as u64) as usize;
        if !History::step(&live[pick]) {
            let ended = live.swap_remove(pick);
            ended.thread.join().map_err(|_| "a run panicked")?;
        }
    }
    // Calm loads repair everything, whatever still arrives late.
    for _ in 0..3 {
        let last = history.start(false);
        while History::step(&last) {}
        last.thread.join().map_err(|_| "a calm run panicked")?;
        history.check()?;
        while network.arrive(draw(u64::MAX)) {}
        history.check()?;
    }
    let mut left = names(&*store, folder).map_err(|e| e.to_string())?;
    left.retain(|k| k.contains(HOME));
    // On a line that is still bad, a note may arrive after it was deleted. The next run clears it.
    if tidy && left != [format!("{folder}{HOME}/t/state")] {
        return Err(format!("not cleaned up: {left:?}"));
    }
    Ok(())
}

/// The wrong ones among this many histories. If mistakes are expected, one is enough.
fn wrong(count: u64, broken: Option<Broken>) -> Vec<(u64, String)> {
    // For runs after each other that do not repeat themselves.
    let first = std::env::var("ELVER_CLOUD_FIRST").ok().and_then(|n| n.parse().ok()).unwrap_or(0);
    let (next, count) = (AtomicU64::new(first), first + count);
    let found = Mutex::new(vec![]);
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| loop {
                let seed = next.fetch_add(1, SeqCst);
                let enough = broken.is_some() && !found.lock().unwrap().is_empty();
                if seed >= count || enough {
                    return;
                }
                if let Err(why) = history(seed, broken) {
                    found.lock().unwrap().push((seed, why));
                }
            });
        }
    });
    let mut found = found.into_inner().unwrap();
    found.sort();
    found
}

/// Set `ELVER_CLOUD_HISTORIES` for more of them.
#[test]
fn rows_and_receipts_agree_after_any_history() {
    let count = std::env::var("ELVER_CLOUD_HISTORIES").ok().and_then(|n| n.parse().ok());
    let count = count.unwrap_or(2_000);
    let wrong = wrong(count, None);
    let few: Vec<_> = wrong.iter().take(5).collect();
    assert!(wrong.is_empty(), "{} of {count} are wrong, such as {few:?}", wrong.len());
}

#[test]
fn mistakes_in_the_protocol_are_noticed() {
    for broken in [Broken::NoFence, Broken::Early, Broken::HastyUndo, Broken::LazyLookup] {
        assert!(!wrong(30_000, Some(broken)).is_empty(), "{broken:?} is not noticed");
    }
}
