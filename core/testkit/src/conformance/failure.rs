//! Kill the connector at random moments, then check that data and receipts agree exactly.

use super::drive::{self, Conn, Put};
use super::values::{many, pair, pairs, same, split};
use super::{ensure, Case, CheckResult, Ctx, Done};
use crate::data::{Row, TableDef};
use elver_protocol::*;
use serde_json::json;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::mpsc::channel;
use std::time::{Duration, Instant};

pub(super) const CASES: &[Case] = &[
    Case { name: "sink killed at random moments", needs: &[Feature::Sink], run: sink_killed },
    Case { name: "source killed at random moments", needs: &[Feature::Source], run: source_killed },
];

/// SplitMix64: all the randomness needed, and repeatable from the printed seed.
struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % limit.max(1)
    }
    fn delay(&mut self, up_to: Duration) -> Duration {
        Duration::from_micros(self.below(up_to.as_micros() as u64 + 1))
    }
}

/// When, if at all, the sink dies.
#[derive(Debug, Clone, Copy)]
enum Kill {
    Never,
    AfterStart(Duration),
    AfterCommitSent(Duration),
}

/// One destination and what must be in it.
struct Target {
    table: TableDef,
    mode: WriteMode,
    rows: Vec<Row>,
    receipt: Option<CommitReceipt>,
}

impl Target {
    fn next(&self, new: &[Row]) -> Vec<Row> {
        match self.mode {
            WriteMode::Append => [&self.rows, new].concat(),
            WriteMode::Replace => new.to_vec(),
            WriteMode::Merge => {
                let replaced = |r: &&Row| new.iter().all(|n| n[0] != r[0]);
                self.rows.iter().filter(replaced).chain(new).cloned().collect()
            }
        }
    }
}

#[derive(Default, Clone, Copy)]
struct Times {
    load: Duration,
    commit: Duration,
}

/// Loads, dying as told. While the commit runs, every look at a target must show all of the old
/// rows or all of the new ones.
fn attempt(
    ctx: &Ctx,
    run_id: &str,
    targets: &[&mut Target],
    puts: &[Put],
    kill: Kill,
    times: &mut Times,
) -> Result<(Result<()>, Option<Error>)> {
    let sink = Conn::sink(ctx)?;
    let names: Vec<_> = targets.iter().map(|t| t.table.name.as_str()).collect();
    let status = drive::lock_after_crash(&sink, &names, run_id)?;
    let (committing, started) = channel::<()>();
    let done = AtomicBool::new(false);
    let began = Instant::now();
    std::thread::scope(|scope| {
        let (sink, done, started_at) = (&sink, &done, began);
        let watcher = scope.spawn(move || -> Option<Error> {
            if let Kill::AfterStart(delay) = kill {
                std::thread::sleep(delay.saturating_sub(started_at.elapsed()));
                sink.client.kill();
            }
            started.recv().ok()?;
            if let Kill::AfterCommitSent(delay) = kill {
                std::thread::sleep(delay);
                sink.client.kill();
            }
            while !done.load(SeqCst) {
                for (target, put) in targets.iter().zip(puts) {
                    // The harness may find the database busy, which proves nothing either way.
                    let Ok(found) = ctx.sandbox.read_target(&target.table) else { continue };
                    let found = found.unwrap_or_default();
                    let schema = &target.table.schema;
                    let new = target
                        .next(&put.lanes.iter().flatten().flatten().cloned().collect::<Vec<_>>());
                    if same(&target.rows, &found, schema, "old").is_err() {
                        if let Err(e) = same(&new, &found, schema, "seen during commit") {
                            return Some(e);
                        }
                    }
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            None
        });
        let loaded = (|| {
            drive::prepare(sink, puts, &status)?;
            let staged = drive::write_all(sink, puts, 0)?;
            let spec = drive::commit_spec(0, true, &staged, &json!({"run": run_id}));
            let sent = Instant::now();
            let _ = committing.send(());
            drive::commit(sink, run_id, spec)?;
            times.commit = sent.elapsed();
            times.load = began.elapsed();
            Ok(())
        })();
        done.store(true, SeqCst);
        drop(committing);
        let seen = watcher.join().expect("watcher thread");
        Ok((loaded, seen))
    })
}

fn sink_killed(ctx: &Ctx) -> CheckResult {
    let modes = [
        (Feature::Append, WriteMode::Append, "app"),
        (Feature::Replace, WriteMode::Replace, "rep"),
        (Feature::Merge, WriteMode::Merge, "mrg"),
    ];
    let mut targets: Vec<Target> = modes
        .iter()
        .filter(|(f, ..)| ctx.has(*f))
        .map(|&(_, mode, name)| Target { table: pairs(name), mode, rows: vec![], receipt: None })
        .collect();
    ensure!(!targets.is_empty(), "a sink that can neither append, replace nor merge");
    if drive::at_most_once(ctx, &targets[0].table.name)? {
        return Ok(Done::NotTested("no receipt says how a commit ended".into()));
    }
    let mut random = Random(ctx.options.seed);
    let mut times = Times::default();
    // How far the loads got, so a reader can tell whether the kills reached the commit.
    let (mut died_before, mut died_after) = (0, 0);
    // The first two loads are left alone, to create the targets and time a commit.
    for round in 0..ctx.options.rounds + 2 {
        let group = ctx.has(Feature::CommitTogether) && (round < 2 || random.below(2) == 0);
        let first = if group { 0 } else { random.below(targets.len() as u64) as usize };
        let count = if group { targets.len() } else { 1 };
        let mut chosen: Vec<&mut Target> = targets.iter_mut().skip(first).take(count).collect();
        let start = random.below(200) as i64;
        let new = many(start..start + 20 + random.below(150) as i64, &format!("r{round}"));
        let puts: Vec<Put> = chosen
            .iter()
            .map(|t| Put::new(&t.table, t.mode, new.clone()).lanes(split(&new, 2)))
            .collect();
        let kill = match (round, random.below(3)) {
            (0 | 1, _) => Kill::Never,
            (_, 0) => Kill::AfterStart(random.delay(times.load)),
            _ => Kill::AfterCommitSent(random.delay(times.commit + times.commit / 4)),
        };
        let what = format!("round {round}, seed {}, {kill:?}", ctx.options.seed);
        let run_id = format!("run-{round}");
        let (loaded, seen) = attempt(ctx, &run_id, &chosen, &puts, kill, &mut times)
            .map_err(|e| e.context(&what))?;
        if let Some(e) = seen {
            return Err(e.context(format!("{what}: a partial commit was visible")));
        }
        if let (Kill::Never, Err(e)) = (kill, &loaded) {
            return Err(e.clone().context(format!("{what}: a load nothing disturbed failed")));
        }

        // Recover as the runner would, in a new process.
        let sink = Conn::sink(ctx)?;
        let names: Vec<_> = chosen.iter().map(|t| t.table.name.as_str()).collect();
        let status =
            drive::lock_after_crash(&sink, &names, "recover").map_err(|e| e.context(&what))?;
        let found = drive::lookup(&sink, &run_id, 0).map_err(|e| e.context(&what))?;
        ensure!(
            found.is_some() || loaded.is_err(),
            "{what}: commit succeeded but there is no receipt"
        );
        let rows = new.len() as u64;
        for (i, target) in chosen.iter_mut().enumerate() {
            if let Some(receipts) = &found {
                let expected = CommitReceipt {
                    run_id: run_id.clone(),
                    chunk: 0,
                    last: true,
                    rows,
                    state: json!({"run": run_id}),
                };
                ensure!(receipts[i] == expected, "{what}: wrong receipt {:?}", receipts[i]);
                target.rows = target.next(&new);
                target.receipt = Some(expected);
            }
            ensure!(
                status[i].last_commit == target.receipt,
                "{what}: the lock returns {:?}, expected {:?}",
                status[i].last_commit,
                target.receipt
            );
        }
        if loaded.is_err() {
            *(if found.is_some() { &mut died_after } else { &mut died_before }) += 1;
        }
        let state = if found.is_some() { "has" } else { "has no" };
        for target in &targets {
            let found = ctx.sandbox.read_target(&target.table)?.unwrap_or_default();
            let what = format!("{what}: run {state} receipt, but {:?}", target.table.name);
            same(&target.rows, &found, &target.table.schema, &what)?;
        }
    }
    ctx.note(format!(
        "sink kills: {died_before} loads died without committing, {died_after} died after \
         committing, of {} rounds",
        ctx.options.rounds
    ));
    Ok(Done::Checked)
}

fn source_killed(ctx: &Ctx) -> CheckResult {
    let table = pairs("victim");
    let rows = many(0..5000, "v");
    ctx.sandbox.seed(&table, &rows)?;
    let (table, mut rows) = super::source::as_read(ctx, &table, &rows);
    let mode = super::source::full_read(ctx);
    let mut random = Random(ctx.options.seed ^ 1);

    let began = Instant::now();
    let source = Conn::source(ctx)?;
    let (got, end) = super::source::read(&source, &table, &[], mode.clone(), 2)?;
    let whole = began.elapsed();
    same(&rows, &got, &table.schema, "the undisturbed read")?;
    // With a position, also die around an acknowledgement and check nothing is lost.
    let mut position = end.position;
    let mut state = got;
    for round in 0..ctx.options.rounds {
        let what = format!("round {round}, seed {}", ctx.options.seed);
        let delay = random.delay(whole);
        let source = Conn::source(ctx)?;
        let next = match &position {
            Some(_) => {
                let new = pair(10_000 + i64::from(round), "later");
                ctx.sandbox.apply(&table, &[super::Change::Insert(new.clone())])?;
                rows.push(new);
                ReadMode::Resume { position: position.clone(), max_rows: None }
            }
            None => mode.clone(),
        };
        let resumed = position.is_some();
        let outcome = std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(delay);
                source.client.kill();
            });
            if let Some(position) = &position {
                let _ = source.call(Request::Acknowledge { position: position.clone() });
            }
            let base: &[Row] = if resumed { &state } else { &[] };
            super::source::read(&source, &table, base, next.clone(), 2)
        });
        // Success must mean everything; failure must leave the source readable.
        let (got, end) = match outcome {
            Ok(done) => done,
            Err(_) => {
                let source = Conn::source(ctx)?;
                let base: &[Row] = if resumed { &state } else { &[] };
                super::source::read(&source, &table, base, next, 2)
                    .map_err(|e| e.context(format!("{what}: after a killed read")))?
            }
        };
        same(&rows, &got, &table.schema, &what)?;
        if resumed {
            (state, position) = (got, end.position);
        }
    }
    Ok(Done::Checked)
}
