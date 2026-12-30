//! The connector as a sink, fed by the test source.

use super::drive::{self, Conn, Put};
use super::values::{self, many, pair, pairs, split, target_empty, target_holds};
use super::{ensure, Case, CheckResult, Ctx, Done};
use crate::data::{Cell, Row, TableDef};
use crate::peer::Feed;
use elver_protocol::{ColumnType as T, *};
use serde_json::json;
use std::time::Duration;

use Feature::{Alter, Append, Chunks, CommitTogether, Deletes, Merge, Replace, Sink};

pub(super) const CASES: &[Case] = &[
    Case { name: "every type and value", needs: &[Sink], run: types },
    Case { name: "zero rows", needs: &[Sink], run: zero_rows },
    Case { name: "very wide rows", needs: &[Sink], run: wide },
    Case { name: "values of several MB", needs: &[Sink], run: large },
    Case { name: "reported schema accepts the same load again", needs: &[Sink], run: schema_again },
    Case { name: "nothing is visible before commit", needs: &[Sink], run: invisible },
    Case { name: "a lane cut short commits nothing", needs: &[Sink], run: cut_lane },
    Case { name: "a wrong row count commits nothing", needs: &[Sink], run: wrong_count },
    Case { name: "receipts and state come back with the lock", needs: &[Sink], run: receipts },
    Case { name: "the lock is exclusive and dies with its owner", needs: &[Sink], run: locked },
    Case { name: "lanes written at the same time", needs: &[Sink], run: concurrent },
    Case { name: "append adds rows", needs: &[Append, Sink], run: append },
    Case { name: "append keeps changes as history", needs: &[Append, Sink], run: history },
    Case { name: "replace swaps all rows", needs: &[Replace, Sink], run: replace },
    Case { name: "merge upserts and deduplicates", needs: &[Merge, Sink], run: merge },
    Case { name: "merge ranks duplicates by cursor", needs: &[Merge, Sink], run: merge_cursor },
    Case { name: "merge refuses null keys", needs: &[Merge, Sink], run: null_keys },
    Case { name: "changes apply by sequence", needs: &[Deletes, Merge, Sink], run: deletes },
    Case { name: "safe schema changes", needs: &[Alter, Sink], run: alter },
    Case { name: "merge leaves other columns alone", needs: &[Merge, Sink], run: other_columns },
    Case { name: "a load in chunks", needs: &[Chunks, Sink], run: chunks },
    Case { name: "several targets commit together", needs: &[CommitTogether, Sink], run: together },
];

/// For checks that are not about the mode: one the sink has.
pub(super) fn base_mode(ctx: &Ctx) -> Result<WriteMode> {
    if ctx.has(Append) {
        Ok(WriteMode::Append)
    } else {
        ctx.caps().require(Replace)?;
        Ok(WriteMode::Replace)
    }
}

fn types(ctx: &Ctx) -> CheckResult {
    let mode = base_mode(ctx)?;
    let (table, rows, excluded) = values::every_type(ctx, Role::Sink, "all_types");
    drive::load(ctx, "types", &[Put::new(&table, mode, rows.clone()).lanes(split(&rows, 2))])?;
    target_holds(ctx, &table, &rows, "after loading every type")?;

    // What the system cannot hold must be refused, never altered.
    for (i, (ty, value)) in excluded.into_iter().enumerate() {
        let name = format!("refused_{i}");
        let table = TableDef::new(&name, &[("id", T::Int64), ("v", ty)], &["id"]);
        let row = vec![vec![Cell::Int(1), value.clone()]];
        let loaded = drive::load(ctx, &name, &[Put::new(&table, mode, row)]);
        ensure!(loaded.is_err(), "{value:?} was declared unholdable but accepted");
        target_empty(ctx, &table, "after refusing a value")?;
    }
    Ok(Done::Checked)
}

fn zero_rows(ctx: &Ctx) -> CheckResult {
    let table = pairs("empty");
    let receipts = drive::load(ctx, "zero", &[Put::new(&table, base_mode(ctx)?, vec![])])?;
    ensure!(receipts[0].rows == 0, "receipt counts {} rows", receipts[0].rows);
    target_holds(ctx, &table, &[], "after loading no rows")?;
    Ok(Done::Checked)
}

pub(super) fn wide_table(name: &str) -> (TableDef, Vec<Row>) {
    let names: Vec<_> = (0..500).map(|i| format!("c{i}")).collect();
    let types = [T::Int64, T::Text, T::Bool, T::Float64];
    let mut columns = vec![("id", T::Int64)];
    columns.extend(names.iter().enumerate().map(|(i, n)| (n.as_str(), types[i % 4].clone())));
    let cell = |row: i64, i: usize| match i % 4 {
        0 => Cell::Int(row * 1000 + i as i64),
        1 => Cell::text(format!("{row}:{i}")),
        2 => Cell::Bool(i % 8 == 2),
        _ => Cell::Null,
    };
    let row = |r: i64| {
        std::iter::once(Cell::Int(r)).chain((0..names.len()).map(|i| cell(r, i))).collect()
    };
    (TableDef::new(name, &columns, &["id"]), (0..3).map(row).collect())
}

fn wide(ctx: &Ctx) -> CheckResult {
    let (table, rows) = wide_table("wide");
    drive::load(ctx, "wide", &[Put::new(&table, base_mode(ctx)?, rows.clone())])?;
    target_holds(ctx, &table, &rows, "after loading wide rows")?;
    Ok(Done::Checked)
}

pub(super) fn large_table(name: &str) -> (TableDef, Vec<Row>) {
    let table = TableDef::new(name, &[("id", T::Int64), ("t", T::Text), ("b", T::Binary)], &["id"]);
    let text = "é\n\"x".repeat(600_000);
    let bytes = (0..3_000_000u32).map(|i| (i % 251) as u8).collect();
    let rows = vec![vec![Cell::Int(1), Cell::Text(text), Cell::Bytes(bytes)]];
    (table, rows)
}

fn large(ctx: &Ctx) -> CheckResult {
    let (table, rows) = large_table("large");
    // What the system cannot hold must be refused, never altered, however large it is.
    if values::unholdable(ctx, Role::Sink, &table, &rows).is_some() {
        let loaded = drive::load(ctx, "large", &[Put::new(&table, base_mode(ctx)?, rows)]);
        ensure!(loaded.is_err(), "a value declared unholdable was accepted");
        target_empty(ctx, &table, "after refusing large values")?;
        return Ok(Done::Checked);
    }
    drive::load(ctx, "large", &[Put::new(&table, base_mode(ctx)?, rows.clone())])?;
    target_holds(ctx, &table, &rows, "after loading large values")?;
    Ok(Done::Checked)
}

fn schema_again(ctx: &Ctx) -> CheckResult {
    let (table, rows, _) = values::every_type(ctx, Role::Sink, "again");
    let put = [Put::new(&table, base_mode(ctx)?, rows)];
    drive::load(ctx, "one", &put)?;
    let sink = Conn::sink(ctx)?;
    let status = drive::lock(&sink, &["again"], "two")?;
    ensure!(status[0].schema.is_some(), "no schema reported for an existing target");
    if let Some(existing) = &status[0].schema {
        let changes = table.schema.changes_for(existing)?;
        ensure!(changes.is_empty(), "the reported schema would force changes: {changes:?}");
    }
    Ok(Done::Checked)
}

fn invisible(ctx: &Ctx) -> CheckResult {
    let table = pairs("hidden");
    let old = many(0..5, "old");
    let mode = base_mode(ctx)?;
    drive::load(ctx, "seed", &[Put::new(&table, mode, old.clone())])?;

    let sink = Conn::sink(ctx)?;
    let puts = [Put::new(&table, mode, many(10..20, "new"))];
    let status = drive::lock(&sink, &["hidden"], "staged")?;
    drive::prepare(&sink, &puts, &status)?;
    drive::write_all(&sink, &puts, 0)?;
    target_holds(ctx, &table, &old, "with rows staged but not committed")?;
    sink.call(Request::Abort)?;
    target_holds(ctx, &table, &old, "after abort")?;

    // A crash with rows staged must leave nothing for the next run to pick up.
    let sink = Conn::sink(ctx)?;
    let status = drive::lock(&sink, &["hidden"], "crashed")?;
    drive::prepare(&sink, &puts, &status)?;
    drive::write_all(&sink, &puts, 0)?;
    sink.client.kill();
    target_holds(ctx, &table, &old, "after a crash before commit")?;
    let next = many(30..33, "next");
    let sink = Conn::sink(ctx)?;
    let status = drive::lock_after_crash(&sink, &["hidden"], "next")?;
    let puts = [Put::new(&table, mode, next.clone())];
    drive::prepare(&sink, &puts, &status)?;
    let staged = drive::write_all(&sink, &puts, 0)?;
    drive::commit(&sink, "next", drive::commit_spec(0, true, &staged, &json!(null)))?;
    let expected = if mode == WriteMode::Append { [old, next].concat() } else { next };
    target_holds(ctx, &table, &expected, "after the run following a crash")?;
    Ok(Done::Checked)
}

fn cut_lane(ctx: &Ctx) -> CheckResult {
    let table = pairs("cut");
    let sink = Conn::sink(ctx)?;
    let puts = [Put::new(&table, base_mode(ctx)?, vec![])];
    let status = drive::lock(&sink, &["cut"], "cut")?;
    drive::prepare(&sink, &puts, &status)?;
    let (lane, waiting) = drive::open_lane(&sink, Slot { stream: 0, partition: 0, chunk: 0 })?;
    let mut feed = Feed::connect(&lane, &puts[0].lane_schema()?)?;
    feed.send(&many(0..10, "half"))?;
    drop(feed);
    ensure!(sink.wait(waiting).is_err(), "a lane without its trailer was reported as written");
    let spec = drive::commit_spec(0, true, &[10], &json!(null));
    ensure!(sink.call(Request::Commit(spec)).is_err(), "committed after a lane was cut short");
    target_empty(ctx, &table, "after a lane was cut short")?;
    Ok(Done::Checked)
}

fn wrong_count(ctx: &Ctx) -> CheckResult {
    let table = pairs("count");
    for claimed in [9, 11] {
        let sink = Conn::sink(ctx)?;
        let puts = [Put::new(&table, base_mode(ctx)?, many(0..10, "n"))];
        let status = drive::lock(&sink, &["count"], "count")?;
        drive::prepare(&sink, &puts, &status)?;
        drive::write_all(&sink, &puts, 0)?;
        let spec = drive::commit_spec(0, true, &[claimed], &json!(null));
        ensure!(sink.call(Request::Commit(spec)).is_err(), "committed with a wrong row count");
        target_empty(ctx, &table, "after a refused commit")?;
    }
    Ok(Done::Checked)
}

/// A target that keeps no receipts must say so, in every answer.
fn no_receipts(ctx: &Ctx, table: &TableDef, mode: WriteMode) -> CheckResult {
    drive::load(ctx, "first", &[Put::new(table, mode, many(0..7, "first"))])?;
    let sink = Conn::sink(ctx)?;
    let status = drive::lock(&sink, &[&table.name], "reader")?;
    ensure!(status[0].at_most_once, "whether a target keeps receipts changed after a commit");
    // "Not found" would tell the runner that it is safe to commit again.
    let found = drive::lookup(&sink, "first", 0);
    ensure!(found.is_err(), "a commit that nobody can look up was looked up: {found:?}");
    Ok(Done::Checked)
}

fn receipts(ctx: &Ctx) -> CheckResult {
    let table = pairs("kept");
    let mode = base_mode(ctx)?;
    if drive::at_most_once(ctx, "kept")? {
        return no_receipts(ctx, &table, mode);
    }
    let state = json!({
        "cursor": i64::MAX,
        "text": "quote \" newline \n unicode 中 🎉",
        "nested": [null, true, {"long": "x".repeat(10_000)}],
    });
    let mut stored = vec![];
    for (run, n) in [("first", 7), ("se'cond \"run\"", 3)] {
        let sink = Conn::sink(ctx)?;
        let puts = [Put::new(&table, mode, many(0..n, run))];
        let status = drive::lock(&sink, &["kept"], run)?;
        ensure!(
            status[0].last_commit.as_ref() == stored.last(),
            "lock returned {:?}, the last commit was {:?}",
            status[0].last_commit,
            stored.last()
        );
        drive::prepare(&sink, &puts, &status)?;
        let staged = drive::write_all(&sink, &puts, 0)?;
        let spec = drive::commit_spec(0, true, &staged, &state);
        stored.extend(drive::commit(&sink, run, spec)?);
    }
    let sink = Conn::sink(ctx)?;
    let status = drive::lock(&sink, &["kept"], "reader")?;
    ensure!(
        status[0].last_commit.as_ref() == stored.last(),
        "lock returned {:?}, the last commit was {:?}",
        status[0].last_commit,
        stored.last()
    );
    for (i, receipt) in stored.iter().enumerate() {
        let mut found = drive::lookup(&sink, &receipt.run_id, 0)?;
        // Nobody continues from an old one, so it may have lost its state.
        if let (Some([old]), true) = (found.as_deref_mut(), i + 1 < stored.len()) {
            if old.state.is_null() {
                old.state.clone_from(&receipt.state);
            }
        }
        ensure!(
            found.as_deref() == Some(std::slice::from_ref(receipt)),
            "lookup of {:?} returned {found:?}, committed {receipt:?}",
            receipt.run_id
        );
    }
    ensure!(drive::lookup(&sink, "never", 0)?.is_none(), "found a commit that never happened");
    ensure!(drive::lookup(&sink, "first", 1)?.is_none(), "found a chunk that never happened");
    drop(sink);

    // Another pipeline may load the same target, and each goes on from its own last commit.
    let other = Conn::sink(ctx)?;
    let status = drive::lock_for("other", &other, &["kept"], "other")?;
    ensure!(
        status[0].last_commit.is_none(),
        "another pipeline was told of {:?}",
        status[0].last_commit
    );
    ensure!(drive::lookup(&other, "first", 0)?.is_none(), "found a commit of another pipeline");
    let puts = [Put::new(&table, mode, many(0..2, "other"))];
    drive::prepare(&other, &puts, &status)?;
    let staged = drive::write_all(&other, &puts, 0)?;
    let theirs = drive::commit(&other, "other", drive::commit_spec(0, true, &staged, &state))?;
    drop(other);
    for (pipeline, last) in [("conformance", stored.last()), ("other", theirs.last())] {
        let status = drive::lock_for(pipeline, &Conn::sink(ctx)?, &["kept"], "reader")?;
        ensure!(
            status[0].last_commit.as_ref() == last,
            "{pipeline:?} was told of {:?}, its last commit was {last:?}",
            status[0].last_commit
        );
    }
    Ok(Done::Checked)
}

fn locked(ctx: &Ctx) -> CheckResult {
    let (one, two) = (Conn::sink(ctx)?, Conn::sink(ctx)?);
    drive::lock(&one, &["mine"], "one")?;
    let streams = vec![drive::stream_id("mine")];
    let request = Request::LockTarget {
        pipeline: "other".into(),
        streams,
        run_id: "two".into(),
        at_most_once: true,
    };
    // Refusing and waiting are both exclusive; answering "locked" is not.
    let waiting = two.client.send(request)?;
    match waiting.wait_timeout(Duration::from_millis(500)) {
        Some(Ok(_)) => ensure!(false, "two runs locked the same target"),
        Some(Err(e)) => ensure!(
            e.class == ErrorClass::Transient,
            "a held lock is worth retrying, but the error is {:?}: {e}",
            e.class
        ),
        None => {}
    }
    drop(two);
    one.client.kill();
    drive::lock_after_crash(&Conn::sink(ctx)?, &["mine"], "three")?;
    Ok(Done::Checked)
}

fn concurrent(ctx: &Ctx) -> CheckResult {
    let table = pairs("busy");
    let rows = many(0..4000, "c");
    let lanes = ctx.caps().max_writers.map_or(8, |n| n.clamp(1, 8));
    let puts =
        [Put::new(&table, base_mode(ctx)?, rows.clone()).lanes(split(&rows, lanes as usize))];
    let sink = Conn::sink(ctx)?;
    let status = drive::lock(&sink, &["busy"], "busy")?;
    drive::prepare(&sink, &puts, &status)?;
    let schema = puts[0].lane_schema()?;
    let staged: Vec<Result<u64>> = std::thread::scope(|scope| {
        let running: Vec<_> = (0..)
            .zip(&puts[0].lanes)
            .map(|(partition, batches)| {
                let (sink, schema) = (&sink, &schema);
                let slot = Slot { stream: 0, partition, chunk: 0 };
                scope.spawn(move || drive::write_lane(sink, slot, schema, batches))
            })
            .collect();
        running.into_iter().map(|t| t.join().expect("writer thread")).collect()
    });
    let total = staged.into_iter().sum::<Result<u64>>()?;
    drive::commit(&sink, "busy", drive::commit_spec(0, true, &[total], &json!(null)))?;
    target_holds(ctx, &table, &rows, "after concurrent lanes")?;
    Ok(Done::Checked)
}

fn append(ctx: &Ctx) -> CheckResult {
    let table = TableDef::new("log", &[("id", T::Int64), ("v", T::Text)], &[]);
    let null = vec![Cell::Null, Cell::Null];
    let first = [many(0..50, "a"), vec![pair(1, "a-1"), null.clone(), null]].concat();
    let second = many(0..20, "a");
    for (run, rows) in [("a", &first), ("b", &second)] {
        let put = Put::new(&table, WriteMode::Append, rows.clone()).lanes(split(rows, 3));
        drive::load(ctx, run, &[put])?;
    }
    target_holds(ctx, &table, &[first, second].concat(), "after two appends")?;
    Ok(Done::Checked)
}

fn change(id: i64, v: Option<&str>, seq: i64) -> Row {
    let value = v.map_or(Cell::Null, Cell::text);
    vec![Cell::Int(id), value, Cell::Bool(v.is_none()), Cell::Int(seq)]
}

/// The table with the two columns a change lane adds, which appended history keeps.
fn with_change_columns(table: &TableDef) -> Result<TableDef> {
    let schema = lane_schema(&table.schema, &table.key, true)?;
    Ok(TableDef { schema, ..table.clone() })
}

fn history(ctx: &Ctx) -> CheckResult {
    let mut table = pairs("history");
    // The source allows no nulls here, yet a deleted row has nothing but its key.
    table.schema.fields[1].nullable = false;
    let first = vec![change(1, Some("a"), 1), change(1, Some("b"), 2), change(2, None, 3)];
    let second = vec![change(1, None, 4), change(2, Some("back"), 5)];
    for (run, rows) in [("a", &first), ("b", &second)] {
        let put = Put::new(&table, WriteMode::Append, rows.clone()).changes();
        drive::load(ctx, run, &[put.lanes(split(rows, 2))])?;
    }
    let expected = [first, second].concat();
    target_holds(ctx, &with_change_columns(&table)?, &expected, "as history")?;
    Ok(Done::Checked)
}

fn replace(ctx: &Ctx) -> CheckResult {
    let table = pairs("swap");
    for (run, rows) in [("a", many(0..100, "a")), ("b", many(50..60, "b")), ("c", vec![])] {
        let put = Put::new(&table, WriteMode::Replace, rows.clone()).lanes(split(&rows, 3));
        drive::load(ctx, run, &[put])?;
        target_holds(ctx, &table, &rows, "after a replace")?;
    }
    let rows = many(0..5, "d");
    drive::load(ctx, "d", &[Put::new(&table, WriteMode::Replace, rows.clone())])?;
    target_holds(ctx, &table, &rows, "after replacing an empty table")?;
    Ok(Done::Checked)
}

fn merge(ctx: &Ctx) -> CheckResult {
    // A composite key, so a sink keying on the first column only is found out.
    let columns = [("a", T::Int64), ("b", T::Text), ("v", T::Text)];
    let table = TableDef::new("merged", &columns, &["a", "b"]);
    let row = |a: i64, b: &str, v: &str| vec![Cell::Int(a), Cell::text(b), Cell::text(v)];
    let seed = vec![row(1, "x", "old"), row(1, "y", "old"), row(2, "", "old")];
    drive::load(ctx, "seed", &[Put::new(&table, WriteMode::Merge, seed)])?;
    // Duplicates within a batch and across batches of one lane: the last one wins. Keys in the
    // other lane are different ones.
    let lanes = vec![
        vec![
            vec![row(1, "x", "no"), row(1, "x", "no"), row(3, "z", "no")],
            vec![row(1, "x", "new"), row(3, "z", "new")],
        ],
        vec![vec![row(2, "", "no"), row(2, "", "new")], vec![row(3, "w", "new")]],
        vec![vec![row(3, "v", "new")]],
    ];
    drive::load(ctx, "merge", &[Put::new(&table, WriteMode::Merge, vec![]).lanes(lanes)])?;
    let expected = [
        row(1, "x", "new"),
        row(1, "y", "old"),
        row(2, "", "new"),
        row(3, "z", "new"),
        row(3, "w", "new"),
        row(3, "v", "new"),
    ];
    target_holds(ctx, &table, &expected, "after a merge")?;

    // The same key in two lanes has no order, but must still end up exactly once.
    let lanes = vec![vec![vec![row(9, "d", "p")]], vec![vec![row(9, "d", "q")]]];
    drive::load(ctx, "twice", &[Put::new(&table, WriteMode::Merge, vec![]).lanes(lanes)])?;
    let found = ctx.sandbox.read_target(&table)?.unwrap_or_default();
    let nines = found.iter().filter(|r| r[0] == Cell::Int(9)).count();
    ensure!(nines == 1, "a key sent in two lanes is in the target {nines} times");
    Ok(Done::Checked)
}

fn merge_cursor(ctx: &Ctx) -> CheckResult {
    let columns = [("id", T::Int64), ("at", T::Int64), ("v", T::Text)];
    let table = TableDef::new("ranked", &columns, &["id"]);
    let row = |id: i64, at: i64, v: &str| vec![Cell::Int(id), Cell::Int(at), Cell::text(v)];
    // The highest cursor wins wherever it is, then the latest position.
    let lanes = vec![
        vec![vec![row(1, 9, "win"), row(2, 1, "no"), row(3, 5, "first"), row(3, 5, "win")]],
        vec![vec![row(1, 2, "no")], vec![row(2, 10, "win")]],
    ];
    let mut put = Put::new(&table, WriteMode::Merge, vec![]).lanes(lanes);
    put.dedup = Some("at".into());
    drive::load(ctx, "ranked", &[put])?;
    let expected = [row(1, 9, "win"), row(2, 10, "win"), row(3, 5, "win")];
    target_holds(ctx, &table, &expected, "after ranking duplicates by cursor")?;
    Ok(Done::Checked)
}

fn null_keys(ctx: &Ctx) -> CheckResult {
    let mut table = pairs("keys");
    table.schema.fields[0].nullable = true;
    let rows = vec![pair(1, "fine"), vec![Cell::Null, Cell::text("no key")]];
    let loaded = drive::load(ctx, "null", &[Put::new(&table, WriteMode::Merge, rows)]);
    ensure!(loaded.is_err(), "merged a row whose key is null");
    target_empty(ctx, &table, "after refusing a null key")?;
    Ok(Done::Checked)
}

fn deletes(ctx: &Ctx) -> CheckResult {
    let mut table = pairs("changed");
    // Nor may the target get any, though a deleted row has nothing but its key.
    table.schema.fields[1].nullable = false;
    let put = |lanes| Put::new(&table, WriteMode::Merge, vec![]).changes().lanes(lanes);
    // The later changes arrive first, so only the sequence can give the right answer.
    let first = vec![
        vec![vec![change(1, Some("newest"), 10), change(2, None, 11), change(3, Some("kept"), 12)]],
        vec![vec![change(1, Some("older"), 2), change(2, Some("gone"), 3), change(3, None, 4)]],
        vec![vec![change(4, Some("four"), 5), change(9, None, 6)]],
    ];
    drive::load(ctx, "first", &[put(first)])?;
    let expected = [pair(1, "newest"), pair(3, "kept"), pair(4, "four")];
    target_holds(ctx, &table, &expected, "after changes arriving out of order")?;
    let second = vec![
        vec![vec![change(4, None, 20), change(2, Some("again"), 23)]],
        vec![vec![change(2, None, 21), change(3, None, 22)]],
    ];
    drive::load(ctx, "second", &[put(second)])?;
    let expected = [pair(1, "newest"), pair(2, "again")];
    target_holds(ctx, &table, &expected, "after deletes")?;
    Ok(Done::Checked)
}

/// Users add columns of their own to a target, and a merge must not erase them.
fn other_columns(ctx: &Ctx) -> CheckResult {
    let columns = [("id", T::Int64), ("v", T::Text), ("note", T::Text)];
    let table = TableDef::new("annotated", &columns, &["id"]);
    let row = |id, v: &str, note: Cell| vec![Cell::Int(id), Cell::text(v), note];
    let old = vec![row(1, "a", Cell::text("mine")), row(2, "b", Cell::text("kept"))];
    drive::load(ctx, "all", &[Put::new(&table, WriteMode::Merge, old)])?;
    let fewer = TableDef::new("annotated", &columns[..2], &["id"]);
    let new = vec![pair(1, "changed"), pair(3, "new")];
    drive::load(ctx, "fewer", &[Put::new(&fewer, WriteMode::Merge, new)])?;
    let expected = vec![
        row(1, "changed", Cell::text("mine")),
        row(2, "b", Cell::text("kept")),
        row(3, "new", Cell::Null),
    ];
    target_holds(ctx, &table, &expected, "after a merge without one of the columns")?;
    Ok(Done::Checked)
}

fn alter(ctx: &Ctx) -> CheckResult {
    let mode = base_mode(ctx)?;
    let dec = |precision, scale| T::Decimal { precision, scale };
    let mut before = TableDef::new(
        "evolving",
        &[
            ("id", T::Int32),
            ("n", T::Int16),
            ("d", dec(10, 2)),
            ("f", T::Float32),
            ("gone", T::Text),
        ],
        &["id"],
    );
    before.schema.fields[4].nullable = false;
    let old = vec![vec![
        Cell::Int(1),
        Cell::Int(-2),
        Cell::decimal(-12_345),
        Cell::float(1.5),
        Cell::text("g"),
    ]];
    drive::load(ctx, "before", &[Put::new(&before, mode, old)])?;

    // `id` and `n` widen, `d` gains places, `f` widens, `gone` leaves, `added` arrives, and `n`
    // starts allowing null in a new row.
    let mut after = TableDef::new(
        "evolving",
        &[
            ("id", T::Int64),
            ("n", T::Int64),
            ("d", dec(20, 4)),
            ("f", T::Float64),
            ("added", T::Text),
        ],
        &["id"],
    );
    let mut new = vec![vec![
        Cell::Int(i64::MAX),
        Cell::Null,
        Cell::decimal(1),
        Cell::float(0.1),
        Cell::text("new"),
    ]];
    let mut kept = -1_234_500;
    if !ctx.harness.widens() {
        for (new, old) in after.schema.fields.iter_mut().zip(&before.schema.fields).take(4) {
            new.ty = old.ty.clone();
        }
        (new[0][0], new[0][3], kept) = (Cell::Int(i32::MAX.into()), Cell::float(0.5), -12_345);
    }
    drive::load(ctx, "after", &[Put::new(&after, mode, new.clone())])?;

    let mut fields = after.schema.fields.clone();
    fields.push(Field::new("gone", T::Text, true));
    let target = TableDef { schema: Schema { fields }, ..after.clone() };
    let mut expected = vec![[new[0].clone(), vec![Cell::Null]].concat()];
    if mode == WriteMode::Append {
        expected.push(vec![
            Cell::Int(1),
            Cell::Int(-2),
            Cell::decimal(kept),
            Cell::float(1.5),
            Cell::Null,
            Cell::text("g"),
        ]);
    }
    target_holds(ctx, &target, &expected, "after changing the schema")?;
    Ok(Done::Checked)
}

fn chunks(ctx: &Ctx) -> CheckResult {
    for mode in [WriteMode::Append, WriteMode::Replace] {
        let feature = if mode == WriteMode::Append { Append } else { Replace };
        if !ctx.has(feature) {
            continue;
        }
        let name = if mode == WriteMode::Append { "chunk_a" } else { "chunk_r" };
        let table = pairs(name);
        let old = many(0..3, "old");
        drive::load(ctx, "seed", &[Put::new(&table, mode, old.clone())])?;

        let (one, two) = (many(10..20, "one"), many(20..25, "two"));
        let sink = Conn::sink(ctx)?;
        let status = drive::lock(&sink, &[name], "chunked")?;
        let puts = [Put::new(&table, mode, one.clone())];
        drive::prepare(&sink, &puts, &status)?;
        let staged = drive::write_all(&sink, &puts, 0)?;
        let spec = drive::commit_spec(0, false, &staged, &json!(0));
        let first = drive::commit(&sink, "chunked", spec)?;
        let midway = match mode {
            WriteMode::Append => [old.clone(), one.clone()].concat(),
            _ => old.clone(),
        };
        target_holds(ctx, &table, &midway, "after the first chunk")?;
        let found = drive::lookup(&sink, "chunked", 0)?;
        ensure!(found == Some(first), "the first chunk's receipt is {found:?}");

        let puts = [Put::new(&table, mode, two.clone())];
        let staged = drive::write_all(&sink, &puts, 1)?;
        let spec = drive::commit_spec(1, true, &staged, &json!(1));
        let second = drive::commit(&sink, "chunked", spec)?;
        let all = match mode {
            WriteMode::Append => [old, one, two].concat(),
            _ => [one, two].concat(),
        };
        target_holds(ctx, &table, &all, "after the last chunk")?;
        drop(sink);
        let sink = Conn::sink(ctx)?;
        let status = drive::lock(&sink, &[name], "reader")?;
        let last = status[0].last_commit.as_ref();
        ensure!(last == second.first(), "the lock returns {last:?} after the last chunk");
    }
    Ok(Done::Checked)
}

fn together(ctx: &Ctx) -> CheckResult {
    let mode = base_mode(ctx)?;
    let tables = [pairs("t1"), pairs("t2"), pairs("t3")];
    let puts = |tag: &str| -> Vec<Put> {
        tables.iter().zip(1..).map(|(t, n)| Put::new(t, mode, many(0..n * 3, tag))).collect()
    };
    let receipts = drive::load(ctx, "one", &puts("one"))?;
    ensure!(receipts.len() == 3, "{} receipts for 3 targets", receipts.len());
    for (table, n) in tables.iter().zip(1..) {
        target_holds(ctx, table, &many(0..n * 3, "one"), "after committing three targets")?;
    }
    // Every target has its receipt, or the runner cannot tell what happened after a crash.
    let reader = Conn::sink(ctx)?;
    let status = drive::lock(&reader, &["t1", "t2", "t3"], "reader")?;
    let found = drive::lookup(&reader, "one", 0)?;
    ensure!(found.as_ref() == Some(&receipts), "lookup of a group commit returns {found:?}");
    for (target, receipt) in status.iter().zip(&receipts) {
        let last = target.last_commit.as_ref();
        ensure!(last == Some(receipt), "the lock returns {last:?} for a group commit");
    }
    drop(reader);

    // One bad target must hold all of them back.
    let sink = Conn::sink(ctx)?;
    let status = drive::lock(&sink, &["t1", "t2", "t3"], "two")?;
    let next = puts("two");
    drive::prepare(&sink, &next, &status)?;
    let mut staged = drive::write_all(&sink, &next, 0)?;
    staged[2] += 1;
    let spec = drive::commit_spec(0, true, &staged, &json!(null));
    ensure!(sink.call(Request::Commit(spec)).is_err(), "committed with a wrong row count");
    for (table, n) in tables.iter().zip(1..) {
        target_holds(ctx, table, &many(0..n * 3, "one"), "after a refused group commit")?;
    }
    ensure!(drive::lookup(&sink, "two", 0)?.is_none(), "a receipt for a refused commit");
    Ok(Done::Checked)
}
