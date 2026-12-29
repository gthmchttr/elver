//! The connector as a source, read into the test sink.

use super::drive::{self, read_spec, Conn};
use super::values::{self, many, pair, pairs, same};
use super::{ensure, Case, Change, CheckResult, Ctx, Done, Staged};
use crate::data::{Cell, Row, TableDef};
use elver_protocol::{ColumnType as T, *};
use std::collections::BTreeMap;

use Feature::{Cursor, ReadTable, ReadTogether, Resume, Source};

pub(super) const CASES: &[Case] = &[
    Case { name: "discover lists tables, types and keys", needs: &[Source], run: discover },
    Case { name: "every type and value is read", needs: &[Source], run: types },
    Case { name: "an empty table is read", needs: &[Source], run: zero_rows },
    Case { name: "very wide rows are read", needs: &[Source], run: wide },
    Case { name: "values of several MB are read", needs: &[Source], run: large },
    Case { name: "partitions are disjoint and complete", needs: &[Source], run: partitions },
    Case { name: "only the selected columns are read", needs: &[Source], run: columns },
    Case {
        name: "one view from open to last read",
        needs: &[Source],
        run: |ctx| one_view(ctx, consistent),
    },
    Case {
        name: "one view across streams",
        needs: &[ReadTogether, Source],
        run: |ctx| one_view(ctx, together),
    },
    Case { name: "bad rows fail or are counted", needs: &[Source], run: bad_rows },
    Case {
        name: "a table read shows the current rows",
        needs: &[ReadTable, Source],
        run: current_rows,
    },
    Case { name: "cursor bounds", needs: &[Cursor, ReadTable, Source], run: cursor_bounds },
    Case {
        name: "cursor window edges and nulls",
        needs: &[Cursor, ReadTable, Source],
        run: windows,
    },
    Case {
        name: "only the rows that a filter leaves are read",
        needs: &[ReadTable, Cursor, Source],
        run: filters,
    },
    Case { name: "resume delivers every later change", needs: &[Resume, Source], run: resume },
    Case { name: "resume in bounded steps", needs: &[Resume, Source], run: bounded },
    Case { name: "no change falls between two reads", needs: &[Resume, Source], run: between },
    Case {
        name: "acknowledge repeated and out of date",
        needs: &[Resume, Source],
        run: acknowledge,
    },
    Case {
        name: "a feed is of one kind from its first read on",
        needs: &[Resume, Source],
        run: kind,
    },
    Case { name: "a lost position is reported", needs: &[Resume, Source], run: position_lost },
];

/// How the source is expected to present a seeded table.
pub(super) fn as_read(ctx: &Ctx, table: &TableDef, rows: &[Row]) -> (TableDef, Vec<Row>) {
    let mut read = table.clone();
    for field in &mut read.schema.fields {
        let ty = ctx.harness.reads_as(&field.ty, &Cell::Null).0;
        if ty != field.ty {
            ctx.note(format!("the source reads {:?} as {ty:?}", field.ty));
            field.ty = ty;
        }
    }
    let row = |row: &Row| {
        let cells = row.iter().zip(&table.schema.fields);
        cells.map(|(c, f)| ctx.harness.reads_as(&f.ty, c).1).collect()
    };
    (read, rows.iter().map(row).collect())
}

/// Seeds the source and returns the table as it should be read.
fn seed(ctx: &Ctx, table: &TableDef, rows: &[Row]) -> Result<(TableDef, Vec<Row>)> {
    ctx.sandbox.seed(table, rows)?;
    Ok(as_read(ctx, table, rows))
}

/// A table read where the source can, otherwise everything from the start of its change feed.
pub(super) fn full_read(ctx: &Ctx) -> ReadMode {
    if ctx.has(ReadTable) {
        ReadMode::Table
    } else {
        ReadMode::Resume { position: None, max_rows: None }
    }
}

/// What a planned stream delivered, with columns in the order of `table`.
pub(super) struct Delivered {
    changes: bool,
    /// Change rows end with the deleted flag and the sequence.
    rows: Vec<Row>,
}

/// Reorders by name and checks the plan announces the expected columns and types.
fn arrange(table: &TableDef, plan: &StreamPlan, parts: Vec<Vec<Row>>) -> Result<Delivered> {
    let planned = &plan.schema.fields;
    ensure!(
        planned.len() == table.schema.fields.len(),
        "the plan has {} columns, expected {}",
        planned.len(),
        table.schema.fields.len()
    );
    let mut order = vec![];
    for field in &table.schema.fields {
        let at = planned.iter().position(|f| f.name == field.name);
        ensure!(at.is_some(), "the plan lacks column {:?}", field.name);
        let at = at.unwrap_or_default();
        let (ty, got) = (&field.ty, &planned[at].ty);
        ensure!(ty == got, "column {:?} is read as {got:?}, expected {ty:?}", field.name);
        order.push(at);
    }
    if plan.changes {
        let (mut key, mut expected) = (plan.key.clone(), table.key.clone());
        key.sort();
        expected.sort();
        ensure!(key == expected, "changes are keyed by {key:?}, expected {expected:?}");
        order.extend([planned.len(), planned.len() + 1]);
    }
    let row = |row: Row| order.iter().map(|&i| row[i].clone()).collect();
    Ok(Delivered { changes: plan.changes, rows: parts.into_iter().flatten().map(row).collect() })
}

impl Delivered {
    /// The numbers of the changes.
    fn sequences(&self) -> impl Iterator<Item = i64> + '_ {
        let last = |row: &Row| if let Some(Cell::Int(n)) = row.last() { Some(*n) } else { None };
        self.rows.iter().filter(|_| self.changes).filter_map(last)
    }
}

/// Applies what was delivered on top of `state`, the way a correct destination would.
pub(super) fn fold(table: &TableDef, state: &[Row], got: Delivered) -> Result<Vec<Row>> {
    if !got.changes {
        return Ok([state, &got.rows].concat());
    }
    let mut rows: BTreeMap<Row, Row> = state.iter().map(|r| (table.key_of(r), r.clone())).collect();
    let width = table.schema.fields.len();
    let mut changes = BTreeMap::new();
    for mut change in got.rows {
        let extra = change.split_off(width);
        let Cell::Int(sequence) = extra[1] else {
            return Err(Error::fatal("a change has no sequence"));
        };
        let key = table.key_of(&change);
        let deleted = extra[0] == Cell::Bool(true);
        let twice = changes.insert((sequence, key.clone()), (deleted, change)).is_some();
        ensure!(!twice, "the change to {key:?} with sequence {sequence} arrived twice");
    }
    for ((_, key), (deleted, row)) in changes {
        if deleted {
            rows.remove(&key);
        } else {
            rows.insert(key, row);
        }
    }
    Ok(rows.into_values().collect())
}

/// Plans, reads and arranges one stream of an open read.
fn stream(source: &Conn, index: u32, table: &TableDef, partitions: u32) -> Result<Delivered> {
    let plan = drive::plan(source, index, read_spec(partitions))?;
    let (parts, _) = drive::read_partitions(source, index, &plan)?;
    arrange(table, &plan, parts)
}

/// One complete read of one table: its rows, and the position if it was resumed.
pub(super) fn read(
    source: &Conn,
    table: &TableDef,
    state: &[Row],
    mode: ReadMode,
    partitions: u32,
) -> Result<(Vec<Row>, ReadEnd)> {
    drive::open(source, &[table], None, mode)?;
    let got = stream(source, 0, table, partitions)?;
    let end = drive::finish(source)?;
    Ok((fold(table, state, got)?, end))
}

fn expect_read(ctx: &Ctx, table: &TableDef, expected: &[Row], partitions: u32) -> Result<()> {
    let source = Conn::source(ctx)?;
    let (rows, _) = read(&source, table, &[], full_read(ctx), partitions)?;
    same(expected, &rows, &table.schema, &format!("read with {partitions} partitions"))
}

fn discover(ctx: &Ctx) -> CheckResult {
    let (table, rows, _) = values::every_type(ctx, Role::Source, "listed");
    let (table, _) = seed(ctx, &table, &rows)?;
    let found = drive::discover(&Conn::source(ctx)?)?;
    let info = found.into_iter().find(|s| s.id.name == "listed");
    ensure!(info.is_some(), "discover does not list the table");
    if let Some(info) = info {
        let columns = |s: &Schema| -> BTreeMap<String, ColumnType> {
            s.fields.iter().map(|f| (f.name.clone(), f.ty.clone())).collect()
        };
        let (got, expected) = (columns(&info.schema), columns(&table.schema));
        ensure!(got == expected, "discovered columns {got:?}, expected {expected:?}");
        let key = &info.primary_key;
        ensure!(*key == table.key, "discovered key {key:?}, expected {:?}", table.key);
    }
    Ok(Done::Checked)
}

fn types(ctx: &Ctx) -> CheckResult {
    let (table, rows, _) = values::every_type(ctx, Role::Source, "all_types");
    let (table, rows) = seed(ctx, &table, &rows)?;
    expect_read(ctx, &table, &rows, 2)?;
    Ok(Done::Checked)
}

fn zero_rows(ctx: &Ctx) -> CheckResult {
    let (table, rows) = seed(ctx, &pairs("empty"), &[])?;
    expect_read(ctx, &table, &rows, 4)?;
    Ok(Done::Checked)
}

fn wide(ctx: &Ctx) -> CheckResult {
    let (table, rows) = super::sink::wide_table("wide");
    let (table, rows) = seed(ctx, &table, &rows)?;
    expect_read(ctx, &table, &rows, 2)?;
    Ok(Done::Checked)
}

fn large(ctx: &Ctx) -> CheckResult {
    let (table, rows) = super::sink::large_table("large");
    if let Some(why) = values::unholdable(ctx, Role::Source, &table, &rows) {
        return Ok(Done::NotTested(why));
    }
    let (table, rows) = seed(ctx, &table, &rows)?;
    expect_read(ctx, &table, &rows, 1)?;
    Ok(Done::Checked)
}

fn partitions(ctx: &Ctx) -> CheckResult {
    let (table, rows) = seed(ctx, &pairs("parts"), &many(0..1001, "p"))?;
    for n in [1, 2, 8] {
        expect_read(ctx, &table, &rows, n)?;
    }
    Ok(Done::Checked)
}

fn columns(ctx: &Ctx) -> CheckResult {
    let (table, rows, _) = values::every_type(ctx, Role::Source, "chosen");
    let (table, rows) = seed(ctx, &table, &rows)?;
    let names = ["order", "id", "f64"];
    let at: Vec<_> = names.iter().filter_map(|n| table.column(n)).collect();
    let chosen = TableDef {
        schema: Schema { fields: at.iter().map(|&i| table.schema.fields[i].clone()).collect() },
        ..table.clone()
    };
    let rows: Vec<Row> = rows.iter().map(|r| at.iter().map(|&i| r[i].clone()).collect()).collect();
    let source = Conn::source(ctx)?;
    drive::open(&source, &[&table], None, full_read(ctx))?;
    let columns = Some(names.map(String::from).to_vec());
    let plan = drive::plan(&source, 0, ReadSpec { columns, ..read_spec(2) })?;
    let (parts, _) = drive::read_partitions(&source, 0, &plan)?;
    let got = fold(&chosen, &[], arrange(&chosen, &plan, parts)?)?;
    drive::finish(&source)?;
    same(&rows, &got, &chosen.schema, "three selected columns")?;
    if ctx.has(ReadTable) {
        // Without the key, which then says nothing about the rows.
        let (table, rows) = seed(ctx, &pairs("keyless"), &many(0..20, "k"))?;
        let source = Conn::source(ctx)?;
        drive::open(&source, &[&table], None, ReadMode::Table)?;
        let columns = Some(vec!["v".into()]);
        let plan = drive::plan(&source, 0, ReadSpec { columns, ..read_spec(1) })?;
        ensure!(plan.key.is_empty(), "a key of columns that were not selected: {:?}", plan.key);
        let (parts, _) = drive::read_partitions(&source, 0, &plan)?;
        let mut got = parts.concat();
        got.sort();
        let mut expected: Vec<Row> = rows.into_iter().map(|r| vec![r[1].clone()]).collect();
        expected.sort();
        ensure!(got == expected, "reading only a column that is not the key gave other rows");
    }
    Ok(Done::Checked)
}

/// Inserts, and where the feed can express them, updates and deletes.
fn edits(everything: bool, tag: i64) -> Vec<Change> {
    let base = 1000 * tag;
    let mut changes = vec![Change::Insert(pair(base, "inserted"))];
    if everything {
        changes.extend([
            Change::Update(pair(tag, &format!("updated-{tag}"))),
            Change::Delete(pair(tag + 10, "")),
            Change::Rekey { from: pair(tag + 20, ""), to: pair(base + 1, "moved") },
            Change::Insert(pair(base + 2, "brief")),
            Change::Delete(pair(base + 2, "")),
        ]);
    }
    changes
}

/// The rows a table holds after these changes.
fn after(table: &TableDef, rows: &[Row], changes: &[Change]) -> Vec<Row> {
    let mut rows = rows.to_vec();
    for change in changes {
        let (gone, new) = change.parts();
        if let Some(gone) = gone {
            rows.retain(|r| table.key_of(r) != table.key_of(gone));
        }
        rows.extend(new.cloned());
    }
    rows
}

/// Changes the source and returns what it should now hold.
fn change(
    ctx: &Ctx,
    table: &TableDef,
    rows: &[Row],
    everything: bool,
    tag: i64,
) -> Result<Vec<Row>> {
    let changes = edits(everything, tag);
    ctx.sandbox.apply(table, &changes)?;
    Ok(after(table, rows, &changes))
}

/// Where the old content is gone, the check must fail, and in no other way than this.
fn one_view(ctx: &Ctx, check: fn(&Ctx) -> CheckResult) -> CheckResult {
    match check(ctx) {
        Err(e) if e.class == ErrorClass::Transient && !ctx.sandbox.keeps_old_content() => {
            Ok(Done::NotTested("the old content is gone, so reading it fails, as it must".into()))
        }
        done => done,
    }
}

fn consistent(ctx: &Ctx) -> CheckResult {
    let (table, rows) = seed(ctx, &pairs("steady"), &many(0..500, "s"))?;
    let source = Conn::source(ctx)?;
    drive::open(&source, &[&table], None, full_read(ctx))?;
    let now = change(ctx, &table, &rows, false, 1)?;
    let plan = drive::plan(&source, 0, read_spec(4))?;
    change(ctx, &table, &now, plan.changes || ctx.has(ReadTable), 2)?;
    let (parts, _) = drive::read_partitions(&source, 0, &plan)?;
    let got = fold(&table, &[], arrange(&table, &plan, parts)?)?;
    drive::finish(&source)?;
    same(&rows, &got, &table.schema, "a view opened before the changes")?;
    Ok(Done::Checked)
}

fn together(ctx: &Ctx) -> CheckResult {
    let (one, one_rows) = seed(ctx, &pairs("one"), &many(0..300, "one"))?;
    let (two, two_rows) = seed(ctx, &pairs("two"), &many(0..200, "two"))?;
    let source = Conn::source(ctx)?;
    drive::open(&source, &[&one, &two], None, full_read(ctx))?;
    let first = drive::plan(&source, 0, read_spec(3))?;
    let everything = first.changes || ctx.has(ReadTable);
    change(ctx, &one, &one_rows, everything, 1)?;
    change(ctx, &two, &two_rows, everything, 2)?;
    let second = drive::plan(&source, 1, read_spec(3))?;
    change(ctx, &two, &two_rows, false, 3)?;
    for (index, (table, plan, rows)) in
        [(&one, first, &one_rows), (&two, second, &two_rows)].into_iter().enumerate()
    {
        let (parts, _) = drive::read_partitions(&source, index as u32, &plan)?;
        let got = fold(table, &[], arrange(table, &plan, parts)?)?;
        same(rows, &got, &table.schema, &format!("stream {:?} of one view", table.name))?;
    }
    drive::finish(&source)?;
    Ok(Done::Checked)
}

fn bad_rows(ctx: &Ctx) -> CheckResult {
    let (table, rows) = seed(ctx, &pairs("spoiled"), &many(0..50, "good"))?;
    if let Staged::Impossible(why) = ctx.sandbox.corrupt(&table)? {
        return Ok(Done::NotTested(why));
    }
    let attempt = |max_rejected| -> Result<(Vec<Row>, Rejected)> {
        let source = Conn::source(ctx)?;
        drive::open(&source, &[&table], None, full_read(ctx))?;
        let spec = ReadSpec { max_rejected, keep_rejected: true, ..read_spec(1) };
        let plan = drive::plan(&source, 0, spec)?;
        let (parts, rejected) = drive::read_partitions(&source, 0, &plan)?;
        // They are handed over once.
        for expected in [1, 0] {
            let kept = drive::read_rejected(&source, 0)?;
            ensure!(kept.len() == expected, "{} rejected rows kept, not {expected}", kept.len());
            for row in kept {
                // The reason, the content and what it is written in.
                let missing = [6, 7, 8].iter().any(|c| row[*c] == Cell::Null);
                ensure!(!missing, "a rejected row was kept without its content: {row:?}");
            }
        }
        let got = fold(&table, &[], arrange(&table, &plan, parts)?)?;
        drive::finish(&source)?;
        Ok((got, rejected))
    };
    match attempt(0) {
        Ok((got, _)) => ensure!(false, "a bad row did not fail the read, {} rows came", got.len()),
        Err(e) => ensure!(
            e.class == ErrorClass::BadRows,
            "a bad row must fail as bad_rows, not {:?}: {e}",
            e.class
        ),
    }
    let (got, rejected) = attempt(5)?;
    let count = rejected.count;
    ensure!(count == 1, "one bad row, but {count} reported as rejected");
    ensure!(!rejected.samples.is_empty(), "the rejected row has no reason");
    same(&rows, &got, &table.schema, "the good rows")?;
    Ok(Done::Checked)
}

fn current_rows(ctx: &Ctx) -> CheckResult {
    let (table, rows) = seed(ctx, &pairs("live"), &many(0..100, "l"))?;
    let rows = change(ctx, &table, &rows, true, 1)?;
    expect_read(ctx, &table, &rows, 3)?;
    Ok(Done::Checked)
}

/// Types that can order rows, with rising values.
fn cursor_columns() -> [(T, [Cell; 5]); 5] {
    let ints = |v: [i64; 5]| v.map(Cell::Int);
    [
        (T::Int64, ints([i64::MIN, -1, 0, 7, i64::MAX])),
        (
            T::Timestamp { utc: false },
            ints([-2_208_988_800_000_000, -1, 0, 1, 253_402_300_799_999_999]),
        ),
        (T::Date, ints([-25_567, -1, 0, 1, 2_932_896])),
        (
            T::Decimal { precision: 38, scale: 4 },
            [-(10i128.pow(30)), -1, 0, 1, 10i128.pow(30)].map(Cell::decimal),
        ),
        (T::Text, ["a1", "a2", "b1", "b2", "c1"].map(Cell::text)),
    ]
}

fn cursor_value(ty: &T, cell: &Cell) -> Option<CursorValue> {
    Some(match (ty, cell) {
        (T::Int16 | T::Int32 | T::Int64, Cell::Int(v)) => CursorValue::Int(*v),
        (T::Date, Cell::Int(v)) => CursorValue::Date(*v as i32),
        (T::Timestamp { utc }, Cell::Int(v)) => {
            CursorValue::TimestampMicros { micros: *v, utc: *utc }
        }
        (T::Decimal { scale, .. }, Cell::Decimal(v)) => {
            CursorValue::Decimal(crate::text::decimal(v, *scale))
        }
        (T::NumericText, Cell::Text(v)) => CursorValue::Decimal(v.clone()),
        (T::Text, Cell::Text(v)) => CursorValue::Text(v.clone()),
        _ => return None,
    })
}

/// `"1.50"` and `"1.5"` are the same bound.
fn same_value(a: &CursorValue, b: &CursorValue) -> bool {
    let plain = |s: &str| {
        let s = if s.contains('.') { s.trim_end_matches('0').trim_end_matches('.') } else { s };
        s.to_string()
    };
    match (a, b) {
        (CursorValue::Decimal(a), CursorValue::Decimal(b)) => plain(a) == plain(b),
        _ => a == b,
    }
}

/// Ten rows: every value twice, then two nulls in place of one pair.
fn cursor_table(ty: &T, values: &[Cell; 5]) -> (TableDef, Vec<Row>) {
    let table = TableDef::new("by_cursor", &[("id", T::Int64), ("c", ty.clone())], &["id"]);
    let row = |i: usize| {
        let value = values.get(i / 2).cloned().unwrap_or(Cell::Null);
        vec![Cell::Int(i as i64), value]
    };
    (table, (0..12).map(row).collect())
}

fn cursor_bounds(ctx: &Ctx) -> CheckResult {
    for (ty, values) in cursor_columns() {
        let (table, rows) = cursor_table(&ty, &values);
        let table = TableDef { name: format!("bounds_{}", table_suffix(&ty)), ..table };
        let (table, rows) = seed(ctx, &table, &rows)?;
        let ty = &table.schema.fields[1].ty;
        let Some(max) = cursor_value(ty, &rows[9][1]) else {
            ctx.note(format!("{ty:?} cannot be a cursor; cursor checks skip it"));
            continue;
        };
        let source = Conn::source(ctx)?;
        let bounds = drive::open(&source, &[&table], Some("c"), ReadMode::Table)?.remove(0);
        ensure!(bounds.is_some(), "no bounds for a {ty:?} cursor");
        if let Some(b) = bounds {
            let right = b.max.as_ref().is_some_and(|m| same_value(m, &max));
            ensure!(right, "the {ty:?} cursor's maximum is {:?}, expected {max:?}", b.max);
            ensure!(b.has_nulls, "the {ty:?} cursor has nulls but says it has none");
            ensure!(!b.unique, "a {ty:?} cursor with repeated values is called unique");
        }
    }
    let (table, rows) = seed(ctx, &pairs("plain"), &many(0..4, "p"))?;
    let source = Conn::source(ctx)?;
    let bounds = drive::open(&source, &[&table], Some("id"), ReadMode::Table)?.remove(0);
    let max = bounds.and_then(|b| (!b.has_nulls).then_some(b.max).flatten());
    ensure!(max == cursor_value(&table.schema.fields[0].ty, &rows[3][0]), "bounds of id: {max:?}");
    Ok(Done::Checked)
}

fn table_suffix(ty: &T) -> &'static str {
    match ty {
        T::Int64 => "int",
        T::Date => "date",
        T::Timestamp { .. } => "ts",
        T::Decimal { .. } => "dec",
        _ => "text",
    }
}

/// A value and whether it is inside the window.
type Edge<'a> = Option<(&'a Cell, bool)>;

fn windows(ctx: &Ctx) -> CheckResult {
    for (ty, values) in cursor_columns() {
        let (table, rows) = cursor_table(&ty, &values);
        let table = TableDef { name: format!("window_{}", table_suffix(&ty)), ..table };
        let (table, rows) = seed(ctx, &table, &rows)?;
        let ty = table.schema.fields[1].ty.clone();
        // The second and fourth values, and the last one.
        let [low, high, top] = [2, 6, 8].map(|i| rows[i].get(1).cloned().unwrap_or(Cell::Null));
        if cursor_value(&ty, &low).is_none() {
            continue;
        }
        let source = Conn::source(ctx)?;
        let edges: [(Edge, Edge, bool); 9] = [
            (Some((&low, true)), None, false),
            (Some((&low, false)), None, false),
            (None, Some((&high, true)), false),
            (None, Some((&high, false)), false),
            (Some((&low, false)), Some((&high, true)), true),
            (Some((&low, true)), Some((&high, false)), false),
            (Some((&top, false)), None, false),
            (None, None, true),
            (None, None, false),
        ];
        for (lower, upper, include_nulls) in edges {
            let bound = |edge: Edge| {
                edge.and_then(|(cell, inclusive)| {
                    cursor_value(&ty, cell).map(|value| Bound { value, inclusive })
                })
            };
            let window = Window {
                cursor: "c".into(),
                lower: bound(lower),
                upper: bound(upper),
                include_nulls,
            };
            let inside = |row: &&Row| {
                let c = &row[1];
                if *c == Cell::Null {
                    return include_nulls;
                }
                let above =
                    lower.is_none_or(|(v, inclusive)| c.order(v).is_gt() || (inclusive && c == v));
                let below =
                    upper.is_none_or(|(v, inclusive)| c.order(v).is_lt() || (inclusive && c == v));
                above && below
            };
            let expected: Vec<Row> = rows.iter().filter(inside).cloned().collect();
            drive::open(&source, &[&table], Some("c"), ReadMode::Table)?;
            let spec = ReadSpec { window: Some(window.clone()), ..read_spec(3) };
            let plan = drive::plan(&source, 0, spec)?;
            let (parts, _) = drive::read_partitions(&source, 0, &plan)?;
            let got = arrange(&table, &plan, parts)?;
            drive::finish(&source)?;
            same(&expected, &got.rows, &table.schema, &format!("{ty:?} {window:?}"))?;
        }
    }
    Ok(Done::Checked)
}

/// Conditions that mean the same in every SQL, and the rows for which they are true.
type Condition = (&'static str, fn(Option<i64>, &str) -> bool);

const CONDITIONS: [Condition; 6] = [
    ("n = 3 OR v = 'it''s (-- not'", |n, v| n == Some(3) || v == "it's (-- not"),
    ("n > 10 -- AND n < 20", |n, _| n.is_some_and(|n| n > 10)),
    ("NOT (n > 10)", |n, _| n.is_some_and(|n| n <= 10)),
    ("n IS NULL OR n < 2 /* (few */", |n, _| n.is_none_or(|n| n < 2)),
    ("NULL IS NOT NULL", |_, _| false),
    ("n IN (SELECT 2 UNION SELECT 5)", |n, _| matches!(n, Some(2 | 5))),
];

/// What no database takes, or would change the statement around it.
const NO_CONDITIONS: [&str; 10] = [
    "no_such_column = 1",
    "id =",
    "id > 1) OR (id < 5",
    "id > 1; SELECT 1",
    "id > 1 /*",
    "id > 1) /*",
    "id > 1) --",
    "id > 1 ORDER BY id",
    "v = 'open",
    "count(*) > 1",
];

fn filters(ctx: &Ctx) -> CheckResult {
    if !ctx.caps().source_settings.iter().any(|s| s.name == "where") {
        return Ok(Done::NotTested("the source has no setting `where`".into()));
    }
    let columns = [("id", T::Int64), ("n", T::Int64), ("v", T::Text)];
    let table = TableDef::new("filtered", &columns, &["id"]);
    let row = |id: i64| {
        let n = if id % 7 == 0 { Cell::Null } else { Cell::Int(id % 40) };
        vec![Cell::Int(id), n, Cell::text(if id % 9 == 0 { "it's (-- not" } else { "v" })]
    };
    let (table, rows) = seed(ctx, &table, &(0..2000).map(row).collect::<Vec<_>>())?;
    let own = |stream: &str, filter: Option<&str>| StreamSettings {
        stream: drive::stream_id(stream),
        settings: serde_json::json!({ "where": filter }),
    };
    let number = |cell: &Cell| if let Cell::Int(v) = cell { Some(*v) } else { None };
    for (condition, holds) in CONDITIONS {
        let source = Conn::source_with(ctx, vec![own("filtered", Some(condition))])?;
        let found = drive::discover(&source)?.into_iter().find(|s| s.id.name == "filtered");
        let filter = found.and_then(|s| s.filter);
        let right = filter.as_ref().is_some_and(|f| f.condition == condition);
        ensure!(right, "discover says {filter:?} about the filter {condition:?}");
        let refused = filter.and_then(|f| f.refused);
        ensure!(refused.is_none(), "{condition:?} is refused: {refused:?}");
        let kept = |r: &&Row| holds(number(&r[1]), if let Cell::Text(v) = &r[2] { v } else { "" });
        let kept: Vec<Row> = rows.iter().filter(kept).cloned().collect();
        for (cursor, column) in [("id", 0), ("n", 1)] {
            let bound = |v| Some(Bound { value: CursorValue::Int(v), inclusive: false });
            let part = |include_nulls| Window {
                cursor: cursor.into(),
                lower: bound(1),
                upper: bound(30),
                include_nulls,
            };
            for window in [None, Some(part(false)), Some(part(true))] {
                let inside = |r: &&Row| match (&window, number(&r[column])) {
                    (None, _) => true,
                    (Some(w), None) => w.include_nulls,
                    (Some(_), Some(v)) => 1 < v && v < 30,
                };
                let expected: Vec<Row> = kept.iter().filter(inside).cloned().collect();
                for partitions in [1, 4] {
                    let bounds =
                        drive::open(&source, &[&table], Some(cursor), ReadMode::Table)?.remove(0);
                    let values = || kept.iter().map(|r| number(&r[column]));
                    let max = bounds.as_ref().and_then(|b| b.max.clone());
                    let highest = values().flatten().max().map(CursorValue::Int);
                    ensure!(max == highest, "{condition:?}: the highest {cursor} is {max:?}");
                    let nulls = values().any(|v| v.is_none());
                    let same_nulls = bounds.is_some_and(|b| b.has_nulls == nulls);
                    ensure!(same_nulls, "{condition:?}: wrong about nulls in {cursor}");
                    let spec = ReadSpec { window: window.clone(), ..read_spec(partitions) };
                    let plan = drive::plan(&source, 0, spec)?;
                    let (parts, _) = drive::read_partitions(&source, 0, &plan)?;
                    let got = arrange(&table, &plan, parts)?;
                    drive::finish(&source)?;
                    let what = format!("{condition:?}, {partitions} partitions, {window:?}");
                    same(&expected, &got.rows, &table.schema, &what)?;
                }
            }
        }
    }

    for condition in NO_CONDITIONS {
        let source = Conn::source_with(ctx, vec![own("filtered", Some(condition))])?;
        let found = drive::discover(&source)?.into_iter().find(|s| s.id.name == "filtered");
        let refused = found.and_then(|s| s.filter).and_then(|f| f.refused);
        let named = refused.is_some_and(|why| why.contains("filtered"));
        ensure!(named, "discover does not say that {condition:?} is wrong for the table");
        match drive::open(&source, &[&table], None, ReadMode::Table) {
            Ok(_) => ensure!(false, "a read with the filter {condition:?} was opened"),
            Err(e) => ensure!(e.class == ErrorClass::Config, "not a config error: {e:?}"),
        }
    }

    // One for all, except where a stream says otherwise.
    let (other, others) = seed(ctx, &pairs("unfiltered"), &many(0..9, "u"))?;
    let all = vec![own("*", Some("n = 3")), own("unfiltered", None)];
    let source = Conn::source_with(ctx, all)?;
    let found = drive::discover(&source)?;
    let filter = |name: &str| found.iter().find(|s| s.id.name == name).map(|s| s.filter.clone());
    ensure!(filter("unfiltered") == Some(None), "null does not take the filter away");
    let (got, _) = read(&source, &other, &[], ReadMode::Table, 2)?;
    same(&others, &got, &other.schema, "a stream without the filter of the others")?;
    let kept: Vec<Row> = rows.iter().filter(|r| r[1] == Cell::Int(3)).cloned().collect();
    let (got, _) = read(&source, &table, &[], ReadMode::Table, 2)?;
    same(&kept, &got, &table.schema, "a filter for all streams")?;

    if filter("filtered").flatten().is_some_and(|f| f.no_resume.is_some()) {
        let mode = ReadMode::Resume { position: None, max_rows: None };
        let resumed = drive::open(&source, &[&table], None, mode);
        let refused = resumed.is_err_and(|e| e.class == ErrorClass::Config);
        ensure!(refused, "a filter must not be ignored when reading changes");
    }
    Ok(Done::Checked)
}

/// The first read of a change feed, checked against the seeded rows.
struct Feed {
    table: TableDef,
    source: Conn,
    /// What the source holds.
    rows: Vec<Row>,
    /// What the destination has after the reads so far.
    state: Vec<Row>,
    position: Option<serde_json::Value>,
    changes: bool,
    /// The highest number of a change in the first read, and in all.
    copied: i64,
    highest: i64,
}

impl Feed {
    fn start(ctx: &Ctx, name: &str) -> Result<Self> {
        let (table, rows) = seed(ctx, &pairs(name), &many(0..40, "f"))?;
        let source = Conn::source(ctx)?;
        let mode = ReadMode::Resume { position: None, max_rows: None };
        drive::open(&source, &[&table], None, mode)?;
        let got = stream(&source, 0, &table, 3)?;
        let changes = got.changes;
        let copied = got.sequences().max().unwrap_or(i64::MIN);
        let end = drive::finish(&source)?;
        let state = fold(&table, &[], got)?;
        same(&rows, &state, &table.schema, "the first read of the feed")?;
        ensure!(end.position.is_some(), "no position after a resumed read");
        ensure!(!end.more, "more rows announced after an unbounded read");
        let position = end.position;
        Ok(Self { table, source, rows, state, position, changes, copied, highest: copied })
    }

    fn change(&mut self, ctx: &Ctx, tag: i64) -> Result<()> {
        self.rows = change(ctx, &self.table, &self.rows, self.changes, tag)?;
        Ok(())
    }

    fn mode(&self, max_rows: Option<u64>) -> ReadMode {
        ReadMode::Resume { position: self.position.clone(), max_rows }
    }

    /// Reads on from the saved position and moves it.
    fn read(&mut self, max_rows: Option<u64>) -> Result<bool> {
        drive::open(&self.source, &[&self.table], None, self.mode(max_rows))?;
        let got = stream(&self.source, 0, &self.table, 3)?;
        let end = drive::finish(&self.source)?;
        ensure!(end.position.is_some(), "no position after a resumed read");
        // The destination makes its table for the first read, and a history keeps every number.
        let (first, later) = (self.changes, got.changes);
        ensure!(first == later, "the first read has `changes: {first}`, a later one {later}");
        let lowest = got.sequences().min().unwrap_or(i64::MAX);
        let copied = self.copied;
        ensure!(!later || lowest > copied, "change {lowest} is not above the first read, {copied}");
        self.highest = self.highest.max(got.sequences().max().unwrap_or(i64::MIN));
        (self.state, self.position) = (fold(&self.table, &self.state, got)?, end.position);
        Ok(end.more)
    }

    fn caught_up(&self, what: &str) -> Result<()> {
        same(&self.rows, &self.state, &self.table.schema, what)
    }

    fn acknowledge(&self, position: &Option<serde_json::Value>) -> Result<()> {
        let position = position.clone().unwrap_or_default();
        self.source.call(Request::Acknowledge { position }).map(drop)
    }
}

fn resume(ctx: &Ctx) -> CheckResult {
    let mut feed = Feed::start(ctx, "resumed")?;
    feed.change(ctx, 1)?;
    feed.change(ctx, 2)?;
    // Reading consumes nothing: a run that fails to commit reads the same again.
    let (position, state) = (feed.position.clone(), feed.state.clone());
    feed.read(None)?;
    feed.caught_up("changes after the first read")?;
    (feed.position, feed.state) = (position, state);
    feed.source = Conn::source(ctx)?;
    feed.read(None)?;
    feed.caught_up("the same changes read a second time")?;
    feed.read(None)?;
    feed.caught_up("a read with nothing new")?;
    feed.change(ctx, 3)?;
    feed.read(None)?;
    feed.caught_up("changes after an empty read")?;
    Ok(Done::Checked)
}

fn bounded(ctx: &Ctx) -> CheckResult {
    let mut feed = Feed::start(ctx, "stepped")?;
    for tag in 1..=5 {
        feed.change(ctx, tag)?;
    }
    for _ in 0..100 {
        let before = feed.position.clone();
        let more = feed.read(Some(4))?;
        if !more {
            feed.caught_up("after reading in steps of 4")?;
            return Ok(Done::Checked);
        }
        ensure!(feed.position != before, "more was announced but the position did not move");
    }
    ensure!(false, "still more to read after 100 steps");
    Ok(Done::Checked)
}

fn between(ctx: &Ctx) -> CheckResult {
    let mut feed = Feed::start(ctx, "between")?;
    feed.change(ctx, 1)?;
    let expected = feed.rows.clone();
    drive::open(&feed.source, &[&feed.table], None, feed.mode(None))?;
    let plan = drive::plan(&feed.source, 0, read_spec(3))?;
    feed.change(ctx, 2)?;
    let (parts, _) = drive::read_partitions(&feed.source, 0, &plan)?;
    let end = drive::finish(&feed.source)?;
    feed.state = fold(&feed.table, &feed.state, arrange(&feed.table, &plan, parts)?)?;
    same(&expected, &feed.state, &feed.table.schema, "a view opened before a change")?;
    feed.position = end.position;
    feed.read(None)?;
    feed.caught_up("the change made while the previous read was open")?;
    Ok(Done::Checked)
}

fn acknowledge(ctx: &Ctx) -> CheckResult {
    let mut feed = Feed::start(ctx, "released")?;
    let (old_position, old_state) = (feed.position.clone(), feed.state.clone());
    feed.change(ctx, 1)?;
    feed.read(None)?;
    // After a crash the runner repeats what it last knew.
    feed.acknowledge(&feed.position)?;
    feed.acknowledge(&feed.position)?;
    feed.acknowledge(&old_position)?;
    feed.change(ctx, 2)?;
    feed.read(None)?;
    feed.caught_up("after repeated and late acknowledgements")?;
    // A released position may be lost, but must never quietly skip.
    match read(
        &feed.source,
        &feed.table,
        &old_state,
        ReadMode::Resume { position: old_position, max_rows: None },
        2,
    ) {
        Ok((state, _)) => same(&feed.rows, &state, &feed.table.schema, "from a released position")?,
        Err(e) => ensure!(
            e.class == ErrorClass::PositionLost,
            "a released position failed as {:?}, not position_lost: {e}",
            e.class
        ),
    }
    Ok(Done::Checked)
}

fn kind(ctx: &Ctx) -> CheckResult {
    let mut feed = Feed::start(ctx, "history")?;
    // Nothing new, and something, in one read and in several.
    feed.read(None)?;
    feed.change(ctx, 1)?;
    while feed.read(Some(4))? {}
    feed.change(ctx, 2)?;
    feed.read(None)?;
    feed.caught_up("after reads of every kind")?;
    Ok(Done::Checked)
}

fn position_lost(ctx: &Ctx) -> CheckResult {
    let mut feed = Feed::start(ctx, "trimmed")?;
    feed.change(ctx, 1)?;
    feed.read(None)?;
    feed.change(ctx, 2)?;
    if let Staged::Impossible(why) = ctx.sandbox.lose_position(&feed.table)? {
        return Ok(Done::NotTested(why));
    }
    match feed.read(None) {
        Ok(_) => ensure!(false, "read on from a position that was lost"),
        Err(e) => ensure!(
            e.class == ErrorClass::PositionLost,
            "a lost position failed as {:?}, not position_lost: {e}",
            e.class
        ),
    }
    // Everything is read again. In a history, that counts as newer than what is there.
    let source = Conn::source(ctx)?;
    let mode = ReadMode::Resume { position: None, max_rows: None };
    drive::open(&source, &[&feed.table], None, mode)?;
    let again = stream(&source, 0, &feed.table, 3)?;
    drive::finish(&source)?;
    let (lowest, highest) = (again.sequences().min().unwrap_or(i64::MAX), feed.highest);
    ensure!(
        !again.changes || lowest >= highest,
        "after a lost position, change {lowest} comes before {highest}, which was read earlier"
    );
    Ok(Done::Checked)
}
