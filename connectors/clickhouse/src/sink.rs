//! The sink.
//!
//! ClickHouse has no transactions, but two statements that happen completely or not at all: one
//! moves a partition of a table to another, and one lets two tables change names. A commit first
//! brings the rows into tables of its own, then writes down what is left to do, and then does it:
//!
//! 1. Count the staged rows, and build the whole new table if one is needed.
//! 2. Check the lease, and write the receipt as `prepared`, with the plan: which partitions of
//!    which staging table to **move** into which table, and which table to **swap** with the target.
//!    From here on the commit happens, whoever has to finish it.
//! 3. Carry out the plan. 4. Write the receipt as `committed`. 5. Drop what is left over.
//!
//! | Load | Move | Swap |
//! |---|---|---|
//! | append | staged rows into the target | |
//! | append to a new table | | the staging table |
//! | append that changes a key column | | staged and old rows in a new table |
//! | replace | | the staging table |
//! | replace in chunks | each chunk to those before it | all of them, with the last chunk |
//! | merge | | old and new rows in a new table |
//!
//! **After a crash** the next one with the lease finishes the plan before it does anything else,
//! also for another pipeline, and only then drops staging tables. What was done already shows:
//! - a partition was moved if it is gone from the staging table, which only this commit empties. If
//!   that table is missing, nobody can tell, which is an error and never counts as moved. If the
//!   server died while it moved a partition, parts of it can be in both tables. They are the same
//!   files, so their hashes tell, and the copies are dropped. Only parts that the target did not
//!   have before the commit count, because an earlier load may have had the same rows.
//! - tables were swapped if the target has the token of the plan in its comment.
//!
//! **Taken back** is a commit only if the server refused its first step, and its rows are all still
//! staged. Then its receipt becomes `aborted`.
//!
//! **Partitioned tables** get one move for each partition. So readers can see some partitions of an
//! append before the others, but a load is never left half done. A swap is one step for all of them.
//!
//! **Tables that exist** are the user's. Staging tables are created `AS` them, so that they are the
//! same in everything, and columns are added and changed with `ALTER`. Where it cannot, in columns
//! of a key, only their types are changed in the statement that the server gives for the table.
//! The result has to be as planned, or the load is refused.

use crate::catalog::{self, Relation};
use crate::client::{list, literal, quote, refused, sql, Client};
use crate::lease::Lease;
use crate::settings::Settings;
use crate::types::{self, carry, checked, lane_column, Column};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::arrow::ipc::writer::StreamWriter;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::convert::to_arrow;
use elver_sdk::protocol::{
    ColumnType, CommitReceipt, CommitSpec, Error, ErrorClass, Field, Result, Schema, SchemaChange,
    Slot, StreamId, StreamLoad, TargetStatus, WriteMode, DELETED, SEQUENCE,
};
use elver_sdk::sql::{check_history, fit, hash, parse_receipt, random, Numbered, Table, RECEIPTS};
use elver_sdk::{ByStream, Cancel, Sink, StageWriter, Target};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

const STAGING: &str = "_elver_stage_";
/// How many receipts a target keeps at least.
const KEPT: u64 = 200;
/// The mark of a swap, at the end of the comment of a table.
const MARK: &str = "[elver:";

#[derive(Debug, Clone)]
pub struct Options {
    pub engine: Option<String>,
    pub order_by: Option<Vec<String>>,
    pub lock_timeout: u64,
}

pub struct ClickhouseSink {
    pub settings: Settings,
    pub options: ByStream<Options>,
}

impl Sink for ClickhouseSink {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        Client::new(self.settings.clone()).check(cancel)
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
        let options = self.options.of(stream)?.clone();
        let database =
            stream.namespace.clone().unwrap_or_else(|| self.settings.database().to_string());
        let table = Table { namespace: Some(database.clone()), name: stream.name.clone() };
        if table.name.starts_with("_etl_") || table.name.starts_with("_elver_") {
            return Err(Error::config(format!("table name {:?} is reserved", table.name)));
        }
        create_database(&mut Client::new(self.settings.clone()), cancel, &database)?;
        let timeout = Duration::from_secs(options.lock_timeout);
        let (lease, client) = Lease::take(&self.settings, &table, timeout, cancel)?;
        let label = table.label();
        let mut inner = Inner {
            client,
            lease,
            settings: self.settings.clone(),
            options,
            pipeline: pipeline.into(),
            run_id: run_id.into(),
            prefix: format!("{STAGING}{:016x}_", hash(&label)),
            label,
            table,
            seq: 0,
            load: None,
            stages: HashMap::new(),
            collected: None,
            broken: false,
        };
        inner.take_over()?;
        Ok(Box::new(Locked(Mutex::new(inner))))
    }
}

fn create_database(client: &mut Client, cancel: &Cancel, name: &str) -> Result<()> {
    let engine = format!("SELECT engine FROM system.databases WHERE name = {}", literal(name));
    let mut found = client.column(cancel, &engine)?;
    if found.is_empty() {
        let create = format!("CREATE DATABASE IF NOT EXISTS {} ENGINE = Atomic", quote(name));
        client.execute(cancel, &create)?;
        found = client.column(cancel, &engine)?;
    }
    match found.first().map(String::as_str) {
        Some("Atomic") => Ok(()),
        other => Err(Error::config(format!(
            "database {name:?} has the engine {}; only in one with the engine Atomic can a table \
             take the place of another in one step",
            other.unwrap_or("of nothing, because it is not there")
        ))),
    }
}

struct Locked(Mutex<Inner>);

struct Inner {
    client: Client,
    lease: Lease,
    settings: Settings,
    options: Options,
    pipeline: String,
    run_id: String,
    table: Table,
    /// Names the target in receipts.
    label: String,
    /// Starts the name of every staging table of this target, in any run.
    prefix: String,
    /// Of the newest receipt. Another one means that somebody else had the lease.
    seq: u64,
    load: Option<StreamLoad>,
    /// By chunk.
    stages: HashMap<u32, Stage>,
    /// Where a replace collects its chunks until the last one.
    collected: Option<Table>,
    /// Nobody knows what became of a commit. The next one with the lease finds out.
    broken: bool,
}

#[derive(Clone)]
struct Stage {
    table: Table,
    /// Where each column of the lane goes.
    columns: Vec<Column>,
    /// The target was there when this was made.
    over: bool,
    /// The target needs another table in its place, because ALTER cannot change it to this one.
    rebuild: bool,
    /// Its rows can be counted, because the engine never drops one.
    keeps_rows: bool,
    /// What the server said that the writers wrote.
    written: Arc<AtomicU64>,
}

/// What a commit has left to do, see the top of this file.
#[derive(Debug, Clone, PartialEq)]
struct Plan {
    token: String,
    /// From this table, into that one, these partitions by their ids. The number is that of the
    /// newest block that the other one had before.
    moves: Option<(String, String, Vec<String>, u64)>,
    /// The table that takes the name of the target, and whether there is one that has it now.
    swap: Option<(String, bool)>,
}

impl Plan {
    fn write(&self) -> String {
        json!({ "token": self.token, "moves": self.moves, "swap": self.swap }).to_string()
    }

    fn read(text: &str) -> Result<Self> {
        let bad = || Error::fatal(format!("table {RECEIPTS} contains an unreadable plan"));
        let value: Value = serde_json::from_str(text).map_err(|_| bad())?;
        let part = |name: &str| value[name].clone();
        Ok(Self {
            token: serde_json::from_value(part("token")).map_err(|_| bad())?,
            moves: serde_json::from_value(part("moves")).map_err(|_| bad())?,
            swap: serde_json::from_value(part("swap")).map_err(|_| bad())?,
        })
    }
}

fn mark(token: &str) -> String {
    format!("{MARK}{token}]")
}

fn unmarked(comment: &str) -> &str {
    match comment.rfind(MARK) {
        Some(at) if comment.ends_with(']') => &comment[..at],
        _ => comment,
    }
}

fn never() -> Cancel {
    Cancel::default()
}

impl Locked {
    fn inner(&self) -> Result<MutexGuard<'_, Inner>> {
        let again = "the outcome of a commit is not known; take the lock again";
        let again = || Error::new(ErrorClass::Transient, again);
        let inner = self.0.lock().map_err(|_| again())?;
        if inner.broken {
            return Err(again());
        }
        Ok(inner)
    }
}

impl Target for Locked {
    fn status(&self) -> Result<Vec<TargetStatus>> {
        let mut inner = self.inner()?;
        let table = inner.table.clone();
        let mut schema = inner.relation(&table)?.map(|r| r.writable_schema());
        if let Some(schema) = &mut schema {
            // The runner adds these to a history itself.
            schema.fields.retain(|f| f.name != DELETED && f.name != SEQUENCE);
        }
        Ok(vec![TargetStatus { schema, last_commit: inner.last_receipt()?, at_most_once: false }])
    }

    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>> {
        let which = format!("run_id = {} AND chunk = {chunk}", literal(run_id));
        Ok(vec![self.inner()?.receipts(&which)?.pop()])
    }

    fn prepare(&self, streams: &[StreamLoad], _: &[SchemaRef]) -> Result<()> {
        let mut inner = self.inner()?;
        let load = &streams[0];
        let reserved = load.schema.fields.iter().find(|f| f.name.starts_with("_elver_"));
        if let Some(f) = reserved {
            let why = format!("column {:?} is reserved", f.name);
            return Err(Error::new(ErrorClass::Schema, why));
        }
        let table = inner.table.clone();
        match inner.relation(&table)? {
            Some(relation) => {
                accepts(&relation, load.mode)?;
                Change::of(&relation, load)?;
            }
            None => drop(inner.engine(load)?),
        }
        inner.load = Some(load.clone());
        Ok(())
    }

    fn writer(&self, slot: Slot, cancel: &Cancel) -> Result<Box<dyn StageWriter>> {
        let mut inner = self.inner()?;
        let load = inner.load()?;
        let stage = inner.stage(slot.chunk)?;
        let writer = Writer::new(Client::new(inner.settings.clone()), &load, &stage, cancel)?;
        if load.mode != WriteMode::Merge {
            return Ok(Box::new(writer));
        }
        let mut lane = load.lane_schema()?;
        lane.fields.push(position());
        Ok(Box::new(Numbered::new(Box::new(writer), &load, slot, to_arrow(&lane))?))
    }

    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>> {
        let mut inner = self.inner()?;
        let label = inner.label.clone();
        inner.commit(spec).map_err(|e| e.context(format!("table {label}")))?;
        Ok(spec.receipts(&inner.run_id))
    }

    fn abort(&self) {
        // The chunks of a replace that were committed are not among these.
        let Ok(mut inner) = self.inner() else { return };
        let stages: Vec<_> = inner.stages.drain().map(|(_, s)| s.table).collect();
        stages.iter().for_each(|t| inner.drop_table(t));
    }
}

/// Numbers the staged rows of a merge.
fn position() -> Field {
    Field::new("_elver_pos", ColumnType::Int64, false)
}

/// Whether Elver can load into such a table in this mode.
fn accepts(relation: &Relation, mode: WriteMode) -> Result<()> {
    let refuse = |why: String| Err(Error::config(format!("{} is a {why}", relation.table.label())));
    let engine = &relation.engine;
    if relation.is_view() {
        return refuse("view; a sink needs a table".into());
    }
    if !relation.is_merge_tree() || engine.starts_with("Replicated") || engine.starts_with("Shared")
    {
        return refuse(format!(
            "{engine} table; Elver writes tables of the MergeTree family on one server, whose \
             parts can be moved in one step"
        ));
    }
    if mode == WriteMode::Merge && relation.is_folding() && engine != "ReplacingMergeTree" {
        return refuse(format!(
            "{engine} table, where one key has many rows that count together; use append"
        ));
    }
    Ok(())
}

/// What an existing table needs before a load fits.
struct Change {
    /// After `ALTER TABLE` and its name, with commas between them.
    alter: Vec<String>,
    /// Columns of a key, which ALTER refuses, and their new types.
    keys: Vec<(Column, String)>,
    after: Schema,
}

impl Change {
    fn of(relation: &Relation, load: &StreamLoad) -> Result<Self> {
        let now = relation.writable_schema();
        check_history(load, &now, &relation.table.label())?;
        let is_history = load.changes && load.mode == WriteMode::Append;
        let want = if is_history { load.lane_schema()? } else { load.schema.clone() };
        for field in &want.fields {
            let Ok(column) = relation.column(&field.name) else { continue };
            let why = if !column.is_written() {
                "ClickHouse computes its values itself"
            } else if column.read == types::Read::Json {
                "Elver can only read this type"
            } else {
                continue;
            };
            let name = format!("column {:?} of type {}", field.name, column.named);
            return Err(Error::new(ErrorClass::Schema, format!("{name} cannot be loaded: {why}")));
        }
        let mut allowed = load.alter.clone();
        // Without a value, it has its default.
        allowed.retain(|change| match change {
            SchemaChange::AllowNull { column } => {
                want.fields.iter().any(|f| f.name == *column)
                    || relation.column(column).map_or(true, |c| c.kind != "DEFAULT")
            }
            _ => true,
        });
        let (_, after) = fit(&want, &now, &allowed)?;
        let mut change = Self { alter: vec![], keys: vec![], after };
        for (i, field) in change.after.fields.iter().enumerate() {
            if now.fields.get(i) == Some(field) {
                continue;
            }
            let name = quote(&field.name);
            let Ok(column) = relation.column(&field.name) else {
                change.alter.push(format!("ADD COLUMN {}", types::definition(field)));
                continue;
            };
            let named = column.altered(field)?;
            if named == column.named {
                continue;
            }
            match column.key {
                true => change.keys.push((column.clone(), named)),
                false => change.alter.push(format!("MODIFY COLUMN {name} {named}")),
            }
            let comment = types::comment(&field.ty).filter(|_| column.is_native(&column.field.ty));
            if let Some(comment) = comment {
                change.alter.push(format!("COMMENT COLUMN {name} '{comment}'"));
            }
        }
        Ok(change)
    }

    /// The statement that creates `new` like the old table, but with the new types of key columns.
    fn create(&self, relation: &Relation, new: &Table) -> Result<String> {
        if self.keys.is_empty() {
            return Ok(format!("CREATE TABLE {} AS {}", sql(new), sql(&relation.table)));
        }
        let unclear = || {
            let columns: Vec<_> = self.keys.iter().map(|(c, _)| &*c.field.name).collect();
            let why = format!(
                "the type of {} has to change, which is a part of a key of the table, and Elver \
                 cannot create this table anew; change it by hand first",
                columns.join(", ")
            );
            Error::new(ErrorClass::Schema, why)
        };
        // As ClickHouse prints it: every column starts with its name and its type.
        let printed = |c: &Column, named: &str| {
            let name = c.field.name.replace('\\', "\\\\").replace('`', "\\`");
            format!("`{name}` {named}")
        };
        let first = relation.columns.first().ok_or_else(unclear)?;
        let start = relation.create.find(&format!("({}", printed(first, &first.named)));
        let mut create = relation.create[start.ok_or_else(unclear)?..].to_string();
        for (column, named) in &self.keys {
            let old = printed(column, &column.named);
            let at = [format!("({old}"), format!(", {old}")].iter().find_map(|s| create.find(s));
            let at = at.ok_or_else(unclear)? + create[at.unwrap_or(0)..].find('`').unwrap_or(0);
            create.replace_range(at..at + old.len(), &printed(column, named));
        }
        let engine = &relation.engine_full;
        let null = self.keys.iter().any(|(_, named)| named.contains("Nullable("));
        if null && !engine.contains("allow_nullable_key") {
            let at = create.rfind(engine.as_str()).ok_or_else(unclear)?;
            let settings = engine.rfind(" SETTINGS ").ok_or_else(unclear)?;
            create.insert_str(at + settings + " SETTINGS ".len(), "allow_nullable_key = 1, ");
        }
        Ok(format!("CREATE TABLE {} {create}", sql(new)))
    }
}

// Receipts.
impl Inner {
    /// Settles what former holders of the lease have left.
    fn take_over(&mut self) -> Result<()> {
        let receipts = sql(&self.table.sibling(RECEIPTS));
        self.execute(&format!(
            "CREATE TABLE IF NOT EXISTS {receipts} (pipeline String, target String, \
             run_id String, chunk UInt32, last Bool, rows UInt64, state String, seq UInt64, \
             status String, plan String, committed_at DateTime64(6, 'UTC')) \
             ENGINE = MergeTree ORDER BY (target, seq)"
        ))?;
        // Every commit settles the one before it first, so only the newest can be open.
        let newest = format!(
            "SELECT seq, status, plan, pipeline, run_id, chunk, last, rows, state \
             FROM {receipts} WHERE target = {} ORDER BY seq DESC LIMIT 1",
            literal(&self.label)
        );
        if let Some(mut row) = self.client.query(&never(), &newest)?.pop() {
            let receipt = parse_receipt(row.split_off(4), RECEIPTS)?;
            let mut cells = row.into_iter().map(Option::unwrap_or_default);
            let mut next = || cells.next().unwrap_or_default();
            let (seq, status, plan, pipeline) = (next(), next(), next(), next());
            self.seq = seq.parse().map_err(|_| Error::fatal("a receipt without a number"))?;
            if status == "prepared" {
                let plan = Plan::read(&plan)?;
                let refused = self.carry_out(&plan, true).map_err(|e| {
                    e.context(format!("finishing an earlier commit to {}", self.label))
                })?;
                let status = if refused.is_none() { "committed" } else { "aborted" };
                self.write_receipt(&pipeline, &receipt, status, "")?;
            }
            self.unmark()?;
        }
        let unfinished = self.last_receipt()?.is_some_and(|r| r.run_id == self.run_id && !r.last);
        let collecting = self.collecting();
        let (mut kept, mut dead): (Vec<_>, Vec<_>) = self
            .staging_tables()?
            .into_iter()
            .partition(|t| unfinished && t.name.starts_with(&collecting));
        match kept.len() {
            1 => self.collected = kept.pop(),
            // Nobody can say which one it is, so the replace has to start again.
            _ => dead.extend(kept),
        }
        dead.iter().try_for_each(|t| self.execute(&format!("DROP TABLE IF EXISTS {}", sql(t))))
    }

    /// The committed ones of this pipeline for which `which` is true, the newest last.
    fn receipts(&mut self, which: &str) -> Result<Vec<CommitReceipt>> {
        let rows = self.client.query(
            &never(),
            &format!(
                "SELECT run_id, chunk, last, rows, state FROM {} WHERE target = {} \
                 AND pipeline = {} AND status = 'committed' AND {which} ORDER BY seq",
                sql(&self.table.sibling(RECEIPTS)),
                literal(&self.label),
                literal(&self.pipeline)
            ),
        )?;
        rows.into_iter().map(|row| parse_receipt(row, RECEIPTS)).collect()
    }

    fn last_receipt(&mut self) -> Result<Option<CommitReceipt>> {
        let newest = format!(
            "seq = (SELECT max(seq) FROM {} WHERE target = {} AND pipeline = {} \
             AND status = 'committed')",
            sql(&self.table.sibling(RECEIPTS)),
            literal(&self.label),
            literal(&self.pipeline)
        );
        Ok(self.receipts(&newest)?.pop())
    }

    fn write_receipt(
        &mut self,
        pipeline: &str,
        r: &CommitReceipt,
        status: &str,
        plan: &str,
    ) -> Result<()> {
        let seq = self.seq + 1;
        self.execute(&format!(
            "INSERT INTO {} (pipeline, target, run_id, chunk, last, rows, state, seq, status, \
             plan, committed_at) SELECT {}, {}, {}, {}, {}, {}, {}, {seq}, '{status}', {}, now64(6)",
            sql(&self.table.sibling(RECEIPTS)),
            literal(pipeline),
            literal(&self.label),
            literal(&r.run_id),
            r.chunk,
            r.last,
            r.rows,
            literal(&r.state.to_string()),
            literal(plan)
        ))?;
        self.seq = seq;
        Ok(())
    }
}

// Tables.
impl Inner {
    fn execute(&mut self, statement: &str) -> Result<()> {
        self.client.execute(&never(), statement)
    }

    fn count(&mut self, table: &Table) -> Result<u64> {
        self.client.count(&never(), &format!("SELECT count() FROM {}", sql(table)))
    }

    fn relation(&mut self, table: &Table) -> Result<Option<Relation>> {
        let database = table.namespace.as_deref().unwrap_or_default();
        catalog::relation(&mut self.client, &never(), database, &table.name)
    }

    /// For what is not needed any more. The next one with the lease drops what is left.
    fn drop_table(&mut self, table: &Table) {
        let _ = self.execute(&format!("DROP TABLE IF EXISTS {}", sql(table)));
    }

    fn staging_tables(&mut self) -> Result<Vec<Table>> {
        let names = self.client.column(
            &never(),
            &format!(
                "SELECT name FROM system.tables WHERE database = {} AND startsWith(name, {})",
                literal(self.table.namespace.as_deref().unwrap_or_default()),
                literal(&self.prefix)
            ),
        )?;
        Ok(names.into_iter().map(|name| self.table.sibling(name)).collect())
    }

    /// Starts the name of the table in which a replace of this run collects its chunks.
    fn collecting(&self) -> String {
        format!("{}{:08x}_", self.prefix, hash(&self.run_id) as u32)
    }

    fn unused(&self) -> Table {
        self.table.sibling(format!("{}{:016x}", self.prefix, random()))
    }

    fn load(&self) -> Result<StreamLoad> {
        self.load.clone().ok_or_else(|| Error::fatal("target is not prepared"))
    }

    /// Where this chunk is staged.
    fn stage(&mut self, chunk: u32) -> Result<Stage> {
        if let Some(stage) = self.stages.get(&chunk) {
            return Ok(stage.clone());
        }
        let load = self.load()?;
        let target = self.table.clone();
        let now = self.relation(&target)?;
        let over = now.is_some();
        let mut rebuild = false;
        let table = match load.mode {
            // The first chunk of a replace stays where it is, and the others are added to it.
            WriteMode::Replace if chunk == 0 => {
                self.table.sibling(format!("{}{:016x}", self.collecting(), random()))
            }
            _ => self.unused(),
        };
        let lane = load.lane_schema()?;
        match load.mode {
            WriteMode::Merge => self.execute(&format!(
                "CREATE TABLE {} ({}, _elver_pos Int64) ENGINE = MergeTree ORDER BY tuple()",
                sql(&table),
                types::lane_columns(&lane)
            ))?,
            WriteMode::Replace if chunk > 0 => {
                let all = self.collected()?;
                self.execute(&format!("CREATE TABLE {} AS {}", sql(&table), sql(&all)))?;
            }
            _ => rebuild = self.create(&table, now.as_ref(), &load)?,
        }
        let created = self.relation(&table)?.ok_or_else(|| Error::fatal("a table vanished"))?;
        let columns = match load.mode {
            WriteMode::Merge => created.columns.clone(),
            _ => {
                let columns = lane.fields.iter().map(|f| created.column(&f.name).cloned());
                columns.collect::<Result<_>>()?
            }
        };
        let keeps_rows = created.keeps_rows();
        let stage = Stage { table, columns, over, rebuild, keeps_rows, written: Arc::default() };
        self.stages.insert(chunk, stage.clone());
        Ok(stage)
    }

    fn collected(&self) -> Result<Table> {
        let why = "earlier chunks of this replace are missing; start it again";
        self.collected.clone().ok_or_else(|| Error::fatal(why))
    }

    /// Creates what may take the place of the target after this load. Returns whether that is the
    /// only way, because the target itself cannot be altered.
    fn create(&mut self, new: &Table, now: Option<&Relation>, load: &StreamLoad) -> Result<bool> {
        let Some(relation) = now else {
            let is_history = load.changes && load.mode == WriteMode::Append;
            let schema = if is_history { load.lane_schema()? } else { load.schema.clone() };
            let columns: Vec<_> = schema.fields.iter().map(types::definition).collect();
            let engine = self.engine(load)?;
            self.execute(&format!("CREATE TABLE {} ({}) {engine}", sql(new), columns.join(", ")))?;
            return Ok(true);
        };
        let change = Change::of(relation, load)?;
        self.execute(&change.create(relation, new)?)?;
        if !change.alter.is_empty() {
            self.execute(&format!("ALTER TABLE {} {}", sql(new), change.alter.join(", ")))?;
        }
        if !change.keys.is_empty() {
            // Nothing but these types may differ.
            let made = self.relation(new)?.ok_or_else(|| Error::fatal("a table vanished"))?;
            let wanted = |old: &Column| match change
                .keys
                .iter()
                .find(|(c, _)| c.field.name == old.field.name)
            {
                Some((_, named)) => named.clone(),
                None => change
                    .after
                    .fields
                    .iter()
                    .find(|f| f.name == old.field.name)
                    .and_then(|f| old.altered(f).ok())
                    .unwrap_or(old.named.clone()),
            };
            let as_planned = relation.columns.iter().all(|old| {
                made.column(&old.field.name)
                    .is_ok_and(|c| c.named == wanted(old) && c.kind == old.kind && c.key == old.key)
            });
            if !as_planned || made.sorting_key != relation.sorting_key {
                let why = "Elver cannot change the key of this table; change it by hand first";
                return Err(Error::new(ErrorClass::Schema, why));
            }
        }
        Ok(!change.keys.is_empty())
    }

    /// What follows the columns of a new table.
    fn engine(&self, load: &StreamLoad) -> Result<String> {
        let mut engine = self.options.engine.as_deref().unwrap_or("MergeTree");
        let mut order = match &self.options.order_by {
            Some(columns) => columns.clone(),
            None => load.key.clone(),
        };
        if load.errors {
            // The settings are about the table with the data.
            (engine, order) = ("MergeTree", vec![]);
        }
        let field = |name: &String| {
            let found = load.schema.fields.iter().find(|f| f.name == *name);
            let missing = || Error::config(format!("order_by names {name:?}, which is no column"));
            found.ok_or_else(missing)
        };
        let fields: Vec<&Field> = order.iter().map(field).collect::<Result<_>>()?;
        if fields.is_empty() && engine != "MergeTree" {
            // It would keep one row of the whole table.
            return Err(Error::config(format!(
                "a new {engine} table needs order_by, which says what the rows are that replace \
                 each other"
            )));
        }
        let settings = match fields.iter().any(|f| f.nullable) {
            true => " SETTINGS allow_nullable_key = 1",
            false => "",
        };
        Ok(format!("ENGINE = {engine} ORDER BY ({}){settings}", list(&order)))
    }

    /// The ids of the partitions of a table that hold rows.
    fn partitions(&mut self, table: &Table) -> Result<Vec<String>> {
        let ids = format!(
            "SELECT DISTINCT partition_id FROM system.parts WHERE database = {} AND table = {} \
             AND active AND rows > 0 ORDER BY partition_id",
            literal(table.namespace.as_deref().unwrap_or_default()),
            literal(&table.name)
        );
        self.client.column(&never(), &ids)
    }
}

// The commit.
impl Inner {
    fn commit(&mut self, spec: &CommitSpec) -> Result<()> {
        let load = self.load()?;
        let rows = spec.streams[0].staged_rows;
        let receipt = spec.receipts(&self.run_id).remove(0);
        // No lane may have written anything, but a replace must still empty the target.
        let stage = self.stage(spec.chunk)?;
        let staged = match stage.keeps_rows {
            true => self.count(&stage.table)?,
            false => stage.written.load(SeqCst),
        };
        same_count(staged, rows)?;
        let target = self.table.clone();
        let now = self.relation(&target)?;
        if now.is_some() != stage.over {
            let why = "it was created or dropped while it was loaded";
            return Err(Error::new(ErrorClass::Transient, why));
        }

        let name = stage.table.name.clone();
        let mut plan = Plan { token: format!("{:016x}", random()), moves: None, swap: None };
        // Built only now, and dropped if the commit does not get further.
        let mut built = None;
        match (load.mode, &now) {
            (WriteMode::Append, Some(now)) if !stage.rebuild => {
                let change = Change::of(now, &load)?;
                if !change.alter.is_empty() {
                    let alter = change.alter.join(", ");
                    self.execute(&format!("ALTER TABLE {} {alter}", sql(&target)))?;
                }
                let partitions = self.partitions(&stage.table)?;
                let newest = self.newest_block(&target)?;
                plan.moves = Some((name, target.name.clone(), partitions, newest));
            }
            (WriteMode::Append, now) => {
                if let Some(now) = now {
                    self.copy(now, &stage.table, "1")?;
                }
                plan.swap = Some((name, stage.over));
            }
            (WriteMode::Replace, _) if spec.chunk == 0 && spec.last => {
                plan.swap = Some((name, stage.over));
            }
            (WriteMode::Replace, _) if spec.chunk == 0 => {
                // It stays where it is, and nobody sees it, so its receipt is all there is to do.
                self.still_mine()?;
                self.recorded(&receipt, "")?;
                self.collected = Some(stage.table);
                self.stages.remove(&0);
                return Ok(());
            }
            (WriteMode::Replace, _) => {
                let all = self.collected()?;
                self.check_collected(&all, spec.chunk)?;
                let partitions = self.partitions(&stage.table)?;
                let newest = self.newest_block(&all)?;
                plan.moves = Some((name, all.name.clone(), partitions, newest));
                plan.swap = spec.last.then(|| (all.name.clone(), stage.over));
            }
            (WriteMode::Merge, now) => {
                let new = self.unused();
                let done = self.merge(&load, &stage, now.as_ref(), &new);
                if let Err(e) = done {
                    self.drop_table(&new);
                    return Err(e);
                }
                plan.swap = Some((new.name.clone(), stage.over));
                built = Some(new);
            }
        }
        if let Err(e) = self.publish(&receipt, &plan, now.as_ref()) {
            // Otherwise the next one with the lease may still need it.
            if let Some(new) = built.filter(|_| !self.broken) {
                self.drop_table(&new);
            }
            return Err(e);
        }
        // The load is committed, so this cannot fail any more.
        self.stages.remove(&spec.chunk);
        self.drop_table(&stage.table);
        if let Some((new, _)) = &plan.swap {
            self.drop_table(&target.sibling(new.clone()));
            self.collected = None;
            let _ = self.unmark();
        }
        self.prune();
        Ok(())
    }

    fn publish(
        &mut self,
        receipt: &CommitReceipt,
        plan: &Plan,
        now: Option<&Relation>,
    ) -> Result<()> {
        if let Some((new, _)) = &plan.swap {
            let comment = now.map_or("", |r| unmarked(&r.comment));
            let new = self.table.sibling(new.clone());
            self.set_comment(&new, &format!("{comment}{}", mark(&plan.token)))?;
        }
        self.still_mine()?;
        let pipeline = self.pipeline.clone();
        // It may be there even if the answer got lost.
        self.unknown(|s| s.write_receipt(&pipeline, receipt, "prepared", &plan.write()))?;
        match self.unknown(|s| s.carry_out(plan, false))? {
            None => self.recorded(receipt, ""),
            Some(refused) => {
                self.unknown(|s| s.write_receipt(&pipeline, receipt, "aborted", ""))?;
                Err(refused)
            }
        }
    }

    fn recorded(&mut self, receipt: &CommitReceipt, plan: &str) -> Result<()> {
        let pipeline = self.pipeline.clone();
        self.unknown(|s| s.write_receipt(&pipeline, receipt, "committed", plan))
    }

    /// If this fails, the outcome of the commit is not known.
    fn unknown<T>(&mut self, step: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        step(self).map_err(|e| {
            self.broken = true;
            Error::new(ErrorClass::CommitUnknown, e.message)
        })
    }

    /// Fails if somebody else had the lease since this one took it.
    fn still_mine(&mut self) -> Result<()> {
        self.lease.check()?;
        let newest = format!(
            "SELECT max(seq) FROM {} WHERE target = {}",
            sql(&self.table.sibling(RECEIPTS)),
            literal(&self.label)
        );
        if self.client.count(&never(), &newest)? == self.seq {
            return Ok(());
        }
        Err(Error::new(ErrorClass::Transient, "another run has loaded it in the meantime"))
    }

    /// Does what is left of a plan. Returns why the server refuses it, if nothing of it was done.
    fn carry_out(&mut self, plan: &Plan, after_crash: bool) -> Result<Option<Error>> {
        if let Some((from, into, partitions, newest)) = &plan.moves {
            let from = self.table.sibling(from.clone());
            let into = self.table.sibling(into.clone());
            if self.relation(&from)?.is_none() {
                return Err(Error::fatal(format!(
                    "staging table {} is gone, so nobody can tell whether its rows were loaded; \
                     compare the target with the source, then delete the newest row of this \
                     target from {RECEIPTS}",
                    from.label()
                )));
            }
            let copied = after_crash && self.drop_copies(&from, &into, *newest)?;
            for id in self.partitions(&from)? {
                let moved = self.execute(&format!(
                    "ALTER TABLE {} MOVE PARTITION ID {} TO TABLE {}",
                    sql(&from),
                    literal(&id),
                    sql(&into)
                ));
                if let Err(e) = moved {
                    let nothing = refused(&e) && !copied && self.partitions(&from)? == *partitions;
                    return if nothing { Ok(Some(e)) } else { Err(e) };
                }
            }
        }
        let Some((new, over)) = &plan.swap else { return Ok(None) };
        let (new, target) = (self.table.sibling(new.clone()), self.table.clone());
        if self.is_marked(&target, plan)? {
            return Ok(None);
        }
        if !self.is_marked(&new, plan)? {
            return Err(Error::fatal(format!(
                "{} is gone, which was to take its place; compare the target with the source, \
                 then delete the newest row of this target from {RECEIPTS}",
                new.label()
            )));
        }
        let swapped = if *over && self.relation(&target)?.is_some() {
            self.execute(&format!("EXCHANGE TABLES {} AND {}", sql(&new), sql(&target)))
        } else {
            self.execute(&format!("RENAME TABLE {} TO {}", sql(&new), sql(&target)))
        };
        let Err(e) = swapped else { return Ok(None) };
        if self.is_marked(&target, plan)? {
            return Ok(None);
        }
        if !refused(&e) {
            return Err(e);
        }
        if plan.moves.is_some() {
            // It has the rows of a chunk that does not count, so the replace has to start again.
            self.execute(&format!("DROP TABLE IF EXISTS {}", sql(&new)))?;
        }
        Ok(Some(e))
    }

    fn is_marked(&mut self, table: &Table, plan: &Plan) -> Result<bool> {
        let found = self.relation(table)?;
        Ok(found.is_some_and(|r| r.comment.ends_with(&mark(&plan.token))))
    }

    /// Drops the parts that a dying server had copied to the other table, but not yet removed here,
    /// and returns whether there were any. They are newer there than the block `newest`.
    /// Those that were merged there since are known for some minutes too.
    fn drop_copies(&mut self, from: &Table, into: &Table, newest: u64) -> Result<bool> {
        let database = literal(self.table.namespace.as_deref().unwrap_or_default());
        let parts = |what: &str, table: &Table, more: &str| {
            format!(
                "SELECT {what} FROM system.parts WHERE database = {database} AND table = {}{more}",
                literal(&table.name)
            )
        };
        let newer = format!(" AND min_block_number > {newest}");
        let copied = parts("hash_of_all_files", into, &newer);
        let copies =
            parts("name", from, &format!(" AND active AND hash_of_all_files IN ({copied})"));
        let copies = self.client.column(&never(), &copies)?;
        for name in &copies {
            self.execute(&format!("ALTER TABLE {} DROP PART {}", sql(from), literal(name)))?;
        }
        Ok(!copies.is_empty())
    }

    /// Numbers of blocks only grow, so every part that a table gets later has a higher one.
    fn newest_block(&mut self, table: &Table) -> Result<u64> {
        let newest = format!(
            "SELECT max(max_block_number) FROM system.parts WHERE database = {} AND table = {}",
            literal(table.namespace.as_deref().unwrap_or_default()),
            literal(&table.name)
        );
        self.client.count(&never(), &newest)
    }

    fn set_comment(&mut self, table: &Table, comment: &str) -> Result<()> {
        self.execute(&format!("ALTER TABLE {} MODIFY COMMENT {}", sql(table), literal(comment)))
    }

    /// Gives the target the comment that its user wrote, once the receipt says it all.
    fn unmark(&mut self) -> Result<()> {
        let target = self.table.clone();
        let Some(now) = self.relation(&target)? else { return Ok(()) };
        match unmarked(&now.comment) {
            comment if comment == now.comment => Ok(()),
            comment => self.set_comment(&target, comment),
        }
    }

    /// The chunks before this one must all be there.
    fn check_collected(&mut self, all: &Table, chunk: u32) -> Result<()> {
        let which = format!("run_id = {} AND chunk < {chunk}", literal(&self.run_id));
        let earlier = self.receipts(&which)?;
        let relation = self.relation(all)?;
        let rows: u64 = earlier.iter().map(|r| r.rows).sum();
        let complete = match relation {
            None => false,
            Some(r) if r.keeps_rows() => self.count(all)? == rows,
            Some(_) => true,
        };
        if complete && earlier.len() as u64 == u64::from(chunk) {
            return Ok(());
        }
        Err(Error::fatal("earlier chunks of this replace are missing; start it again"))
    }

    /// Old receipts say nothing that anybody asks for.
    fn prune(&mut self) {
        if self.seq % 50 > 1 {
            return;
        }
        let Some(old) = self.seq.checked_sub(KEPT) else { return };
        // The newest of every pipeline says where it goes on.
        let receipts = sql(&self.table.sibling(RECEIPTS));
        let target = literal(&self.label);
        let _ = self.execute(&format!(
            "DELETE FROM {receipts} WHERE target = {target} AND seq < {old} AND run_id != {} \
             AND seq NOT IN (SELECT max(seq) FROM {receipts} WHERE target = {target} \
             AND status = 'committed' GROUP BY pipeline)",
            literal(&self.run_id)
        ));
    }
}

// Building a new table.
impl Inner {
    /// Copies the rows of the target for which `which` is true, with all that is stored of them.
    fn copy(&mut self, from: &Relation, to: &Table, which: &str) -> Result<()> {
        let stored: Vec<_> = from.columns.iter().filter(|c| c.is_stored()).collect();
        let columns = list(stored.iter().map(|c| &c.field.name));
        self.execute(&format!(
            "INSERT INTO {} ({columns}) SELECT {columns} FROM {} AS t WHERE {which} \
             SETTINGS insert_allow_materialized_columns = 1",
            sql(to),
            sql(&from.table)
        ))
    }

    /// Fills `new` with the rows of the target that the load does not touch, and the newest of the
    /// load for each key. Where the target has several rows for a key of the load, one is left.
    fn merge(
        &mut self,
        load: &StreamLoad,
        stage: &Stage,
        now: Option<&Relation>,
        new: &Table,
    ) -> Result<()> {
        let before = now.map(|r| self.count(&r.table)).transpose()?;
        self.create(new, now, load)?;
        let made = self.relation(new)?.ok_or_else(|| Error::fatal("a table vanished"))?;
        let lane = load.lane_schema()?;
        let at = |name: &str| lane.fields.iter().position(|f| f.name == name);
        let order = match (&load.dedup_cursor, load.changes) {
            (_, true) => at(SEQUENCE).map(|i| format!("{} DESC", lane_column(i))),
            (Some(cursor), false) => at(cursor).map(|i| newest(i, &lane.fields[i].ty)),
            (None, false) => None,
        };
        let order: Vec<_> = order.into_iter().chain(["_elver_pos DESC".into()]).collect();
        let key: Vec<_> = load.key.iter().filter_map(|k| at(k)).map(lane_column).collect();
        // One row for each key, with the names and types of the new table.
        let (mut values, mut checks) = (vec![], vec![]);
        let (mut key_values, mut key_checks) = (vec![], vec![]);
        for (i, field) in lane.fields.iter().enumerate() {
            let name = quote(&field.name);
            if !load.schema.fields.iter().any(|f| f.name == field.name) {
                continue;
            }
            let (value, check) = carry(&lane_column(i), field, made.column(&field.name)?);
            let (value, check) = (format!("{value} AS {name}"), check.map(|c| (&field.name, c)));
            if load.key.contains(&field.name) {
                key_values.push(value.clone());
                key_checks.extend(check.clone());
            }
            values.push(value);
            checks.extend(check);
        }
        let newest = format!(
            "SELECT * FROM {} ORDER BY {} LIMIT 1 BY {}",
            sql(&stage.table),
            order.join(", "),
            key.join(", ")
        );
        // A deleted row may have nothing but its key, so only that is converted.
        let staged_keys = format!(
            "(SELECT {} FROM ({newest}) WHERE {})",
            key_values.join(", "),
            checked(key_checks)
        );
        let alive = match at(DELETED).filter(|_| load.changes) {
            Some(i) => format!("SELECT * FROM ({newest}) WHERE NOT {}", lane_column(i)),
            None => newest,
        };
        let staged =
            format!("(SELECT {} FROM ({alive}) WHERE {})", values.join(", "), checked(checks));
        let names: Vec<&str> = load.schema.fields.iter().map(|f| &*f.name).collect();
        let columns = list(&names);
        let keys = list(&load.key);
        let mut missing = String::new();
        if let Some(now) = now {
            // In the type that the new table has, so that values of both are compared as one.
            let mut typed = vec![];
            for k in &load.key {
                let (old, new) = (now.column(k)?, made.column(k)?);
                typed.push(match old.named == new.named {
                    true => format!("t.{}", quote(k)),
                    false => format!("CAST(t.{}, {})", quote(k), literal(&new.named)),
                });
            }
            let on = load.key.iter().zip(&typed).map(|(k, t)| format!("{t} = s.{}", quote(k)));
            let on = on.collect::<Vec<_>>().join(" AND ");
            let typed = typed.join(", ");
            let null: Vec<_> = load.key.iter().map(|k| format!("t.{} IS NULL", quote(k))).collect();
            let touched = format!("({typed}) IN (SELECT {keys} FROM {staged_keys})");
            self.copy(now, new, &format!("NOT ({touched}) OR {}", null.join(" OR ")))?;
            let own: Vec<&str> = now
                .columns
                .iter()
                .filter(|c| c.is_written() && !names.contains(&&*c.field.name))
                .map(|c| &*c.field.name)
                .collect();
            if !own.is_empty() {
                // Columns that only the target has keep their values.
                let ours: Vec<_> = names.iter().map(|n| format!("s.{}", quote(n))).collect();
                let theirs: Vec<_> = own.iter().map(|n| format!("t.{}", quote(n))).collect();
                let per: Vec<_> = load.key.iter().map(|k| format!("s.{}", quote(k))).collect();
                self.execute(&format!(
                    "INSERT INTO {} ({columns}, {}) SELECT {}, {} FROM {} AS t \
                     INNER JOIN {staged} AS s ON {on} LIMIT 1 BY {}",
                    sql(new),
                    list(&own),
                    ours.join(", "),
                    theirs.join(", "),
                    sql(&now.table),
                    per.join(", ")
                ))?;
                missing = format!(
                    " WHERE ({keys}) NOT IN (SELECT {typed} FROM {} AS t WHERE {touched})",
                    sql(&now.table)
                );
            }
        }
        self.execute(&format!(
            "INSERT INTO {} ({columns}) SELECT {columns} FROM {staged}{missing}",
            sql(new)
        ))?;
        if let (Some(before), Some(now)) = (before, now) {
            if now.keeps_rows() && self.count(&now.table)? != before {
                let why = "somebody else changed it while it was merged";
                return Err(Error::new(ErrorClass::Transient, why));
            }
        }
        Ok(())
    }
}

/// The `ORDER BY` terms that put the highest value of a column first and nulls last.
fn newest(index: usize, ty: &ColumnType) -> String {
    let c = lane_column(index);
    if *ty != ColumnType::NumericText {
        return format!("{c} DESC NULLS LAST");
    }
    // Digits compare as text once there are as many, and the other way round below zero.
    let text = format!("ifNull({c}, '')");
    let below = format!("startsWith({text}, '-')");
    let part = |n: u8| format!("splitByChar('.', trimLeft({text}, '-'))[{n}]");
    let (whole, fraction) = (part(1), format!("trimRight({}, '0')", part(2)));
    let turned = |v: &str| format!("translate({v}, '0123456789', '9876543210')");
    format!(
        "{c} IS NULL, {below}, if({below}, -1, 1) * toInt64(length({whole})) DESC, \
         if({below}, {}, {whole}) DESC, if({below}, concat({}, ':'), {fraction}) DESC",
        turned(&whole),
        turned(&fraction)
    )
}

fn same_count(staged: u64, expected: u64) -> Result<()> {
    if staged == expected {
        return Ok(());
    }
    Err(Error::fatal(format!("refusing to commit: {expected} rows expected, {staged} staged")))
}

/// How much one INSERT holds at most, unless a single batch is larger. Each becomes one part for
/// every partition it has rows for, and ClickHouse does not like many small parts.
const INSERT_BYTES: usize = 64 << 20;
const INSERT_ROWS: usize = 1 << 20;

/// Sends its rows in inserts of their own, so that the server never waits for a slow source.
struct Writer {
    client: Client,
    cancel: Cancel,
    insert: String,
    lane: Schema,
    schema: SchemaRef,
    held: Option<StreamWriter<Vec<u8>>>,
    /// In `held`.
    waiting: usize,
    rows: u64,
    written: Arc<AtomicU64>,
}

impl Writer {
    fn new(client: Client, load: &StreamLoad, stage: &Stage, cancel: &Cancel) -> Result<Self> {
        let mut lane = load.lane_schema()?;
        if load.mode == WriteMode::Merge {
            lane.fields.push(position());
        }
        let (mut names, mut values, mut checks) = (vec![], vec![], vec![]);
        for (i, (field, column)) in lane.fields.iter().zip(&stage.columns).enumerate() {
            let (value, check) = carry(&lane_column(i), field, column);
            names.push(&column.field.name);
            values.push(value);
            checks.extend(check.map(|c| (field.name.clone(), c)));
        }
        let insert = format!(
            "INSERT INTO {} ({}) SELECT {} FROM input({}) WHERE {} FORMAT ArrowStream",
            sql(&stage.table),
            list(names),
            values.join(", "),
            literal(&types::lane_columns(&lane)),
            checked(checks)
        );
        Ok(Self {
            client,
            cancel: cancel.clone(),
            insert,
            schema: types::insert_schema(&lane),
            lane,
            held: None,
            waiting: 0,
            rows: 0,
            written: stage.written.clone(),
        })
    }

    fn flush(&mut self) -> Result<()> {
        let Some(held) = self.held.take() else { return Ok(()) };
        let data = held.into_inner().map_err(encoding)?;
        let rows = std::mem::take(&mut self.waiting) as u64;
        same_count(self.client.insert(&self.cancel, &self.insert, &data)?, rows)?;
        self.rows += rows;
        self.written.fetch_add(rows, SeqCst);
        Ok(())
    }
}

fn encoding(e: elver_sdk::arrow::error::ArrowError) -> Error {
    Error::fatal(format!("building a batch: {e}"))
}

impl StageWriter for Writer {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        types::check_values(&self.lane, &batch)?;
        let batch = RecordBatch::try_new(self.schema.clone(), batch.columns().to_vec());
        let batch = batch.map_err(encoding)?;
        let held = match &mut self.held {
            Some(held) => held,
            none => none.insert(StreamWriter::try_new(vec![], &self.schema).map_err(encoding)?),
        };
        held.write(&batch).map_err(encoding)?;
        self.waiting += batch.num_rows();
        if held.get_ref().len() >= INSERT_BYTES || self.waiting >= INSERT_ROWS {
            self.flush()?;
        }
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> Result<u64> {
        self.flush()?;
        Ok(self.rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_plan_comes_back_as_it_was() {
        let plan = Plan {
            token: "t".into(),
            moves: Some(("a".into(), "b".into(), vec!["all".into(), "\"\\'".into()], 7)),
            swap: Some(("c".into(), true)),
        };
        assert_eq!(Plan::read(&plan.write()).unwrap(), plan);
        let plan = Plan { moves: None, swap: None, ..plan };
        assert_eq!(Plan::read(&plan.write()).unwrap(), plan);
        assert!(Plan::read("{}").is_err());
    }

    #[test]
    fn a_mark_leaves_the_comment_of_the_user_alone() {
        assert_eq!(unmarked(&format!("mine [x]{}", mark("t"))), "mine [x]");
        assert_eq!(unmarked("about [elver:x] things"), "about [elver:x] things");
        assert_eq!(unmarked(""), "");
    }
}
