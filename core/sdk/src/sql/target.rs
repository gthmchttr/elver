use super::{
    hash, quote, Apply, Assign, Dialect, Stage, Table, KEPT, PENDING, POSITION, RECEIPTS, STAGING,
};
use crate::protocol::*;
use crate::{convert, Cancel, StageWriter, Target};
use arrow::array::{Array, ArrayRef, Int64Array};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, Hasher};
use std::sync::{Arc, Mutex, MutexGuard};

/// Bits of a position that number the rows of one partition.
const ROW_BITS: u32 = 40;
/// Receipts of this pipeline for one target.
const OURS: &str = "\"pipeline\" = $1 AND \"target\" = $2";

/// A [`Target`] for any database with a [`Dialect`].
pub struct SqlTarget<D>(Mutex<Inner<D>>);

pub(super) struct Inner<D> {
    pub db: D,
    pub pipeline: String,
    pub run_id: String,
    pub places: Vec<Place>,
    loads: Vec<StreamLoad>,
    /// Staging tables by chunk and stream.
    stages: HashMap<(u32, u32), Stage>,
    /// The chunk that is being written straight into the target, in a transaction already open.
    direct: Option<u32>,
    /// A transaction may still be open, or a commit half recorded, so nothing this connection says
    /// can be trusted.
    pub broken: bool,
}

pub(super) struct Place {
    pub table: Table,
    /// Names the target in receipts.
    pub label: String,
    /// Starts the name of every staging table of this target, in any run.
    prefix: String,
    /// Where a replace collects its chunks until the last one.
    collected: Option<Table>,
}

/// One step from the staged rows to the target.
pub(super) enum Step {
    Create {
        table: Table,
        schema: Schema,
        key: Vec<String>,
    },
    Alter {
        table: Table,
        now: Schema,
        after: Schema,
        changes: Vec<SchemaChange>,
    },
    AddKey {
        table: Table,
        key: Vec<String>,
    },
    Clear(Table),
    Append(Apply),
    Merge(Apply),
    /// Fails unless the table has this many rows.
    Count(Table, u64),
}

impl Step {
    pub fn changes_table(&self) -> bool {
        matches!(self, Self::Create { .. } | Self::Alter { .. } | Self::AddKey { .. })
    }
}

/// What one target needs, in this order.
#[derive(Default)]
pub(super) struct Work {
    pub steps: Vec<Step>,
    /// Takes the place of the target.
    pub swap: Option<Table>,
    pub drops: Vec<Table>,
}

fn lock_again() -> Error {
    Error::new(ErrorClass::Transient, "the database connection failed; take the lock again")
}

impl<D: Dialect> SqlTarget<D> {
    /// Locks the targets and clears what dead runs left. Call it from [`Sink::lock`](crate::Sink::lock).
    pub fn open(mut db: D, pipeline: &str, streams: &[StreamId], run_id: &str) -> Result<Self> {
        let mut places = vec![];
        let mut labels = HashSet::new();
        for stream in streams {
            let table = db.resolve(stream)?;
            check_name(&db, "table", &table.name)?;
            if let Some(n) = &table.namespace {
                check_name(&db, "schema", n)?;
            }
            let name = table.name.to_lowercase();
            if [RECEIPTS, PENDING].contains(&&*name) || name.starts_with(STAGING) {
                return Err(Error::config(format!("table name {name:?} is reserved")));
            }
            let mut label = table.label();
            if db.ignores_case_of_tables() {
                label = label.to_lowercase();
            }
            if !labels.insert(label.clone()) {
                return Err(Error::config(format!("two streams would load into table {label}")));
            }
            let prefix = format!("{STAGING}{:016x}_", hash(&label));
            places.push(Place { table, label, prefix, collected: None });
        }
        let mut sorted: Vec<_> = places.iter().map(|p| p.table.clone()).collect();
        sorted.sort();
        db.lock(&sorted)?;

        let mut inner = Inner {
            db,
            pipeline: pipeline.into(),
            run_id: run_id.into(),
            places,
            loads: vec![],
            stages: HashMap::new(),
            direct: None,
            broken: false,
        };
        let places = 0..inner.places.len();
        places.clone().try_for_each(|i| inner.create_receipts(i))?;
        if inner.separate() {
            places.clone().try_for_each(|i| inner.create_pending(i))?;
            inner.settle().map_err(|e| match e.class {
                // Nobody waits for the outcome of this one: the next to take the lock settles it.
                ErrorClass::CommitUnknown => Error::new(ErrorClass::Transient, e.message),
                _ => e,
            })?;
        }
        places.clone().try_for_each(|i| inner.clear_dead_staging(i))?;
        Ok(Self(Mutex::new(inner)))
    }

    fn inner(&self) -> Result<MutexGuard<'_, Inner<D>>> {
        // Poisoned by a panic, which may have left a transaction open.
        let inner = self.0.lock().map_err(|_| lock_again())?;
        if inner.broken {
            return Err(lock_again());
        }
        Ok(inner)
    }
}

impl<D: Dialect> Target for SqlTarget<D> {
    fn status(&self) -> Result<Vec<TargetStatus>> {
        let mut inner = self.inner()?;
        let streams = inner.places.len();
        let status = |i: usize| {
            let table = inner.places[i].table.clone();
            let mut schema = inner.db.describe(&table)?;
            if let Some(s) = &mut schema {
                // The runner adds these to a history itself.
                s.fields.retain(|f| f.name != DELETED && f.name != SEQUENCE);
            }
            Ok(TargetStatus { schema, last_commit: inner.last_receipt(i)?, at_most_once: false })
        };
        (0..streams).map(status).collect()
    }

    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>> {
        let mut inner = self.inner()?;
        let streams = inner.places.len();
        (0..streams).map(|i| inner.receipt(i, run_id, chunk)).collect()
    }

    fn prepare(&self, streams: &[StreamLoad], _: &[SchemaRef]) -> Result<()> {
        let mut inner = self.inner()?;
        if inner.direct.is_some() || !inner.stages.is_empty() {
            return Err(Error::fatal("prepare while staged rows wait for a commit"));
        }
        for (i, load) in streams.iter().enumerate() {
            check_columns(&inner.db, load)?;
            let table = inner.places[i].table.clone();
            if let Some(now) = inner.db.describe(&table)? {
                check_history(load, &now, &inner.places[i].label)?;
            }
        }
        inner.loads = streams.to_vec();
        Ok(())
    }

    fn writer(&self, slot: Slot, cancel: &Cancel) -> Result<Box<dyn StageWriter>> {
        let mut inner = self.inner()?;
        let load = inner.load(slot.stream as usize)?;
        let stage = match inner.stages.get(&(slot.chunk, slot.stream)).cloned() {
            Some(stage) => stage,
            None if inner.goes_direct(&load)? => inner.open_direct(slot, &load)?,
            None => {
                let stage = inner.stage(slot.stream as usize, slot.chunk, &load)?;
                inner.db.create_stage(&stage)?;
                inner.stages.insert((slot.chunk, slot.stream), stage.clone());
                stage
            }
        };
        let writer = inner.db.writer(&stage, slot, cancel)?;
        if load.mode != WriteMode::Merge {
            return Ok(writer);
        }
        Ok(Box::new(Numbered::new(writer, &load, slot, stage.batches)?))
    }

    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>> {
        let mut inner = self.inner()?;
        let done = inner.apply(spec);
        // Rows written directly are either in the target now or gone.
        inner.direct = None;
        if let Err(e) = done {
            // Otherwise a later lookup could see a receipt that was never committed.
            inner.broken |= inner.db.rollback().is_err();
            return Err(e);
        }
        inner.stages.retain(|(chunk, _), _| *chunk != spec.chunk);
        Ok(spec.receipts(&inner.run_id))
    }

    fn abort(&self) {
        let Ok(mut inner) = self.inner() else { return };
        inner.direct = None;
        if inner.db.rollback().is_err() {
            inner.broken = true;
            return;
        }
        let stages: Vec<_> = inner.stages.drain().map(|(_, s)| s.table).collect();
        for table in stages {
            let _ = inner.db.drop_table(&table);
        }
    }
}

// Receipts.
impl<D: Dialect> Inner<D> {
    fn receipts(&self, i: usize) -> Table {
        self.places[i].table.sibling(RECEIPTS)
    }

    /// `seq` orders the receipts of a target. Clocks may go backwards, and the newest receipt holds
    /// the state the next run continues from.
    fn create_receipts(&mut self, i: usize) -> Result<()> {
        let table = self.receipts(i);
        if self.db.exists(&table)? {
            return Ok(());
        }
        let created = self.db.create_receipts(&table);
        // Another pipeline, with other targets, may have been faster.
        if created.is_err() && self.db.describe(&table)?.is_some() {
            return Ok(());
        }
        created
    }

    /// What [`parse_receipt`] reads.
    pub(super) fn receipt_columns(&self) -> String {
        let [chunk, last, rows] = ["chunk", "last", "rows"].map(|c| self.db.as_text(&quote(c)));
        format!("\"run_id\", {chunk}, {last}, {rows}, \"state\"")
    }

    /// The one for which `which` is true. It may use parameters from `$3`.
    fn find_receipt(
        &mut self,
        i: usize,
        which: &str,
        more: &[&str],
    ) -> Result<Option<CommitReceipt>> {
        let (columns, table) = (self.receipt_columns(), self.receipts(i).sql());
        let sql = format!("SELECT {columns} FROM {table} WHERE {OURS} AND {which}");
        let params = [&[&*self.pipeline, &*self.places[i].label], more].concat();
        let row = self.db.query(&sql, &params)?.into_iter().next();
        row.map(|row| parse_receipt(row, RECEIPTS)).transpose()
    }

    pub(super) fn receipt(
        &mut self,
        i: usize,
        run_id: &str,
        chunk: u32,
    ) -> Result<Option<CommitReceipt>> {
        self.find_receipt(i, &format!("\"run_id\" = $3 AND \"chunk\" = {chunk}"), &[run_id])
    }

    fn last_receipt(&mut self, i: usize) -> Result<Option<CommitReceipt>> {
        let table = self.receipts(i).sql();
        let newest = format!("\"seq\" = (SELECT max(\"seq\") FROM {table} WHERE {OURS})");
        self.find_receipt(i, &newest, &[])
    }

    pub(super) fn write_own_receipt(&mut self, i: usize, r: &CommitReceipt) -> Result<()> {
        let (pipeline, target) = (self.pipeline.clone(), self.places[i].label.clone());
        self.write_receipt(&self.receipts(i), &pipeline, &target, r)
    }

    /// Fails if this chunk already has one: the primary key is the last line against a double load.
    pub(super) fn write_receipt(
        &mut self,
        table: &Table,
        pipeline: &str,
        target: &str,
        r: &CommitReceipt,
    ) -> Result<()> {
        let table = table.sql();
        // Asked for on its own, because some databases refuse to read the table that they change.
        let newest = ["coalesce(max(\"seq\"), 0)".into()];
        let from = format!("{table} WHERE {OURS}");
        let seq = self.numbers(&newest, &from, &[pipeline, target])?[0] + 1;
        // As text, because not every database has a word for true.
        let last = u8::from(r.last);
        let sql = format!(
            "INSERT INTO {table} (\"pipeline\", \"target\", \"run_id\", \"state\", \"chunk\", \
             \"last\", \"rows\", \"seq\", \"committed_at\") \
             VALUES ($1, $2, $3, $4, {}, '{last}', {}, {seq}, {})",
            r.chunk,
            r.rows,
            self.db.now()
        );
        self.db.execute(&sql, &[pipeline, target, &r.run_id, &r.state.to_string()])?;

        // Only the newest receipt is ever continued from, and states can be large. Of the others, a
        // run may still ask whether they are there, and a replace needs all of its own at the end.
        let sql = format!(
            "UPDATE {table} SET \"state\" = 'null' \
             WHERE {OURS} AND \"seq\" < {seq} AND \"state\" <> 'null'"
        );
        self.db.execute(&sql, &[pipeline, target])?;
        let Some(old) = seq.checked_sub(KEPT) else { return Ok(()) };
        let sql =
            format!("DELETE FROM {table} WHERE {OURS} AND \"seq\" <= {old} AND \"run_id\" <> $3");
        self.db.execute(&sql, &[pipeline, target, &r.run_id])
    }

    /// Numbers from a query with one row.
    fn numbers(&mut self, columns: &[String], from: &str, params: &[&str]) -> Result<Vec<u64>> {
        let columns: Vec<_> = columns.iter().map(|c| self.db.as_text(c)).collect();
        let sql = format!("SELECT {} FROM {from}", columns.join(", "));
        let row = self.db.query(&sql, params)?.into_iter().next().unwrap_or_default();
        let numbers: Option<Vec<u64>> = row.into_iter().map(|v| v?.parse().ok()).collect();
        numbers
            .filter(|n| n.len() == columns.len())
            .ok_or_else(|| Error::fatal(format!("the database did not answer with numbers: {sql}")))
    }

    fn count(&mut self, table: &Table) -> Result<u64> {
        Ok(self.numbers(&[self.db.count_of("*")], &table.sql(), &[])?[0])
    }
}

// Staging.
impl<D: Dialect> Inner<D> {
    fn load(&self, stream: usize) -> Result<StreamLoad> {
        self.loads.get(stream).cloned().ok_or_else(|| Error::fatal("target is not prepared"))
    }

    /// Starts the name of the table in which a replace of this run collects its chunks.
    fn collecting(&self, i: usize) -> String {
        format!("{}{:08x}_", self.places[i].prefix, hash(&self.run_id) as u32)
    }

    fn clear_dead_staging(&mut self, i: usize) -> Result<()> {
        let unfinished = self.last_receipt(i)?.is_some_and(|r| r.run_id == self.run_id && !r.last);
        let (prefix, collecting) = (self.places[i].prefix.clone(), self.collecting(i));
        let found = self.db.tables(&self.places[i].table.sibling(&prefix))?;
        let (mut kept, mut dead): (Vec<_>, Vec<_>) =
            found.into_iter().partition(|t| unfinished && t.name.starts_with(&collecting));
        match kept.len() {
            1 => self.places[i].collected = kept.pop(),
            // Nobody can say which one it is, so the replace has to start again.
            _ => dead.extend(kept),
        }
        // Checked again because `_` is a wildcard in LIKE.
        dead.retain(|t| t.name.starts_with(&prefix));
        dead.iter().try_for_each(|t| self.db.drop_table(t))
    }

    /// A name that was never used before: MariaDB can lose its data files if it is killed while names
    /// go from one table to another.
    pub(super) fn unused(&self, i: usize) -> Table {
        let place = &self.places[i];
        place.table.sibling(format!("{}{:016x}", place.prefix, random()))
    }

    fn stage(&mut self, i: usize, chunk: u32, load: &StreamLoad) -> Result<Stage> {
        let mut schema = load.lane_schema()?;
        if load.mode == WriteMode::Merge {
            schema.fields.push(Field::new(POSITION, ColumnType::Int64, false));
        }
        let target = self.places[i].table.clone();
        let table = match load.mode {
            // The first chunk of a replace stays where it is, and the others are added to it.
            WriteMode::Replace if chunk == 0 => {
                target.sibling(format!("{}{:016x}", self.collecting(i), random()))
            }
            _ => self.unused(i),
        };
        let durable = match load.mode {
            WriteMode::Replace => true,
            // The connection is busy with the rows, and the target is there.
            WriteMode::Append if self.direct.is_some() => false,
            // A new table is not worth copying either, see `pending`.
            WriteMode::Append => self.separate() && !self.db.exists(&target)?,
            WriteMode::Merge => false,
        };
        let batches = convert::to_arrow(&schema);
        let key = if load.mode == WriteMode::Merge { load.key.clone() } else { vec![] };
        Ok(Stage { table, target, batches, schema, durable, key, direct: false })
    }

    /// Where this chunk is staged.
    pub(super) fn stage_of(&mut self, i: usize, spec: &CommitSpec) -> Result<Stage> {
        let at = (spec.chunk, i as u32);
        if let Some(stage) = self.stages.get(&at) {
            return Ok(stage.clone());
        }
        // No lane wrote anything, but a replace must still empty the target.
        let stage = self.stage(i, spec.chunk, &self.load(i)?)?;
        self.db.create_stage(&stage)?;
        // Otherwise it goes with the transaction if that fails.
        if self.separate() {
            self.stages.insert(at, stage.clone());
        }
        Ok(stage)
    }

    fn goes_direct(&mut self, load: &StreamLoad) -> Result<bool> {
        let simple = load.mode == WriteMode::Append && load.alter.is_empty() && !load.errors;
        // Rejected rows come after these, and wait in a table made before.
        let alone = simple && self.loads.iter().filter(|l| !l.errors).count() == 1;
        if alone && self.separate() && self.direct.is_none() {
            // A new table would be there long before its rows, and can have them all at once.
            let target = self.places[0].table.clone();
            if !self.db.exists(&target)? {
                return Ok(false);
            }
        }
        Ok(alone && self.db.direct(load))
    }

    fn open_direct(&mut self, slot: Slot, load: &StreamLoad) -> Result<Stage> {
        match self.direct {
            Some(chunk) if chunk != slot.chunk => {
                let why = format!("chunk {chunk} must be committed before {} starts", slot.chunk);
                return Err(Error::fatal(why));
            }
            Some(_) => {}
            None => {
                for i in 1..self.places.len() {
                    // In the transaction, other connections could not see it.
                    let stage = self.stage(i, slot.chunk, &self.load(i)?)?;
                    self.db.create_stage(&stage)?;
                    self.stages.insert((slot.chunk, i as u32), stage);
                }
                // Those for rejected rows too, if that ends the transaction later.
                let opened = match self.separate() {
                    true => (0..self.places.len())
                        .try_for_each(|i| self.fit_now(i))
                        .and_then(|()| self.db.begin()),
                    false => self.db.begin().and_then(|()| self.fit_now(0)),
                };
                if let Err(e) = opened {
                    self.broken = self.db.rollback().is_err();
                    return Err(e);
                }
                self.direct = Some(slot.chunk);
            }
        }
        let table = self.places[0].table.clone();
        Ok(Stage { table, direct: true, ..self.stage(0, slot.chunk, load)? })
    }
}

// The commit.
impl<D: Dialect> Inner<D> {
    fn apply(&mut self, spec: &CommitSpec) -> Result<()> {
        let first = match self.direct {
            None => 0,
            Some(chunk) if chunk == spec.chunk => 1,
            Some(chunk) => {
                return Err(Error::fatal(format!("chunk {chunk} must be committed first")))
            }
        };
        if self.separate() {
            return self.commit_separately(first, spec);
        }
        match first {
            0 => self.db.begin()?,
            _ => self.finish_direct(spec)?,
        }
        for i in first..self.places.len() {
            self.apply_one(i, spec).map_err(|e| self.about(i, e))?;
        }
        for (i, receipt) in spec.receipts(&self.run_id).iter().enumerate().skip(first) {
            self.write_own_receipt(i, receipt)?;
        }
        self.db.commit()
    }

    pub(super) fn about(&self, i: usize, e: Error) -> Error {
        e.context(format!("table {}", self.places[i].label))
    }

    pub(super) fn finish_direct(&mut self, spec: &CommitSpec) -> Result<()> {
        let table = self.places[0].table.clone();
        same_count(self.db.finish_direct(&table)?, spec.streams[0].staged_rows)?;
        self.write_own_receipt(0, &spec.receipts(&self.run_id)[0])
    }

    fn apply_one(&mut self, i: usize, spec: &CommitSpec) -> Result<()> {
        let stage = self.stage_of(i, spec)?;
        self.check_staged(i, &stage, spec)?;
        let work = self.plan(i, &stage, spec, true)?;
        work.steps.iter().try_for_each(|s| self.run(s))?;
        if let Some(new) = &work.swap {
            self.db.swap(new, &self.places[i].table)?;
        }
        work.drops.iter().try_for_each(|t| self.db.drop_table(t))
    }

    pub(super) fn run(&mut self, step: &Step) -> Result<()> {
        match step {
            Step::Create { table, schema, key } => self.db.create_table(table, schema, key),
            Step::Alter { table, now, after, changes } => self.db.alter(table, now, after, changes),
            Step::AddKey { table, key } => self.db.add_key(table, key),
            Step::Clear(table) => self.db.clear(table),
            Step::Append(apply) => self.db.append(apply),
            Step::Merge(apply) => self.db.merge(apply),
            Step::Count(table, rows) => same_count(self.count(table)?, *rows),
        }
    }

    /// Changes nothing. `swap` says whether staged tables may take the place of their targets.
    pub(super) fn plan(
        &mut self,
        i: usize,
        stage: &Stage,
        spec: &CommitSpec,
        swap: bool,
    ) -> Result<Work> {
        let load = &self.load(i)?;
        // In a transaction of its own there is no need to move nothing.
        let moves = !self.separate() || spec.streams[i].staged_rows > 0;
        let mut work = Work::default();
        let table = self.places[i].table.clone();
        match load.mode {
            WriteMode::Append if swap && stage.durable && !self.db.exists(&table)? => {
                work.swap = Some(stage.table.clone());
            }
            WriteMode::Append => {
                let (target, _) = self.fit_target(i, load, &mut work.steps)?;
                let from = (&stage.table, &stage.schema);
                let apply = self.assign(from, (&table, &target), load);
                work.steps.extend(moves.then_some(Step::Append(apply)));
                work.drops.push(stage.table.clone());
            }
            WriteMode::Merge => {
                let (target, fresh) = self.fit_target(i, load, &mut work.steps)?;
                let from = (&stage.table, &load.schema);
                let mut apply = self.assign(from, (&table, &target), load);
                apply.fresh = fresh;
                work.steps.extend(moves.then_some(Step::Merge(apply)));
                if fresh && self.adds_key_later() {
                    work.steps.push(Step::AddKey { table, key: load.key.clone() });
                }
                work.drops.push(stage.table.clone());
            }
            WriteMode::Replace if spec.chunk > 0 => {
                self.collect(i, load, stage, spec, swap, &mut work)?;
            }
            WriteMode::Replace if spec.last => {
                self.publish(i, load, (&stage.table, &stage.schema), swap, &mut work)?;
            }
            WriteMode::Replace => self.places[i].collected = Some(stage.table.clone()),
        }
        Ok(work)
    }

    pub(super) fn check_staged(
        &mut self,
        i: usize,
        stage: &Stage,
        spec: &CommitSpec,
    ) -> Result<()> {
        let (load, rows) = (self.load(i)?, spec.streams[i].staged_rows);
        // A merge also needs to know about its keys.
        if load.mode != WriteMode::Merge {
            if let Some(staged) = self.db.staged(stage)? {
                return same_count(staged, rows);
            }
        }
        // `count(column)` leaves out nulls, so one scan answers both questions. The writers refused
        // nulls already, but a database may store other values as null: SQLite does that to NaN.
        let mut columns = vec![self.db.count_of("*")];
        if load.mode == WriteMode::Merge {
            columns.extend(load.key.iter().map(|k| self.db.count_of(&quote(k))));
        }
        let counts = self.numbers(&columns, &stage.table.sql(), &[])?;
        same_count(counts[0], rows)?;
        match load.key.iter().zip(&counts[1..]).find(|(_, n)| **n != rows) {
            Some((key, _)) => Err(null_key(key)),
            None => Ok(()),
        }
    }

    /// Afterwards it would end the transaction, so then it comes first.
    fn adds_key_later(&self) -> bool {
        self.db.adds_key_later() && !self.separate()
    }

    fn fit_now(&mut self, i: usize) -> Result<()> {
        let mut steps = vec![];
        self.fit_target(i, &self.load(i)?, &mut steps)?;
        steps.iter().try_for_each(|s| self.run(s)).map_err(|e| self.about(i, e))
    }

    /// Adds the steps that create or alter the target so the load fits. Returns its schema after
    /// them, and whether it is new.
    fn fit_target(
        &mut self,
        i: usize,
        load: &StreamLoad,
        steps: &mut Vec<Step>,
    ) -> Result<(Schema, bool)> {
        let table = self.places[i].table.clone();
        let is_history = load.changes && load.mode == WriteMode::Append;
        let want = if is_history { load.lane_schema()? } else { load.schema.clone() };
        let Some(now) = self.db.describe(&table)? else {
            // Only a merge guarantees that keys are unique.
            let keyed = load.mode == WriteMode::Merge && !self.adds_key_later();
            let key = if keyed { load.key.clone() } else { vec![] };
            steps.push(Step::Create { table, schema: want.clone(), key });
            return Ok((want, true));
        };
        check_history(load, &now, &self.places[i].label)?;
        let (changes, after) = fit(&want, &now, &load.alter)?;
        steps.extend(alter(&table, now, &after, changes));
        Ok((after, false))
    }

    fn assign(&self, from: (&Table, &Schema), to: (&Table, &Schema), load: &StreamLoad) -> Apply {
        let assign = |f: &Field| {
            let staged = Apply::staged_column(&f.name);
            let ty = &column(to.1, &f.name).expect("fits").ty;
            let same = *ty == f.ty;
            let value = if same { staged } else { self.db.cast(&staged, &f.ty, ty) };
            Assign { column: f.name.clone(), value }
        };
        let cursor = load.dedup_cursor.as_ref().and_then(|c| column(from.1, c));
        let cursor = cursor.map(|f| self.db.newest(&self.db.sort_key(&quote(&f.name), &f.ty)));
        Apply {
            target: to.0.clone(),
            staged: from.0.clone(),
            columns: from.1.fields.iter().map(assign).collect(),
            key: load.key.clone(),
            changes: load.changes,
            fresh: false,
            newest_first: Apply::newest_first(load.changes, cursor),
        }
    }

    /// Adds one chunk of a replace to those before it, and publishes them all after the last.
    fn collect(
        &mut self,
        i: usize,
        load: &StreamLoad,
        stage: &Stage,
        spec: &CommitSpec,
        swap: bool,
        work: &mut Work,
    ) -> Result<()> {
        let from = format!(
            "{} WHERE {OURS} AND \"run_id\" = $3 AND \"chunk\" < {}",
            self.receipts(i).sql(),
            spec.chunk
        );
        let columns = [self.db.count_of("*"), "coalesce(sum(\"rows\"), 0)".into()];
        let params = [self.pipeline.clone(), self.places[i].label.clone(), self.run_id.clone()];
        let earlier = self.numbers(&columns, &from, &params.each_ref().map(|p| p.as_str()))?;
        // If another run took the lock in between, the earlier chunks are gone.
        let all = self.places[i].collected.clone().filter(|_| earlier[0] == u64::from(spec.chunk));
        let now = all.as_ref().map_or(Ok(None), |all| self.db.describe(all))?;
        let (Some(all), Some(now)) = (all, now) else {
            let why = "earlier chunks of this replace are missing; start it again";
            return Err(Error::fatal(why));
        };
        // These rows are not visible yet, so the table may follow the load freely.
        let needed = load.schema.changes_for(&now)?;
        let (changes, schema) = fit(&load.schema, &now, &needed)?;
        work.steps.extend(alter(&all, now, &schema, changes));
        if !self.added(i, &spec.receipts(&self.run_id)[i])? {
            let apply = self.assign((&stage.table, &stage.schema), (&all, &schema), load);
            work.steps.push(Step::Append(apply));
        }
        work.drops.push(stage.table.clone());
        if spec.last {
            let rows = earlier[1] + spec.streams[i].staged_rows;
            work.steps.push(Step::Count(all.clone(), rows));
            self.publish(i, load, (&all, &schema), swap, work)?;
        }
        Ok(())
    }

    /// Makes `from` the new contents of the target.
    fn publish(
        &mut self,
        i: usize,
        load: &StreamLoad,
        (from, schema): (&Table, &Schema),
        swap: bool,
        work: &mut Work,
    ) -> Result<()> {
        let table = self.places[i].table.clone();
        let Some(now) = self.db.describe(&table)? else {
            if swap {
                work.swap = Some(from.clone());
                return Ok(());
            }
            let apply = self.assign((from, schema), (&table, schema), load);
            work.steps.push(Step::Create { table, schema: schema.clone(), key: vec![] });
            work.steps.push(Step::Append(apply));
            work.drops.push(from.clone());
            return Ok(());
        };
        check_history(load, &now, &self.places[i].label)?;
        let (changes, after) = fit(schema, &now, &load.alter)?;
        if swap && same_columns(schema, &after) && self.db.can_swap(from, &table)? {
            let (changes, relaxed) = relax(schema, &now);
            work.steps.extend(alter(from, schema.clone(), &relaxed, changes));
            work.swap = Some(from.clone());
            return Ok(());
        }
        let apply = self.assign((from, schema), (&table, &after), load);
        work.steps.push(Step::Clear(table.clone()));
        work.steps.extend(alter(&table, now, &after, changes));
        work.steps.push(Step::Append(apply));
        work.drops.push(from.clone());
        Ok(())
    }
}

fn alter(table: &Table, now: Schema, after: &Schema, changes: Vec<SchemaChange>) -> Option<Step> {
    let (table, after) = (table.clone(), after.clone());
    (!changes.is_empty()).then_some(Step::Alter { table, now, after, changes })
}

/// What makes the columns of `new` allow null where those of `old` do.
fn relax(new: &Schema, old: &Schema) -> (Vec<SchemaChange>, Schema) {
    let mut after = new.clone();
    let mut changes = vec![];
    for f in after.fields.iter_mut().filter(|f| !f.nullable) {
        if column(old, &f.name).is_some_and(|c| c.nullable) {
            f.nullable = true;
            changes.push(SchemaChange::AllowNull { column: f.name.clone() });
        }
    }
    (changes, after)
}

/// Different every time, in every process.
pub fn random() -> u64 {
    RandomState::new().build_hasher().finish()
}

/// Puts `new` in the place of `target`. Its columns that allowed null keep allowing it, whatever this
/// load holds.
pub fn swap(db: &mut impl Dialect, new: &Table, target: &Table) -> Result<()> {
    if let (Some(now), Some(old)) = (db.describe(new)?, db.describe(target)?) {
        let (changes, after) = relax(&now, &old);
        if !changes.is_empty() {
            db.alter(new, &now, &after, &changes)?;
        }
    }
    db.swap(new, target)
}

/// A receipt from its run, chunk, `last`, rows and state as text.
pub fn parse_receipt(row: Vec<Option<String>>, table: &str) -> Result<CommitReceipt> {
    let bad = || Error::fatal(format!("table {table} contains an unreadable receipt"));
    let row: Option<Vec<String>> = row.into_iter().collect();
    let row = <[String; 5]>::try_from(row.ok_or_else(bad)?).map_err(|_| bad())?;
    let [run_id, chunk, last, rows, state] = row;
    Ok(CommitReceipt {
        run_id,
        chunk: chunk.parse().map_err(|_| bad())?,
        last: ["1", "t", "true"].contains(&&*last.to_lowercase()),
        rows: rows.parse().map_err(|_| bad())?,
        state: serde_json::from_str(&state).map_err(|_| bad())?,
    })
}

fn check_name(db: &impl Dialect, what: &str, name: &str) -> Result<()> {
    let why = if name.is_empty() {
        "is empty".into()
    } else if name.contains('\0') {
        "contains a zero byte".into()
    } else if name.len() > db.max_name() {
        format!("is longer than {} bytes", db.max_name())
    } else {
        return Ok(());
    };
    Err(Error::new(ErrorClass::Schema, format!("{what} name {name:?} {why}")))
}

fn check_columns(db: &impl Dialect, load: &StreamLoad) -> Result<()> {
    let mut seen = HashSet::new();
    for f in &load.schema.fields {
        check_name(db, "column", &f.name)?;
        // The protocol compares names exactly; the database may not.
        let name = if db.ignores_case() { f.name.to_lowercase() } else { f.name.clone() };
        let why = if name.starts_with("_elver_") {
            "is reserved"
        } else if !seen.insert(name) {
            "appears twice, because this database ignores case"
        } else {
            continue;
        };
        return Err(Error::new(ErrorClass::Schema, format!("column {:?} {why}", f.name)));
    }
    match &load.dedup_cursor {
        Some(c) if column(&load.schema, c).is_none() => {
            Err(Error::config(format!("dedup cursor {c:?} is not a column")))
        }
        _ => Ok(()),
    }
}

/// A history has one row per change, a table one per key. Mixing them would corrupt either.
pub fn check_history(load: &StreamLoad, now: &Schema, label: &str) -> Result<()> {
    let is_history = column(now, DELETED).is_some();
    let wants_history = load.changes && load.mode == WriteMode::Append;
    if is_history == wants_history {
        return Ok(());
    }
    let (is, not) = match is_history {
        true => ("a history of changes", "a plain table"),
        false => ("a plain table", "a history of changes"),
    };
    let why = format!("table {label} is {is}, not {not}; choose another table or drop it");
    Err(Error::new(ErrorClass::Schema, why))
}

fn column<'a>(schema: &'a Schema, name: &str) -> Option<&'a Field> {
    schema.fields.iter().find(|f| f.name == name)
}

fn same_columns(a: &Schema, b: &Schema) -> bool {
    let same = |f: &Field| column(b, &f.name).is_some_and(|g| g.ty == f.ty);
    a.fields.len() == b.fields.len() && a.fields.iter().all(same)
}

/// Those `allowed` changes that `now` still needs, and the schema after them. Changes stay in the
/// plan of every chunk, so most are already done. Fails if `want` would not fit even then.
pub fn fit(
    want: &Schema,
    now: &Schema,
    allowed: &[SchemaChange],
) -> Result<(Vec<SchemaChange>, Schema)> {
    let mut after = now.clone();
    let mut changes = vec![];
    for change in allowed {
        let name = match change {
            SchemaChange::AddColumn { field } => &field.name,
            SchemaChange::Widen { column, .. } | SchemaChange::AllowNull { column } => column,
        };
        match (after.fields.iter_mut().find(|f| f.name == *name), change) {
            (None, SchemaChange::AddColumn { field }) => after.fields.push(field.clone()),
            (Some(f), SchemaChange::Widen { to, .. }) if !f.ty.holds(to) => f.ty = to.clone(),
            (Some(f), SchemaChange::AllowNull { .. }) if !f.nullable => f.nullable = true,
            _ => continue,
        }
        changes.push(change.clone());
    }
    let mut missing = want.changes_for(&after)?;
    // The user may have forbidden nulls, and there may be none.
    missing.retain(|c| !matches!(c, SchemaChange::AllowNull { .. }));
    match &missing[..] {
        [] => Ok((changes, after)),
        missing => {
            let why = format!("the target changed since this load was planned: {missing:?}");
            Err(Error::new(ErrorClass::Schema, why))
        }
    }
}

fn same_count(staged: u64, expected: u64) -> Result<()> {
    if staged == expected {
        return Ok(());
    }
    Err(Error::fatal(format!("refusing to commit: {expected} rows expected, {staged} staged")))
}

fn null_key(column: &str) -> Error {
    let why = format!("key column {column:?} contains null, so the row cannot be merged");
    Error::new(ErrorClass::BadData, why)
}

/// A writer for a merge: adds each row's position as a last column, and refuses null keys before a
/// whole load is wasted on them.
pub struct Numbered {
    writer: Box<dyn StageWriter>,
    keys: Vec<usize>,
    next: i64,
    schema: SchemaRef,
}

impl Numbered {
    /// `schema` is that of the batches `writer` receives, with the position. The key must be in the
    /// load.
    pub fn new(
        writer: Box<dyn StageWriter>,
        load: &StreamLoad,
        slot: Slot,
        schema: SchemaRef,
    ) -> Result<Self> {
        if slot.partition >> (63 - ROW_BITS) > 0 {
            return Err(Error::fatal("too many partitions"));
        }
        let index =
            |k: &String| load.schema.fields.iter().position(|f| f.name == *k).expect("checked");
        let keys = load.key.iter().map(index).collect();
        Ok(Self { writer, keys, next: i64::from(slot.partition) << ROW_BITS, schema })
    }
}

impl StageWriter for Numbered {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        if let Some(k) = self.keys.iter().find(|k| batch.column(**k).null_count() > 0) {
            return Err(null_key(self.schema.field(*k).name()));
        }
        let end = self.next + batch.num_rows() as i64;
        let positions: ArrayRef = Arc::new(Int64Array::from_iter_values(self.next..end));
        self.next = end;
        let columns = batch.columns().iter().cloned().chain([positions]).collect();
        let numbered = RecordBatch::try_new(self.schema.clone(), columns);
        self.writer.write(numbered.map_err(|e| Error::fatal(e.to_string()))?)
    }
    fn finish(self: Box<Self>) -> Result<u64> {
        self.writer.finish()
    }
}
