use super::{hash, quote, Apply, Assign, Dialect, Stage, Table, KEPT, POSITION, RECEIPTS, STAGING};
use crate::protocol::*;
use crate::{convert, Cancel, StageWriter, Target};
use arrow::array::{Array, ArrayRef, Int64Array};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};

/// Bits of a position that number the rows of one partition.
const ROW_BITS: u32 = 40;

/// A [`Target`] for any database with a [`Dialect`].
pub struct SqlTarget<D>(Mutex<Inner<D>>);

struct Inner<D> {
    db: D,
    pipeline: String,
    run_id: String,
    places: Vec<Place>,
    loads: Vec<StreamLoad>,
    /// Staging tables by chunk and stream.
    stages: HashMap<(u32, u32), Stage>,
    /// The chunk that is being written straight into the target, in a transaction already open.
    direct: Option<u32>,
    /// A transaction may still be open, so nothing this connection says can be trusted.
    broken: bool,
}

struct Place {
    table: Table,
    /// Names the target in receipts.
    label: String,
    /// Starts the name of every staging table of this target, in any run.
    prefix: String,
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
            if name == RECEIPTS || name.starts_with(STAGING) {
                return Err(Error::config(format!("table name {name:?} is reserved")));
            }
            let label = fold(&db, &table.label());
            if !labels.insert(label.clone()) {
                return Err(Error::config(format!("two streams would load into table {label}")));
            }
            let prefix = format!("{STAGING}{:016x}_", hash(&label));
            places.push(Place { table, label, prefix });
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
        for i in 0..inner.places.len() {
            inner.create_receipts(i)?;
            inner.clear_dead_staging(i)?;
        }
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
            Ok(TargetStatus { schema, last_commit: inner.last_receipt(i)? })
        };
        (0..streams).map(status).collect()
    }

    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>> {
        let mut inner = self.inner()?;
        let streams = inner.places.len();
        let find = |i| {
            let which = format!("AND run_id = $3 AND chunk = {chunk}");
            inner.receipt(i, &which, &[run_id])
        };
        (0..streams).map(find).collect()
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
        let stage = match inner.stages.get(&(slot.chunk, slot.stream)) {
            Some(stage) => stage.clone(),
            None if inner.goes_direct(&load) => inner.open_direct(slot, &load)?,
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
        if slot.partition >> (63 - ROW_BITS) > 0 {
            return Err(Error::fatal("too many partitions"));
        }
        let index =
            |k: &String| load.schema.fields.iter().position(|f| f.name == *k).expect("checked");
        Ok(Box::new(Numbered {
            writer,
            keys: load.key.iter().map(index).collect(),
            next: i64::from(slot.partition) << ROW_BITS,
            schema: stage.batches,
        }))
    }

    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>> {
        let mut inner = self.inner()?;
        let done = inner.apply(spec).and_then(|()| inner.db.commit());
        // Rows written directly are either in the target now or gone.
        inner.direct = None;
        if let Err(e) = done {
            // Otherwise a later lookup could see a receipt that was never committed.
            inner.broken = inner.db.rollback().is_err();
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
        let ty = |t| self.db.type_name(&t);
        let (text, int, bool) = (ty(ColumnType::Text), ty(ColumnType::Int64), ty(ColumnType::Bool));
        let sql = format!(
            "CREATE TABLE {} (\"pipeline\" {text} NOT NULL, \"target\" {text} NOT NULL, \
             \"run_id\" {text} NOT NULL, \"chunk\" {int} NOT NULL, \"last\" {bool} NOT NULL, \
             \"rows\" {int} NOT NULL, \"state\" {text} NOT NULL, \"seq\" {int} NOT NULL, \
             \"committed_at\" TIMESTAMP WITH TIME ZONE NOT NULL, \
             PRIMARY KEY (\"pipeline\", \"target\", \"run_id\", \"chunk\"))",
            table.sql()
        );
        let created = self.db.execute(&sql, &[]);
        // Another pipeline, with other targets, may have been faster.
        if created.is_err() && self.db.describe(&table)?.is_some() {
            return Ok(());
        }
        created
    }

    /// `which` may use parameters from `$3`.
    fn receipt(&mut self, i: usize, which: &str, more: &[&str]) -> Result<Option<CommitReceipt>> {
        let text = self.db.type_name(&ColumnType::Text);
        let sql = format!(
            "SELECT \"run_id\", CAST(\"chunk\" AS {text}), CAST(\"last\" AS {text}), \
             CAST(\"rows\" AS {text}), \"state\" FROM {} \
             WHERE \"pipeline\" = $1 AND \"target\" = $2 {which}",
            self.receipts(i).sql()
        );
        let params = [&[&*self.pipeline, &*self.places[i].label], more].concat();
        let Some(row) = self.db.query(&sql, &params)?.into_iter().next() else { return Ok(None) };
        let bad = || Error::fatal(format!("table {RECEIPTS} contains an unreadable receipt"));
        let row: Option<Vec<String>> = row.into_iter().collect();
        let Ok([run_id, chunk, last, rows, state]) = <[String; 5]>::try_from(row.ok_or_else(bad)?)
        else {
            return Err(bad());
        };
        Ok(Some(CommitReceipt {
            run_id,
            chunk: chunk.parse().map_err(|_| bad())?,
            last: ["1", "t", "true"].contains(&&*last.to_lowercase()),
            rows: rows.parse().map_err(|_| bad())?,
            state: serde_json::from_str(&state).map_err(|_| bad())?,
        }))
    }

    fn last_receipt(&mut self, i: usize) -> Result<Option<CommitReceipt>> {
        self.receipt(i, "ORDER BY \"seq\" DESC LIMIT 1", &[])
    }

    /// Fails if this chunk already has one: the primary key is the last line against a double load.
    fn write_receipt(&mut self, i: usize, r: &CommitReceipt) -> Result<()> {
        let table = self.receipts(i).sql();
        let sql = format!(
            "INSERT INTO {table} (\"pipeline\", \"target\", \"run_id\", \"state\", \"chunk\", \
             \"last\", \"rows\", \"seq\", \"committed_at\") VALUES ($1, $2, $3, $4, {}, {}, {}, \
             (SELECT coalesce(max(\"seq\"), 0) + 1 FROM {table} \
             WHERE \"pipeline\" = $1 AND \"target\" = $2), CURRENT_TIMESTAMP)",
            r.chunk, r.last, r.rows
        );
        let state = r.state.to_string();
        let params = [&self.pipeline, &self.places[i].label, &r.run_id, &state];
        self.db.execute(&sql, &params.map(|p| p.as_str()))?;
        self.forget(&table, i, &r.run_id)
    }

    /// Only the newest receipt is ever continued from, and states can be large. Of the others, a
    /// run may still ask whether they are there, and a replace needs all of its own at the end.
    fn forget(&mut self, table: &str, i: usize, run_id: &str) -> Result<()> {
        let ours = "\"pipeline\" = $1 AND \"target\" = $2";
        let newest = format!("(SELECT max(\"seq\") FROM {table} WHERE {ours})");
        let params = [&*self.pipeline.clone(), &*self.places[i].label.clone()];
        let sql = format!(
            "UPDATE {table} SET \"state\" = 'null' \
             WHERE {ours} AND \"seq\" < {newest} AND \"state\" <> 'null'"
        );
        self.db.execute(&sql, &params)?;
        let old = format!("{ours} AND \"seq\" <= {newest} - {KEPT} AND \"run_id\" <> $3");
        let params = [params[0], params[1], run_id];
        self.db.execute(&format!("DELETE FROM {table} WHERE {old}"), &params)
    }

    /// Numbers from a query with one row.
    fn numbers(&mut self, columns: &[String], from: &str, params: &[&str]) -> Result<Vec<u64>> {
        let text = self.db.type_name(&ColumnType::Text);
        let columns: Vec<_> = columns.iter().map(|c| format!("CAST({c} AS {text})")).collect();
        let sql = format!("SELECT {} FROM {from}", columns.join(", "));
        let row = self.db.query(&sql, params)?.into_iter().next().unwrap_or_default();
        let numbers: Option<Vec<u64>> = row.into_iter().map(|v| v?.parse().ok()).collect();
        numbers
            .filter(|n| n.len() == columns.len())
            .ok_or_else(|| Error::fatal(format!("the database did not answer with numbers: {sql}")))
    }

    fn count(&mut self, table: &Table) -> Result<u64> {
        Ok(self.numbers(&["count(*)".into()], &table.sql(), &[])?[0])
    }
}

// Staging.
impl<D: Dialect> Inner<D> {
    fn load(&self, stream: usize) -> Result<StreamLoad> {
        self.loads.get(stream).cloned().ok_or_else(|| Error::fatal("target is not prepared"))
    }

    fn staging(&self, i: usize, what: &str) -> Table {
        let run = hash(&self.run_id) as u32;
        let place = &self.places[i];
        place.table.sibling(format!("{}{run:08x}_{what}", place.prefix))
    }

    /// Where a replace collects its chunks until the last one.
    fn collected(&self, i: usize) -> Table {
        self.staging(i, "all")
    }

    fn clear_dead_staging(&mut self, i: usize) -> Result<()> {
        let unfinished = self.last_receipt(i)?.is_some_and(|r| r.run_id == self.run_id && !r.last);
        let keep = unfinished.then(|| self.collected(i));
        let prefix = self.places[i].prefix.clone();
        for table in self.db.tables(&self.places[i].table.sibling(&prefix))? {
            // Checked again because `_` is a wildcard in LIKE.
            if table.name.starts_with(&prefix) && Some(&table) != keep.as_ref() {
                self.db.drop_table(&table)?;
            }
        }
        Ok(())
    }

    fn stage(&self, i: usize, chunk: u32, load: &StreamLoad) -> Result<Stage> {
        let mut schema = load.lane_schema()?;
        if load.mode == WriteMode::Merge {
            schema.fields.push(Field::new(POSITION, ColumnType::Int64, false));
        }
        Ok(Stage {
            table: self.staging(i, &chunk.to_string()),
            target: self.places[i].table.clone(),
            batches: convert::to_arrow(&schema),
            schema,
            durable: load.mode == WriteMode::Replace,
            direct: false,
        })
    }

    fn goes_direct(&self, load: &StreamLoad) -> bool {
        let simple = load.mode == WriteMode::Append && load.alter.is_empty() && !load.errors;
        // Rejected rows come after these, and wait in a table made before.
        simple && self.loads.iter().filter(|l| !l.errors).count() == 1 && self.db.direct(load)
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
                let opened = self.db.begin().and_then(|()| self.fit_target(0, load));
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

// The commit transaction.
impl<D: Dialect> Inner<D> {
    fn apply(&mut self, spec: &CommitSpec) -> Result<()> {
        let first = match self.direct {
            None => {
                self.db.begin()?;
                0
            }
            Some(chunk) if chunk == spec.chunk => {
                let table = self.places[0].table.clone();
                same_count(self.db.finish_direct(&table)?, spec.streams[0].staged_rows)?;
                self.write_receipt(0, &spec.receipts(&self.run_id)[0])?;
                1
            }
            Some(chunk) => {
                return Err(Error::fatal(format!("chunk {chunk} must be committed first")))
            }
        };
        for i in first..self.places.len() {
            let load = self.load(i)?;
            self.apply_one(i, &load, spec)
                .map_err(|e| e.context(format!("table {}", self.places[i].label)))?;
        }
        for (i, receipt) in spec.receipts(&self.run_id).iter().enumerate().skip(first) {
            self.write_receipt(i, receipt)?;
        }
        Ok(())
    }

    fn apply_one(&mut self, i: usize, load: &StreamLoad, spec: &CommitSpec) -> Result<()> {
        let stage = match self.stages.get(&(spec.chunk, i as u32)) {
            Some(stage) => stage.clone(),
            None => {
                // No lane wrote anything, but a replace must still empty the target.
                let stage = self.stage(i, spec.chunk, load)?;
                self.db.create_stage(&stage)?;
                stage
            }
        };
        let rows = spec.streams[i].staged_rows;
        self.check_staged(&stage, load, rows)?;
        match load.mode {
            WriteMode::Append => {
                let (target, _) = self.fit_target(i, load)?;
                let from = (&stage.table, &stage.schema);
                let apply = self.assign(from, (&self.places[i].table, &target), load);
                self.db.append(&apply)?;
            }
            WriteMode::Merge => {
                let (target, fresh) = self.fit_target(i, load)?;
                let from = (&stage.table, &load.schema);
                let mut apply = self.assign(from, (&self.places[i].table, &target), load);
                apply.fresh = fresh;
                self.db.merge(&apply)?;
                if fresh && self.db.adds_key_later() {
                    self.db.add_key(&apply.target, &load.key)?;
                }
            }
            WriteMode::Replace if spec.chunk == 0 && spec.last => {
                return self.publish(i, load, &stage.table, &stage.schema);
            }
            WriteMode::Replace => return self.collect(i, load, &stage, spec, rows),
        }
        self.db.drop_table(&stage.table)
    }

    fn check_staged(&mut self, stage: &Stage, load: &StreamLoad, rows: u64) -> Result<()> {
        // A merge also needs to know about its keys.
        if load.mode != WriteMode::Merge {
            if let Some(staged) = self.db.staged(stage)? {
                return same_count(staged, rows);
            }
        }
        // `count(column)` leaves out nulls, so one scan answers both questions. The writers refused
        // nulls already, but a database may store other values as null: SQLite does that to NaN.
        let mut columns = vec!["count(*)".to_string()];
        if load.mode == WriteMode::Merge {
            columns.extend(load.key.iter().map(|k| format!("count({})", quote(k))));
        }
        let counts = self.numbers(&columns, &stage.table.sql(), &[])?;
        same_count(counts[0], rows)?;
        match load.key.iter().zip(&counts[1..]).find(|(_, n)| **n != rows) {
            Some((key, _)) => Err(null_key(key)),
            None => Ok(()),
        }
    }

    /// Creates or alters the target so the load fits. Returns its schema, and whether it is new.
    fn fit_target(&mut self, i: usize, load: &StreamLoad) -> Result<(Schema, bool)> {
        let table = self.places[i].table.clone();
        let is_history = load.changes && load.mode == WriteMode::Append;
        let want = if is_history { load.lane_schema()? } else { load.schema.clone() };
        let Some(now) = self.db.describe(&table)? else {
            // Only a merge guarantees that keys are unique.
            let now = load.mode == WriteMode::Merge && !self.db.adds_key_later();
            let key = if now { &load.key[..] } else { &[] };
            self.db.create_table(&table, &want, key)?;
            return Ok((want, true));
        };
        check_history(load, &now, &self.places[i].label)?;
        let (changes, after) = fit(&want, &now, &load.alter)?;
        if !changes.is_empty() {
            self.db.alter(&table, &now, &after, &changes)?;
        }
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
        let cursor = cursor.map(|f| self.db.sort_key(&quote(&f.name), &f.ty));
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
        rows: u64,
    ) -> Result<()> {
        let all = self.collected(i);
        if spec.chunk == 0 {
            return self.db.rename(&stage.table, &all);
        }
        // If another run took the lock in between, the earlier chunks are gone.
        let from = format!(
            "{} WHERE \"pipeline\" = $1 AND \"target\" = $2 AND \"run_id\" = $3 AND \"chunk\" < {}",
            self.receipts(i).sql(),
            spec.chunk
        );
        let columns = ["count(*)".into(), "coalesce(sum(\"rows\"), 0)".into()];
        let params = [self.pipeline.clone(), self.places[i].label.clone(), self.run_id.clone()];
        let earlier = self.numbers(&columns, &from, &params.each_ref().map(|p| p.as_str()))?;
        let now = self.db.describe(&all)?;
        let (Some(now), true) = (now, earlier[0] == u64::from(spec.chunk)) else {
            let why = "earlier chunks of this replace are missing; start it again";
            return Err(Error::fatal(why));
        };
        // These rows are not visible yet, so the table may follow the load freely.
        let needed = load.schema.changes_for(&now)?;
        let (changes, schema) = fit(&load.schema, &now, &needed)?;
        if !changes.is_empty() {
            self.db.alter(&all, &now, &schema, &changes)?;
        }
        let apply = self.assign((&stage.table, &stage.schema), (&all, &schema), load);
        self.db.append(&apply)?;
        self.db.drop_table(&stage.table)?;
        if spec.last {
            same_count(self.count(&all)?, earlier[1] + rows)?;
            self.publish(i, load, &all, &schema)?;
        }
        Ok(())
    }

    /// Makes `from` the new contents of the target.
    fn publish(
        &mut self,
        i: usize,
        load: &StreamLoad,
        from: &Table,
        schema: &Schema,
    ) -> Result<()> {
        let table = self.places[i].table.clone();
        let Some(now) = self.db.describe(&table)? else {
            return self.db.swap(from, &table);
        };
        check_history(load, &now, &self.places[i].label)?;
        let (changes, after) = fit(schema, &now, &load.alter)?;
        if same_columns(schema, &after) && self.db.can_swap(&table)? {
            return swap(&mut self.db, from, &table);
        }
        self.db.clear(&table)?;
        if !changes.is_empty() {
            self.db.alter(&table, &now, &after, &changes)?;
        }
        let apply = self.assign((from, schema), (&table, &after), load);
        self.db.append(&apply)?;
        self.db.drop_table(from)
    }
}

/// Puts `new` in the place of `target`. Its columns that allowed null keep allowing it, whatever this
/// load holds.
pub fn swap(db: &mut impl Dialect, new: &Table, target: &Table) -> Result<()> {
    if let (Some(now), Some(old)) = (db.describe(new)?, db.describe(target)?) {
        let mut after = now.clone();
        let mut changes = vec![];
        for f in after.fields.iter_mut().filter(|f| !f.nullable) {
            if column(&old, &f.name).is_some_and(|c| c.nullable) {
                f.nullable = true;
                changes.push(SchemaChange::AllowNull { column: f.name.clone() });
            }
        }
        if !changes.is_empty() {
            db.alter(new, &now, &after, &changes)?;
        }
    }
    db.swap(new, target)
}

fn fold(db: &impl Dialect, name: &str) -> String {
    if db.ignores_case() {
        name.to_lowercase()
    } else {
        name.into()
    }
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
        let name = fold(db, &f.name);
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
fn check_history(load: &StreamLoad, now: &Schema, label: &str) -> Result<()> {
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
fn fit(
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

/// Adds each row's position, and refuses null keys before a whole load is wasted on them.
struct Numbered {
    writer: Box<dyn StageWriter>,
    keys: Vec<usize>,
    next: i64,
    schema: SchemaRef,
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
