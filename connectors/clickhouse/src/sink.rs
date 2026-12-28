//! The sink. ClickHouse has no transactions and no row locks, so a commit is built
//! from pieces that are each atomic on their own, with a receipt that says what was
//! about to happen before it happens:
//!
//! - rows stage in a table nobody else reads, named after the target and the run;
//! - append moves the staging table's parts into the target (`MOVE PARTITION`), which
//!   is one metadata step: readers see the old rows or the new ones, never some;
//! - replace and merge build the whole new table beside the target and `EXCHANGE`
//!   the two, again one step. Merge therefore costs a copy of the table, and in
//!   return is exact, where mutations would be neither atomic nor immediate;
//! - before the step, a `prepared` receipt is written; after it, a `committed` one.
//!   If the process dies between them, the next lock can tell whether the step
//!   happened — the staging table is empty, or the target carries the commit's token
//!   in its comment — and finishes the receipt instead of loading the rows twice.
//!
//! The lock is a lease: a row in `_elver_locks`, refreshed every second and dead
//! after four. The earliest live claim wins. It is best effort in the way any lease
//! is: a process paused longer than the lease can lose it, so commits also check
//! their staged counts and receipts before applying.

use crate::catalog::{self, Relation};
use crate::client::{literal, Client};
use crate::settings::Settings;
use crate::types;
use elver_sdk::arrow::ipc::writer::StreamWriter;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{
    CommitReceipt, CommitSpec, Error, ErrorClass, Field, Result, Schema, SchemaChange, Slot,
    StreamId, StreamLoad, TargetStatus, WriteMode, DELETED, SEQUENCE,
};
use elver_sdk::sql::{hash, list, quote, Table};
use elver_sdk::{ByStream, Cancel, Sink, StageWriter, Target};
use serde_json::Value;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const RECEIPTS: &str = "_etl_commits";
const LOCKS: &str = "_elver_locks";
/// Seconds a lease lives without a heartbeat. The crash tests retry a lock for ten.
const LEASE: u64 = 4;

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
        let mut client = Client::new(self.settings.clone());
        let token = token();
        let mut targets: Vec<TargetState> = streams
            .iter()
            .map(|id| {
                let database =
                    id.namespace.clone().unwrap_or_else(|| self.settings.database().into());
                Ok(TargetState {
                    table: Table { namespace: Some(database), name: id.name.clone() },
                    options: self.options.of(id)?.clone(),
                    load: None,
                    stage_chunk: None,
                })
            })
            .collect::<Result<_>>()?;
        // Always in the same order, so two runs cannot deadlock each other.
        let mut order: Vec<usize> = (0..targets.len()).collect();
        order.sort_by(|a, b| targets[*a].table.cmp(&targets[*b].table));
        for &i in &order {
            let target = &targets[i];
            let database = target.table.namespace.as_deref().unwrap_or_default();
            client
                .execute(cancel, &format!("CREATE DATABASE IF NOT EXISTS {}", quote(database)))?;
            ensure_tables(&mut client, cancel, database)?;
        }
        let mut claimed = vec![];
        for &i in &order {
            match acquire(&mut client, cancel, &targets[i], &token) {
                Ok(at) => claimed.push((i, at)),
                Err(e) => {
                    release(&mut client, &targets, &token);
                    return Err(e);
                }
            }
        }
        let heartbeat = Heartbeat::start(self.settings.clone(), &targets, &claimed, &token);
        let mut inner = Inner {
            client,
            settings: self.settings.clone(),
            pipeline: pipeline.into(),
            run_id: run_id.into(),
            token: token.clone(),
            targets: std::mem::take(&mut targets),
        };
        // Finish or clear whatever a crashed run left, now that nobody else can.
        let cleaned = (0..inner.targets.len()).try_for_each(|i| inner.reconcile(i, cancel));
        if let Err(e) = cleaned {
            drop(heartbeat);
            let targets = std::mem::take(&mut inner.targets);
            release(&mut inner.client, &targets, &token);
            return Err(e);
        }
        Ok(Box::new(Locked { inner: Mutex::new(inner), heartbeat: Mutex::new(Some(heartbeat)) }))
    }
}

struct TargetState {
    table: Table,
    options: Options,
    load: Option<StreamLoad>,
    /// The chunk the staging table currently holds, for append and merge.
    stage_chunk: Option<u32>,
}

impl TargetState {
    fn database(&self) -> &str {
        self.table.namespace.as_deref().unwrap_or_default()
    }

    /// Receipts and staging are scoped by this, which no two targets share.
    fn key(&self) -> String {
        format!("{}:{}:{}", self.database().len(), self.database(), self.table.name)
    }

    fn stage_prefix(&self) -> String {
        format!("_elver_stage_{:016x}_", hash(&self.key()))
    }

    fn stage(&self, run_id: &str, chunk: Option<u32>) -> Table {
        let run = format!("{:016x}", hash(run_id));
        let name = match chunk {
            Some(chunk) => format!("{}{run}_{chunk}", self.stage_prefix()),
            None => format!("{}{run}", self.stage_prefix()),
        };
        self.table.sibling(name)
    }
}

struct Inner {
    client: Client,
    settings: Settings,
    pipeline: String,
    run_id: String,
    token: String,
    targets: Vec<TargetState>,
}

struct Locked {
    inner: Mutex<Inner>,
    heartbeat: Mutex<Option<Heartbeat>>,
}

impl Drop for Locked {
    fn drop(&mut self) {
        if let Ok(mut heartbeat) = self.heartbeat.lock() {
            drop(heartbeat.take());
        }
        if let Ok(mut inner) = self.inner.lock() {
            let token = inner.token.clone();
            let targets = std::mem::take(&mut inner.targets);
            release(&mut inner.client, &targets, &token);
        }
    }
}

impl Target for Locked {
    fn status(&self) -> Result<Vec<TargetStatus>> {
        let mut inner = self.inner.lock().expect("not poisoned");
        let cancel = Cancel::default();
        (0..inner.targets.len())
            .map(|i| {
                let relation = inner.relation(i, &cancel)?;
                let schema = relation.as_ref().map(|r| {
                    let mut schema = r.writable_schema();
                    schema.fields.retain(|f| f.name != DELETED && f.name != SEQUENCE);
                    schema
                });
                let last_commit = inner.last_commit(i, &cancel)?;
                Ok(TargetStatus { schema, last_commit })
            })
            .collect()
    }

    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>> {
        let mut inner = self.inner.lock().expect("not poisoned");
        let cancel = Cancel::default();
        let found = (0..inner.targets.len())
            .map(|i| inner.lookup(i, run_id, chunk, &cancel))
            .collect::<Result<Vec<_>>>()?;
        // Either every target has the receipt, or the chunk was never committed.
        if found.iter().all(Option::is_some) {
            Ok(found)
        } else {
            Ok(vec![None; found.len()])
        }
    }

    fn prepare(
        &self,
        streams: &[StreamLoad],
        _schemas: &[elver_sdk::arrow::datatypes::SchemaRef],
    ) -> Result<()> {
        let mut inner = self.inner.lock().expect("not poisoned");
        let cancel = Cancel::default();
        for (i, load) in streams.iter().enumerate() {
            inner.prepare(i, load.clone(), &cancel)?;
        }
        Ok(())
    }

    fn writer(&self, slot: Slot, cancel: &Cancel) -> Result<Box<dyn StageWriter>> {
        let mut inner = self.inner.lock().expect("not poisoned");
        inner.writer(slot, cancel)
    }

    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>> {
        let mut inner = self.inner.lock().expect("not poisoned");
        let cancel = Cancel::default();
        inner.commit(spec, &cancel)
    }

    fn abort(&self) {
        if let Ok(mut inner) = self.inner.lock() {
            let cancel = Cancel::default();
            for i in 0..inner.targets.len() {
                let _ = inner.drop_stages(i, &cancel, false);
            }
        }
    }
}

impl Inner {
    fn relation(&mut self, i: usize, cancel: &Cancel) -> Result<Option<Relation>> {
        let target = &self.targets[i];
        catalog::relation(&mut self.client, cancel, target.database(), &target.table.name)
    }

    fn receipts_table(&self, i: usize) -> Table {
        self.targets[i].table.sibling(RECEIPTS)
    }

    /// The newest receipt row for one chunk, prepared or committed.
    fn receipt_row(
        &mut self,
        i: usize,
        run_id: &str,
        chunk: u32,
        cancel: &Cancel,
    ) -> Result<Option<ReceiptRow>> {
        let sql = format!(
            "SELECT status, token, last, rows, state, seq FROM {} \
             WHERE pipeline = {} AND target = {} AND run_id = {} AND chunk = {chunk} \
             ORDER BY seq DESC LIMIT 1",
            self.receipts_table(i).sql(),
            literal(&self.pipeline),
            literal(&self.targets[i].key()),
            literal(run_id),
        );
        let rows = self.client.query(cancel, &sql)?;
        Ok(rows.into_iter().next().map(|row| {
            let cell = |n: usize| row.get(n).cloned().flatten().unwrap_or_default();
            ReceiptRow {
                status: cell(0),
                token: cell(1),
                receipt: CommitReceipt {
                    run_id: run_id.into(),
                    chunk,
                    last: cell(2) == "1",
                    rows: cell(3).parse().unwrap_or(0),
                    state: serde_json::from_str(&cell(4)).unwrap_or(Value::Null),
                },
                seq: cell(5).parse().unwrap_or(0),
            }
        }))
    }

    fn last_commit(&mut self, i: usize, cancel: &Cancel) -> Result<Option<CommitReceipt>> {
        let sql = format!(
            "SELECT run_id, chunk, last, rows, state FROM {} \
             WHERE pipeline = {} AND target = {} AND status = 'committed' \
             ORDER BY seq DESC LIMIT 1",
            self.receipts_table(i).sql(),
            literal(&self.pipeline),
            literal(&self.targets[i].key()),
        );
        let rows = self.client.query(cancel, &sql)?;
        Ok(rows.into_iter().next().map(|row| {
            let cell = |n: usize| row.get(n).cloned().flatten().unwrap_or_default();
            CommitReceipt {
                run_id: cell(0),
                chunk: cell(1).parse().unwrap_or(0),
                last: cell(2) == "1",
                rows: cell(3).parse().unwrap_or(0),
                state: serde_json::from_str(&cell(4)).unwrap_or(Value::Null),
            }
        }))
    }

    fn lookup(
        &mut self,
        i: usize,
        run_id: &str,
        chunk: u32,
        cancel: &Cancel,
    ) -> Result<Option<CommitReceipt>> {
        let Some(row) = self.receipt_row(i, run_id, chunk, cancel)? else {
            return Ok(None);
        };
        if row.status == "committed" {
            return Ok(Some(row.receipt));
        }
        if row.status != "prepared" {
            return Ok(None);
        }
        // Prepared but not confirmed: did the step happen before the crash?
        if self.applied(i, run_id, chunk, &row, cancel)? {
            self.write_receipt(i, &row.receipt, "committed", &row.token, cancel)?;
            return Ok(Some(row.receipt));
        }
        // It did not, and the staging is about to be cleared or restaged, after
        // which nobody could tell. Say so, so a later lookup cannot mistake
        // missing staging for a commit that happened.
        self.write_receipt(i, &row.receipt, "aborted", &row.token, cancel)?;
        Ok(None)
    }

    /// Whether a prepared commit's step is visible in the target, finishing it
    /// first if the crash came between building the new table and exchanging it.
    fn applied(
        &mut self,
        i: usize,
        run_id: &str,
        chunk: u32,
        row: &ReceiptRow,
        cancel: &Cancel,
    ) -> Result<bool> {
        let mode = row.token.split(':').next().unwrap_or_default();
        if let Some(relation) = self.relation(i, cancel)? {
            if relation.comment == format!("elver:{}", row.token) {
                return Ok(true);
            }
        }
        // Append and replace move the staging parts out; an empty or missing
        // staging table after a prepared receipt means they were moved. The
        // receipt is written only after the staged count was checked, so the
        // rows were there.
        let stage = self.targets[i].stage(run_id, Some(chunk));
        let staged = match catalog::relation(
            &mut self.client,
            cancel,
            stage.namespace.as_deref().unwrap_or_default(),
            &stage.name,
        )? {
            Some(_) => {
                self.client.count(cancel, &format!("SELECT count() FROM {}", stage.sql()))?
            }
            None => 0,
        };
        match mode {
            "a" => Ok(staged == 0),
            "r" if !row.receipt.last => Ok(staged == 0),
            "r" => {
                if staged > 0 {
                    return Ok(false);
                }
                // The last chunk was collected but not exchanged. Finish it.
                let collected = self.targets[i].stage(run_id, None);
                let exists = catalog::relation(
                    &mut self.client,
                    cancel,
                    collected.namespace.as_deref().unwrap_or_default(),
                    &collected.name,
                )?
                .is_some();
                if !exists {
                    return Ok(true);
                }
                self.mark(&collected, &row.token, cancel)?;
                self.exchange(i, &collected, cancel)?;
                Ok(true)
            }
            "m" => {
                let merged = self.merged_table(i, &row.token);
                let built = catalog::relation(
                    &mut self.client,
                    cancel,
                    merged.namespace.as_deref().unwrap_or_default(),
                    &merged.name,
                )?;
                match built {
                    Some(relation) if relation.comment == format!("elver:{}", row.token) => {
                        self.exchange(i, &merged, cancel)?;
                        let _ = self
                            .client
                            .execute(cancel, &format!("DROP TABLE IF EXISTS {}", stage.sql()));
                        Ok(true)
                    }
                    _ => Ok(false),
                }
            }
            _ => Ok(false),
        }
    }

    fn merged_table(&self, i: usize, token: &str) -> Table {
        let hex = token.split(':').nth(1).unwrap_or(token);
        self.targets[i].table.sibling(format!(
            "{}merged_{}",
            self.targets[i].stage_prefix(),
            &hex[..16.min(hex.len())]
        ))
    }

    /// Exchanges a built table with the target, or renames it into place, and
    /// drops the old table.
    fn exchange(&mut self, i: usize, fresh: &Table, cancel: &Cancel) -> Result<()> {
        let target = self.targets[i].table.clone();
        match self.relation(i, cancel)? {
            Some(_) => {
                self.client.execute(
                    cancel,
                    &format!("EXCHANGE TABLES {} AND {}", fresh.sql(), target.sql()),
                )?;
                self.client.execute(cancel, &format!("DROP TABLE IF EXISTS {}", fresh.sql()))
            }
            None => self
                .client
                .execute(cancel, &format!("RENAME TABLE {} TO {}", fresh.sql(), target.sql())),
        }
    }

    /// At lock time: finish prepared commits that happened, and drop staging left
    /// by crashed runs. A chunked replace of this very run keeps its staging table,
    /// because its earlier chunks are committed into it.
    fn reconcile(&mut self, i: usize, cancel: &Cancel) -> Result<()> {
        let sql = format!(
            "SELECT run_id, chunk FROM {} WHERE pipeline = {} AND target = {} \
             AND status = 'prepared' GROUP BY run_id, chunk",
            self.receipts_table(i).sql(),
            literal(&self.pipeline),
            literal(&self.targets[i].key()),
        );
        for row in self.client.query(cancel, &sql)? {
            let run_id = row.first().cloned().flatten().unwrap_or_default();
            let chunk: u32 = row.get(1).cloned().flatten().unwrap_or_default().parse().unwrap_or(0);
            let _ = self.lookup(i, &run_id, chunk, cancel)?;
        }
        self.drop_stages(i, cancel, true)
    }

    fn drop_stages(&mut self, i: usize, cancel: &Cancel, keep_replace: bool) -> Result<()> {
        let run_id = self.run_id.clone();
        let keep = if keep_replace {
            let stage = self.targets[i].stage(&run_id, None);
            let receipts = self.chunk_receipts(i, &run_id, cancel)?;
            (!receipts.is_empty()).then_some(stage.name)
        } else {
            None
        };
        let target = &self.targets[i];
        let sql = format!(
            "SELECT name FROM system.tables WHERE database = {} AND startsWith(name, {})",
            literal(target.database()),
            literal(&target.stage_prefix()),
        );
        let table = target.table.clone();
        for row in self.client.query(cancel, &sql)? {
            let Some(name) = row.into_iter().next().flatten() else { continue };
            if keep.as_deref() == Some(&name) {
                continue;
            }
            let stage = table.sibling(name);
            self.client.execute(cancel, &format!("DROP TABLE IF EXISTS {}", stage.sql()))?;
        }
        Ok(())
    }

    /// Committed chunk receipts of one run, oldest first.
    fn chunk_receipts(
        &mut self,
        i: usize,
        run_id: &str,
        cancel: &Cancel,
    ) -> Result<Vec<CommitReceipt>> {
        let sql = format!(
            "SELECT chunk, last, rows, state FROM {} \
             WHERE pipeline = {} AND target = {} AND run_id = {} AND status = 'committed' \
             ORDER BY chunk",
            self.receipts_table(i).sql(),
            literal(&self.pipeline),
            literal(&self.targets[i].key()),
            literal(run_id),
        );
        let rows = self.client.query(cancel, &sql)?;
        // The newest row of a chunk wins; chunks are few.
        let mut by_chunk: std::collections::BTreeMap<u32, CommitReceipt> = Default::default();
        for row in rows {
            let cell = |n: usize| row.get(n).cloned().flatten().unwrap_or_default();
            let chunk: u32 = cell(0).parse().unwrap_or(0);
            by_chunk.insert(
                chunk,
                CommitReceipt {
                    run_id: run_id.into(),
                    chunk,
                    last: cell(1) == "1",
                    rows: cell(2).parse().unwrap_or(0),
                    state: serde_json::from_str(&cell(3)).unwrap_or(Value::Null),
                },
            );
        }
        Ok(by_chunk.into_values().collect())
    }

    fn prepare(&mut self, i: usize, load: StreamLoad, cancel: &Cancel) -> Result<()> {
        if let Some(relation) = self.relation(i, cancel)? {
            refuse_engine(&relation)?;
        }
        let mode = load.mode;
        if self.targets[i].load.as_ref().map(|l| l.mode) != Some(mode) {
            self.targets[i].stage_chunk = None;
        }
        self.targets[i].load = Some(load);
        if mode == WriteMode::Replace {
            // The staging table is the new table. One from a crashed attempt at
            // this run is kept only if chunks of it already committed.
            let stage = self.targets[i].stage(&self.run_id, None);
            let exists = catalog::relation(
                &mut self.client,
                cancel,
                stage.namespace.as_deref().unwrap_or_default(),
                &stage.name,
            )?
            .is_some();
            let run_id = self.run_id.clone();
            let committed = self.chunk_receipts(i, &run_id, cancel)?;
            if exists && committed.is_empty() {
                self.client.execute(cancel, &format!("DROP TABLE IF EXISTS {}", stage.sql()))?;
            }
            if !exists || committed.is_empty() {
                let load = self.targets[i].load.clone().expect("just set");
                let relation = self.relation(i, cancel)?;
                let order = order_by(&self.targets[i], &load.schema, &load.key, relation.as_ref());
                let partition =
                    relation.as_ref().map(|r| r.partition_key.clone()).filter(|p| !p.is_empty());
                let engine = engine_of(&self.targets[i], relation.as_ref());
                create_table(
                    &mut self.client,
                    cancel,
                    &stage,
                    &load.schema,
                    &engine,
                    &order,
                    partition.as_deref(),
                )?;
            }
        }
        Ok(())
    }

    fn writer(&mut self, slot: Slot, cancel: &Cancel) -> Result<Box<dyn StageWriter>> {
        let i = slot.stream as usize;
        let load =
            self.targets[i].load.clone().ok_or_else(|| Error::fatal("a writer before prepare"))?;
        let stage = self.targets[i].stage(&self.run_id, Some(slot.chunk));
        if self.targets[i].stage_chunk != Some(slot.chunk) {
            self.create_stage(i, &load, &stage, cancel)?;
            self.targets[i].stage_chunk = Some(slot.chunk);
        }
        Ok(Box::new(Writer {
            client: Client::new(self.settings.clone()),
            stage,
            schema: load.lane_schema()?,
            merge: load.mode == WriteMode::Merge,
            position: i64::from(slot.partition) << 40,
            rows: 0,
        }))
    }

    /// The staging table for an append or a merge chunk.
    fn create_stage(
        &mut self,
        i: usize,
        load: &StreamLoad,
        stage: &Table,
        cancel: &Cancel,
    ) -> Result<()> {
        self.client.execute(cancel, &format!("DROP TABLE IF EXISTS {}", stage.sql()))?;
        let relation = self.relation(i, cancel)?;
        let (schema, order, partition, engine) = match load.mode {
            WriteMode::Replace => {
                let order = order_by(&self.targets[i], &load.schema, &load.key, relation.as_ref());
                let partition =
                    relation.as_ref().map(|r| r.partition_key.clone()).filter(|p| !p.is_empty());
                let engine = engine_of(&self.targets[i], relation.as_ref());
                (load.schema.clone(), order, partition, engine)
            }
            WriteMode::Merge => {
                let mut schema = load.lane_schema()?;
                schema.fields.push(Field::new(
                    "_elver_pos",
                    elver_sdk::protocol::ColumnType::Int64,
                    false,
                ));
                (schema, "tuple()".to_string(), None, "MergeTree".to_string())
            }
            _ => {
                // Append staging has the target's whole schema after the alter, so
                // its parts can move into the target as they are.
                let schema = match &relation {
                    Some(relation) => after_alter(&relation.writable_schema(), load),
                    None => load.lane_schema()?,
                };
                let order = order_by(&self.targets[i], &schema, &load.key, relation.as_ref());
                let partition =
                    relation.as_ref().map(|r| r.partition_key.clone()).filter(|p| !p.is_empty());
                let engine = engine_of(&self.targets[i], relation.as_ref());
                (schema, order, partition, engine)
            }
        };
        create_table(
            &mut self.client,
            cancel,
            stage,
            &schema,
            &engine,
            &order,
            partition.as_deref(),
        )
    }

    fn commit(&mut self, spec: &CommitSpec, cancel: &Cancel) -> Result<Vec<CommitReceipt>> {
        let receipts = spec.receipts(&self.run_id);
        // Check every staged count before anything becomes visible.
        for (i, stream) in spec.streams.iter().enumerate() {
            let load = self.load(i)?;
            let staged = self.staged_rows(i, &load, spec.chunk, cancel)?;
            if staged != stream.staged_rows {
                return Err(Error::new(
                    ErrorClass::BadData,
                    format!(
                        "target {}: {} rows were staged, but the commit says {}",
                        self.targets[i].table.label(),
                        staged,
                        stream.staged_rows
                    ),
                ));
            }
            if load.mode == WriteMode::Merge {
                self.check_keys(i, &load, spec.chunk, cancel)?;
            }
        }
        // ClickHouse cannot commit several tables in one step (a declared limit),
        // so each target is applied and receipted in turn.
        for (i, receipt) in receipts.iter().enumerate() {
            let load = self.load(i)?;
            let token = format!(
                "{}:{}",
                match load.mode {
                    WriteMode::Append => "a",
                    WriteMode::Replace => "r",
                    WriteMode::Merge => "m",
                },
                token()
            );
            self.write_receipt(i, receipt, "prepared", &token, cancel)?;
            let applied = self.apply(i, &load, spec, &token, cancel);
            if let Err(e) = applied {
                return Err(match e.class {
                    ErrorClass::Transient => Error::new(
                        ErrorClass::CommitUnknown,
                        format!(
                            "the commit of {} may or may not have happened: {}",
                            self.targets[i].table.label(),
                            e.message
                        ),
                    ),
                    _ => e,
                });
            }
            self.write_receipt(i, receipt, "committed", &token, cancel)
                .map_err(|e| Error::new(ErrorClass::CommitUnknown, e.message))?;
            self.prune(i, cancel);
        }
        Ok(receipts)
    }

    fn load(&self, i: usize) -> Result<StreamLoad> {
        self.targets[i].load.clone().ok_or_else(|| Error::fatal("a commit before prepare"))
    }

    fn staged_rows(
        &mut self,
        i: usize,
        load: &StreamLoad,
        chunk: u32,
        cancel: &Cancel,
    ) -> Result<u64> {
        let stage = self.targets[i].stage(&self.run_id, Some(chunk));
        let exists = catalog::relation(
            &mut self.client,
            cancel,
            stage.namespace.as_deref().unwrap_or_default(),
            &stage.name,
        )?
        .is_some();
        if !exists {
            // No writer ever ran: no rows.
            self.create_stage(i, load, &stage, cancel)?;
            self.targets[i].stage_chunk = Some(chunk);
            return Ok(0);
        }
        self.client.count(cancel, &format!("SELECT count() FROM {}", stage.sql()))
    }

    fn check_keys(
        &mut self,
        i: usize,
        load: &StreamLoad,
        chunk: u32,
        cancel: &Cancel,
    ) -> Result<()> {
        let stage = self.targets[i].stage(&self.run_id, Some(chunk));
        for key in &load.key {
            let sql = format!("SELECT countIf({} IS NULL) FROM {}", quote(key), stage.sql());
            if self.client.count(cancel, &sql)? > 0 {
                return Err(Error::new(
                    ErrorClass::BadData,
                    format!("merge key column {key:?} has null values"),
                ));
            }
        }
        Ok(())
    }

    fn apply(
        &mut self,
        i: usize,
        load: &StreamLoad,
        spec: &CommitSpec,
        token: &str,
        cancel: &Cancel,
    ) -> Result<()> {
        match load.mode {
            WriteMode::Append => self.apply_append(i, load, spec.chunk, token, cancel),
            WriteMode::Replace => self.apply_replace(i, load, spec, token, cancel),
            WriteMode::Merge => self.apply_merge(i, load, spec.chunk, token, cancel),
        }
    }

    fn apply_append(
        &mut self,
        i: usize,
        load: &StreamLoad,
        chunk: u32,
        token: &str,
        cancel: &Cancel,
    ) -> Result<()> {
        let stage = self.targets[i].stage(&self.run_id, Some(chunk));
        let target = self.targets[i].table.clone();
        let Some(relation) = self.relation(i, cancel)? else {
            // The staging table becomes the target.
            self.mark(&stage, token, cancel)?;
            self.client
                .execute(cancel, &format!("RENAME TABLE {} TO {}", stage.sql(), target.sql()))?;
            return Ok(());
        };
        refuse_engine(&relation)?;
        if !load.alter.is_empty() {
            self.rebuild(i, load, &relation, cancel)?;
        }
        self.move_parts(&stage, &target, cancel)?;
        self.client.execute(cancel, &format!("DROP TABLE IF EXISTS {}", stage.sql()))?;
        self.targets[i].stage_chunk = None;
        Ok(())
    }

    fn apply_replace(
        &mut self,
        i: usize,
        _load: &StreamLoad,
        spec: &CommitSpec,
        token: &str,
        cancel: &Cancel,
    ) -> Result<()> {
        let chunk_stage = self.targets[i].stage(&self.run_id, Some(spec.chunk));
        let collected = self.targets[i].stage(&self.run_id, None);
        self.move_parts(&chunk_stage, &collected, cancel)?;
        self.client.execute(cancel, &format!("DROP TABLE IF EXISTS {}", chunk_stage.sql()))?;
        self.targets[i].stage_chunk = None;
        if !spec.last {
            return Ok(());
        }
        if let Some(relation) = self.relation(i, cancel)? {
            refuse_engine(&relation)?;
        }
        self.mark(&collected, token, cancel)?;
        self.exchange(i, &collected, cancel)
    }

    /// Moves every partition of one staging table into another table.
    fn move_parts(&mut self, from: &Table, to: &Table, cancel: &Cancel) -> Result<()> {
        let database = from.namespace.as_deref().unwrap_or_default();
        let partitions = self.client.query(
            cancel,
            &format!(
                "SELECT DISTINCT partition FROM system.parts                  WHERE database = {} AND table = {} AND active",
                literal(database),
                literal(&from.name),
            ),
        )?;
        // Whether the destination is partitioned decides how a partition is named.
        let partitioned = catalog::relation(
            &mut self.client,
            cancel,
            to.namespace.as_deref().unwrap_or_default(),
            &to.name,
        )?
        .map(|r| !r.partition_key.is_empty())
        .unwrap_or(false);
        for row in partitions {
            let Some(partition) = row.into_iter().next().flatten() else { continue };
            let of = if partitioned { partition } else { "tuple()".to_string() };
            self.client.execute(
                cancel,
                &format!("ALTER TABLE {} MOVE PARTITION {of} TO TABLE {}", from.sql(), to.sql()),
            )?;
        }
        Ok(())
    }

    fn apply_merge(
        &mut self,
        i: usize,
        load: &StreamLoad,
        chunk: u32,
        token: &str,
        cancel: &Cancel,
    ) -> Result<()> {
        let stage = self.targets[i].stage(&self.run_id, Some(chunk));
        let relation = self.relation(i, cancel)?;
        if let Some(relation) = &relation {
            refuse_engine(relation)?;
        }
        let schema = match &relation {
            Some(relation) => after_alter(&relation.writable_schema(), load),
            None => load.schema.clone(),
        };
        let merged = self.merged_table(i, token);
        let order = order_by(&self.targets[i], &schema, &load.key, relation.as_ref());
        let partition =
            relation.as_ref().map(|r| r.partition_key.clone()).filter(|p| !p.is_empty());
        let engine = engine_of(&self.targets[i], relation.as_ref());
        create_table(
            &mut self.client,
            cancel,
            &merged,
            &schema,
            &engine,
            &order,
            partition.as_deref(),
        )?;
        let built = self.build_merged(load, &stage, &merged, &schema, relation.as_ref(), cancel);
        if let Err(e) = built {
            let _ = self.client.execute(cancel, &format!("DROP TABLE IF EXISTS {}", merged.sql()));
            return Err(e);
        }
        self.mark(&merged, token, cancel)?;
        self.exchange(i, &merged, cancel)?;
        self.client.execute(cancel, &format!("DROP TABLE IF EXISTS {}", stage.sql()))?;
        self.targets[i].stage_chunk = None;
        Ok(())
    }

    /// The merged table's rows: the target's rows the load does not touch, and the
    /// load's newest row per key, keeping target-only columns from the row replaced.
    fn build_merged(
        &mut self,
        load: &StreamLoad,
        stage: &Table,
        merged: &Table,
        schema: &Schema,
        relation: Option<&Relation>,
        cancel: &Cancel,
    ) -> Result<()> {
        let keys = list(&load.key);
        let newest = match (&load.dedup_cursor, load.changes) {
            (_, true) => format!("{} DESC, _elver_pos DESC", quote(SEQUENCE)),
            (Some(cursor), false) => format!("{} DESC NULLS LAST, _elver_pos DESC", quote(cursor)),
            (None, false) => "_elver_pos DESC".into(),
        };
        let deduped =
            format!("(SELECT * FROM {} ORDER BY {newest} LIMIT 1 BY {keys})", stage.sql());
        let columns = list(schema.fields.iter().map(|f| &f.name));
        let mut selects = vec![];
        if let Some(relation) = relation {
            let kept: Vec<String> = schema
                .fields
                .iter()
                .map(|field| match relation.columns.iter().find(|c| c.field.name == field.name) {
                    Some(old)
                        if old.field.ty == field.ty && old.field.nullable == field.nullable =>
                    {
                        quote(&field.name)
                    }
                    Some(_) => format!(
                        "CAST({} AS {}) AS {}",
                        quote(&field.name),
                        nullable_type(field),
                        quote(&field.name)
                    ),
                    None => {
                        format!("CAST(NULL AS {}) AS {}", nullable_type(field), quote(&field.name))
                    }
                })
                .collect();
            let untouched = load
                .key
                .iter()
                .map(|key| format!("{} IS NULL", quote(key)))
                .collect::<Vec<_>>()
                .join(" OR ");
            selects.push(format!(
                "SELECT {} FROM {} WHERE ({keys}) NOT IN (SELECT {keys} FROM {deduped}) \
                 OR {untouched}",
                kept.join(", "),
                relation.table.sql(),
            ));
        }
        let from_stage: Vec<String> = schema
            .fields
            .iter()
            .map(|field| {
                if load.schema.fields.iter().any(|f| f.name == field.name) {
                    format!("s.{} AS {}", quote(&field.name), quote(&field.name))
                } else if relation.is_some() {
                    format!("t.{} AS {}", quote(&field.name), quote(&field.name))
                } else {
                    format!("CAST(NULL AS {}) AS {}", nullable_type(field), quote(&field.name))
                }
            })
            .collect();
        let join = match relation {
            Some(relation) => {
                let on = load
                    .key
                    .iter()
                    .map(|key| format!("s.{0} = t.{0}", quote(key)))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                format!(" LEFT JOIN {} AS t ON {on}", relation.table.sql())
            }
            None => String::new(),
        };
        let alive =
            if load.changes { format!(" WHERE NOT s.{}", quote(DELETED)) } else { String::new() };
        selects.push(format!("SELECT {} FROM {deduped} AS s{join}{alive}", from_stage.join(", ")));
        let sql =
            format!("INSERT INTO {} ({columns}) {}", merged.sql(), selects.join(" UNION ALL "));
        self.client.execute(cancel, &sql)
    }

    /// Applies the alter by rebuilding the target beside itself and exchanging, so
    /// widening a sorting-key column works too, which ALTER refuses.
    fn rebuild(
        &mut self,
        i: usize,
        load: &StreamLoad,
        relation: &Relation,
        cancel: &Cancel,
    ) -> Result<()> {
        let schema = after_alter(&relation.writable_schema(), load);
        let fresh = self.targets[i].table.sibling(format!(
            "{}alter_{}",
            self.targets[i].stage_prefix(),
            &token()[..8]
        ));
        let order = order_by(&self.targets[i], &schema, &load.key, Some(relation));
        let partition = Some(relation.partition_key.clone()).filter(|p| !p.is_empty());
        create_table(
            &mut self.client,
            cancel,
            &fresh,
            &schema,
            &relation.engine,
            &order,
            partition.as_deref(),
        )?;
        let columns = list(schema.fields.iter().map(|f| &f.name));
        let values: Vec<String> = schema
            .fields
            .iter()
            .map(|field| {
                if relation.columns.iter().any(|c| c.field.name == field.name) {
                    format!(
                        "CAST({} AS {}) AS {}",
                        quote(&field.name),
                        nullable_type(field),
                        quote(&field.name)
                    )
                } else {
                    format!("CAST(NULL AS {}) AS {}", nullable_type(field), quote(&field.name))
                }
            })
            .collect();
        let copied = self.client.execute(
            cancel,
            &format!(
                "INSERT INTO {} ({columns}) SELECT {} FROM {}",
                fresh.sql(),
                values.join(", "),
                relation.table.sql()
            ),
        );
        if let Err(e) = copied {
            let _ = self.client.execute(cancel, &format!("DROP TABLE IF EXISTS {}", fresh.sql()));
            return Err(e);
        }
        self.client.execute(
            cancel,
            &format!("EXCHANGE TABLES {} AND {}", fresh.sql(), self.targets[i].table.sql()),
        )?;
        self.client.execute(cancel, &format!("DROP TABLE IF EXISTS {}", fresh.sql()))
    }

    fn mark(&mut self, table: &Table, token: &str, cancel: &Cancel) -> Result<()> {
        self.client.execute(
            cancel,
            &format!(
                "ALTER TABLE {} MODIFY COMMENT {}",
                table.sql(),
                literal(&format!("elver:{token}"))
            ),
        )
    }

    fn write_receipt(
        &mut self,
        i: usize,
        receipt: &CommitReceipt,
        status: &str,
        token: &str,
        cancel: &Cancel,
    ) -> Result<()> {
        let seq = self.client.count(
            cancel,
            &format!(
                "SELECT coalesce(max(seq), 0) + 1 FROM {} WHERE pipeline = {} AND target = {}",
                self.receipts_table(i).sql(),
                literal(&self.pipeline),
                literal(&self.targets[i].key()),
            ),
        )?;
        let sql = format!(
            "INSERT INTO {} (pipeline, target, run_id, chunk, last, rows, state, status, \
             token, seq, committed_at) VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {seq}, now64(6))",
            self.receipts_table(i).sql(),
            literal(&self.pipeline),
            literal(&self.targets[i].key()),
            literal(&receipt.run_id),
            receipt.chunk,
            u8::from(receipt.last),
            receipt.rows,
            literal(&receipt.state.to_string()),
            literal(status),
            literal(token),
        );
        self.client.execute(cancel, &sql)
    }

    /// Keeps about the newest hundred receipts of a pipeline on a target.
    fn prune(&mut self, i: usize, cancel: &Cancel) {
        let table = self.receipts_table(i);
        let counted = self.client.count(
            cancel,
            &format!(
                "SELECT count() FROM {} WHERE pipeline = {} AND target = {}",
                table.sql(),
                literal(&self.pipeline),
                literal(&self.targets[i].key()),
            ),
        );
        if counted.unwrap_or(0) <= 200 {
            return;
        }
        let _ = self.client.execute(
            cancel,
            &format!(
                "DELETE FROM {} WHERE pipeline = {} AND target = {} AND status = 'committed' \
                 AND seq < (SELECT max(seq) - 100 FROM {} WHERE pipeline = {} AND target = {})",
                table.sql(),
                literal(&self.pipeline),
                literal(&self.targets[i].key()),
                table.sql(),
                literal(&self.pipeline),
                literal(&self.targets[i].key()),
            ),
        );
    }
}

struct ReceiptRow {
    status: String,
    token: String,
    receipt: CommitReceipt,
    #[allow(dead_code)]
    seq: u64,
}

struct Writer {
    client: Client,
    stage: Table,
    schema: Schema,
    merge: bool,
    position: i64,
    rows: u64,
}

impl StageWriter for Writer {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        types::check_values(&self.schema, &batch)?;
        let position = self.merge.then_some(self.position);
        let insert = types::insert_batch(&batch, &self.schema, position)?;
        let mut bytes = vec![];
        {
            let mut writer = StreamWriter::try_new(&mut bytes, &insert.schema())
                .map_err(|e| Error::fatal(format!("building a batch: {e}")))?;
            writer
                .write(&insert)
                .and_then(|()| writer.finish())
                .map_err(|e| Error::fatal(format!("building a batch: {e}")))?;
        }
        let columns = list(insert.schema().fields().iter().map(|f| f.name()));
        let sql = format!("INSERT INTO {} ({columns}) FORMAT ArrowStream", self.stage.sql());
        let cancel = Cancel::default();
        self.client.insert_arrow(&cancel, &sql, &bytes)?;
        self.position += batch.num_rows() as i64;
        self.rows += batch.num_rows() as u64;
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<u64> {
        Ok(self.rows)
    }
}

/// The schema after a load's alter, keeping columns only the target has.
fn after_alter(now: &Schema, load: &StreamLoad) -> Schema {
    let mut schema = now.clone();
    // A history of changes keeps its two extra columns.
    if load.changes && load.mode == WriteMode::Append {
        for field in load.lane_schema().map(|s| s.fields).unwrap_or_default() {
            if schema.fields.iter().all(|f| f.name != field.name) {
                schema.fields.push(field);
            }
        }
    }
    for change in &load.alter {
        match change {
            SchemaChange::AddColumn { field } => {
                if schema.fields.iter().all(|f| f.name != field.name) {
                    schema.fields.push(field.clone());
                }
            }
            SchemaChange::Widen { column, to } => {
                if let Some(field) = schema.fields.iter_mut().find(|f| &f.name == column) {
                    field.ty = to.clone();
                }
            }
            SchemaChange::AllowNull { column } => {
                if let Some(field) = schema.fields.iter_mut().find(|f| &f.name == column) {
                    field.nullable = true;
                }
            }
        }
    }
    // Columns of the load the alter did not mention, because the target already
    // held them wider, stay as the target has them.
    schema
}

/// The ClickHouse type of a field, for casts.
fn nullable_type(field: &Field) -> String {
    let definition = types::definition(field);
    let named = definition.strip_prefix(&format!("{} ", quote(&field.name))).unwrap_or(&definition);
    named.split(" COMMENT").next().unwrap_or(named).to_string()
}

fn engine_of(target: &TargetState, relation: Option<&Relation>) -> String {
    if let Some(engine) = &target.options.engine {
        return engine.clone();
    }
    match relation {
        Some(relation) if relation.is_merge_tree() => relation.engine.clone(),
        _ => "MergeTree".into(),
    }
}

/// The ORDER BY of a table Elver creates: the setting, else the target's own sorting
/// key when its columns survive, else the load's key, else no order.
fn order_by(
    target: &TargetState,
    schema: &Schema,
    key: &[String],
    relation: Option<&Relation>,
) -> String {
    if let Some(columns) = &target.options.order_by {
        let known: Vec<&String> =
            columns.iter().filter(|c| schema.fields.iter().any(|f| &f.name == *c)).collect();
        if !known.is_empty() {
            return list(known);
        }
    }
    if let Some(relation) = relation {
        if !relation.sorting_key.is_empty() {
            return relation.sorting_key.clone();
        }
    }
    let key: Vec<&String> =
        key.iter().filter(|c| schema.fields.iter().any(|f| &f.name == *c)).collect();
    if key.is_empty() {
        "tuple()".into()
    } else {
        list(key)
    }
}

fn create_table(
    client: &mut Client,
    cancel: &Cancel,
    table: &Table,
    schema: &Schema,
    engine: &str,
    order: &str,
    partition: Option<&str>,
) -> Result<()> {
    let partition = partition.map_or(String::new(), |p| format!(" PARTITION BY {p}"));
    // Several sorting columns are a tuple in CREATE TABLE, however they were written.
    let order = if order.contains(',') && !order.trim_start().starts_with('(') {
        format!("({order})")
    } else {
        order.to_string()
    };
    let order = &order;
    // A sorting key may hold nulls only if the table says so.
    let nullable_key = schema.fields.iter().any(|f| {
        f.nullable
            && (order.contains(&quote(&f.name))
                || order.contains(&f.name)
                || partition.contains(&f.name))
    });
    let settings = if nullable_key { " SETTINGS allow_nullable_key = 1" } else { "" };
    let sql = format!(
        "CREATE TABLE {} ({}) ENGINE = {engine}{partition} ORDER BY {order}{settings}",
        table.sql(),
        types::definitions(schema),
    );
    client.execute(cancel, &sql)
}

fn refuse_engine(relation: &Relation) -> Result<()> {
    if relation.is_view() {
        return Err(Error::config(format!(
            "{} is a view; a sink needs a table",
            relation.table.label()
        )));
    }
    if relation.engine.starts_with("Replicated") || relation.engine == "Distributed" {
        return Err(Error::config(format!(
            "{} is a {} table; Elver writes plain MergeTree tables, whose parts it can \
             move and exchange atomically",
            relation.table.label(),
            relation.engine
        )));
    }
    if !relation.is_merge_tree() {
        return Err(Error::config(format!(
            "{} is a {} table; Elver writes MergeTree tables, whose parts it can move \
             and exchange atomically",
            relation.table.label(),
            relation.engine
        )));
    }
    Ok(())
}

fn ensure_tables(client: &mut Client, cancel: &Cancel, database: &str) -> Result<()> {
    let receipts = Table { namespace: Some(database.into()), name: RECEIPTS.into() };
    client.execute(
        cancel,
        &format!(
            "CREATE TABLE IF NOT EXISTS {} (pipeline String, target String, run_id String, \
             chunk UInt32, last UInt8, rows UInt64, state String, status String, \
             token String, seq UInt64, committed_at DateTime64(6, 'UTC')) \
             ENGINE = MergeTree ORDER BY (pipeline, target, seq)",
            receipts.sql()
        ),
    )?;
    let locks = Table { namespace: Some(database.into()), name: LOCKS.into() };
    client.execute(
        cancel,
        &format!(
            "CREATE TABLE IF NOT EXISTS {} (target String, token String, \
             claimed_at DateTime64(6, 'UTC'), heartbeat_at DateTime64(6, 'UTC')) \
             ENGINE = MergeTree ORDER BY (target, claimed_at)",
            locks.sql()
        ),
    )
}

/// Takes the lease on one target, waiting for whoever holds it. Returns when the
/// claim was made, which the heartbeat repeats.
fn acquire(
    client: &mut Client,
    cancel: &Cancel,
    target: &TargetState,
    token: &str,
) -> Result<String> {
    let locks = target.table.sibling(LOCKS);
    client.execute(
        cancel,
        &format!(
            "INSERT INTO {} (target, token, claimed_at, heartbeat_at) \
             VALUES ({}, {}, now64(6), now64(6))",
            locks.sql(),
            literal(&target.key()),
            literal(token),
        ),
    )?;
    let claimed = client
        .query(
            cancel,
            &format!(
                "SELECT toString(min(claimed_at)) FROM {} WHERE token = {}",
                locks.sql(),
                literal(token)
            ),
        )?
        .into_iter()
        .next()
        .and_then(|row| row.into_iter().next().flatten())
        .unwrap_or_default();
    let deadline = Instant::now() + Duration::from_secs(target.options.lock_timeout);
    loop {
        cancel.check()?;
        let rows = client.query(
            cancel,
            &format!(
                "SELECT token FROM {} WHERE target = {} \
                 AND heartbeat_at > now64(6) - INTERVAL {LEASE} SECOND \
                 GROUP BY token ORDER BY min(claimed_at), token LIMIT 1",
                locks.sql(),
                literal(&target.key()),
            ),
        )?;
        let winner = rows.into_iter().next().and_then(|row| row.into_iter().next().flatten());
        if winner.as_deref() == Some(token) {
            return Ok(claimed);
        }
        if Instant::now() >= deadline {
            return Err(Error::new(
                ErrorClass::Transient,
                format!("{} is locked by another run", target.table.label()),
            ));
        }
        // Keep our own claim alive while waiting, so we are next in line.
        heartbeat(client, cancel, target, token, &claimed);
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn heartbeat(
    client: &mut Client,
    cancel: &Cancel,
    target: &TargetState,
    token: &str,
    claimed: &str,
) {
    let locks = target.table.sibling(LOCKS);
    let _ = client.execute(
        cancel,
        &format!(
            "INSERT INTO {} (target, token, claimed_at, heartbeat_at) \
             VALUES ({}, {}, CAST({} AS DateTime64(6, 'UTC')), now64(6))",
            locks.sql(),
            literal(&target.key()),
            literal(token),
            literal(claimed),
        ),
    );
}

fn release(client: &mut Client, targets: &[TargetState], token: &str) {
    let cancel = Cancel::default();
    for target in targets {
        let locks = target.table.sibling(LOCKS);
        let _ = client.execute(
            &cancel,
            &format!("DELETE FROM {} WHERE token = {}", locks.sql(), literal(token)),
        );
    }
}

/// Refreshes the lease rows until dropped, so the lock dies with this process.
struct Heartbeat {
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Heartbeat {
    fn start(
        settings: Settings,
        targets: &[TargetState],
        claimed: &[(usize, String)],
        token: &str,
    ) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let held: Vec<(Table, String, String)> = claimed
            .iter()
            .map(|(i, at)| (targets[*i].table.clone(), targets[*i].key(), at.clone()))
            .collect();
        let token = token.to_string();
        let flag = stop.clone();
        let thread = std::thread::spawn(move || {
            let mut client = Client::new(settings);
            let cancel = Cancel::default();
            while !flag.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_secs(1));
                if flag.load(Ordering::Relaxed) {
                    break;
                }
                for (table, key, at) in &held {
                    let locks = table.sibling(LOCKS);
                    let _ = client.execute(
                        &cancel,
                        &format!(
                            "INSERT INTO {} (target, token, claimed_at, heartbeat_at) \
                             VALUES ({}, {}, CAST({} AS DateTime64(6, 'UTC')), now64(6))",
                            locks.sql(),
                            literal(key),
                            literal(&token),
                            literal(at),
                        ),
                    );
                }
            }
        });
        Self { stop, thread: Some(thread) }
    }
}

impl Drop for Heartbeat {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn token() -> String {
    static COUNT: AtomicU64 = AtomicU64::new(0);
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let mixed = hash(&format!(
        "{}:{}:{}:{}",
        now.as_nanos(),
        std::process::id(),
        COUNT.fetch_add(1, Ordering::Relaxed),
        now.as_secs()
    ));
    format!("{mixed:016x}{:016x}", hash(&mixed.to_string()))
}
