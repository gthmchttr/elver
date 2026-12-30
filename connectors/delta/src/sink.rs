//! Loading into tables. The log of a table decides: a version is a file that only one program can
//! create, and it holds the files of a chunk, its receipt and what became of older rows. So a chunk
//! is there completely or not at all, whenever the program ends.
//!
//! - The receipts of a pipeline are domain metadata of the table. Every attempt to commit reads them
//!   again. If the receipt of the chunk is there, an earlier attempt succeeded. If there is one that
//!   this run does not know, another run goes on with the pipeline, and this one gives up.
//! - Another program may commit first. Then everything that depends on the rows of the table is
//!   worked out again. Files that were written stay as they are.
//! - The chunks of a replace are written down beside the table, and the last one commits them all.
//! - Files of a run that was killed stay until VACUUM removes them, as with other programs.

use crate::config::Settings;
use crate::engine::Files;
use crate::merge::{self, Found};
use crate::plan::{changed, fields, Begun, Plan};
use crate::table::{fatal, Table, LOG};
use crate::write::{find, Added, Shape, Split, Written};
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::arrow_utils::parse_json;
use delta_kernel::schema::{DataType as Type, MapType, StructField, StructType};
use delta_kernel::transaction::{CommitResult, Transaction, WriteState};
use delta_kernel::EngineData;
use elver_lake::folder::{Folder, Lock};
use elver_lake::keep;
use elver_lake::keys::Keys;
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::compute::filter_record_batch;
use elver_sdk::arrow::datatypes::{Schema as ArrowSchema, SchemaRef};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::*;
use elver_sdk::{ByStream, Cancel, Error, Result, StageWriter};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

/// Of rows that wait for later ones with the same key.
const HELD_BYTES: usize = 64 << 20;
const HELD_ROWS: usize = 1 << 20;
/// Others may commit all the time, but not forever just before us.
const ATTEMPTS: u32 = 100;

pub struct Sink(pub ByStream<Settings>);

impl elver_sdk::Sink for Sink {
    fn check(&self, cancel: &Cancel) -> Result<()> {
        let example = StreamId { namespace: None, name: "check".into() };
        self.0.iter().try_for_each(|(_, settings)| settings.table(&example, cancel)?.check())
    }

    fn lock(
        &self,
        pipeline: &str,
        streams: &[StreamId],
        run_id: &str,
        cancel: &Cancel,
    ) -> Result<Box<dyn elver_sdk::Target>> {
        let [stream] = streams else {
            return Err(Error::fatal("only one target can be locked at a time"));
        };
        let settings = self.0.of(stream)?.clone();
        let folder = settings.table(stream, cancel)?;
        let lock = Arc::new(folder.lock(pipeline, run_id)?);
        let target = Target {
            settings,
            home: folder.home(),
            files: Files::new(folder),
            lock,
            stream: stream.clone(),
            domain: format!("elver.{pipeline}"),
            run_id: run_id.into(),
            cancel: cancel.clone(),
            last: Mutex::default(),
            load: Mutex::default(),
            stages: Mutex::default(),
        };
        target.clean()?;
        let kept = target.kept(target.table()?.as_ref())?;
        *target.last.lock().unwrap() = kept.last();
        Ok(Box::new(target))
    }
}

/// What a pipeline keeps with the table.
#[derive(Default, Serialize, Deserialize)]
struct Kept {
    stream: Option<StreamId>,
    receipts: Vec<CommitReceipt>,
}

impl Kept {
    fn find(&self, run_id: &str, chunk: u32) -> Option<&CommitReceipt> {
        self.receipts.iter().rev().find(|r| r.run_id == run_id && r.chunk == chunk)
    }

    fn last(&self) -> Option<(String, u32)> {
        self.receipts.last().map(|r| (r.run_id.clone(), r.chunk))
    }
}

/// A chunk of a replace that nobody sees yet.
#[derive(Serialize, Deserialize)]
struct Hidden {
    receipt: CommitReceipt,
    plan: Plan,
    files: Vec<Added>,
}

struct Load {
    load: StreamLoad,
    /// What the lanes carry.
    lane: SchemaRef,
}

struct Target {
    settings: Settings,
    files: Files,
    home: Folder,
    lock: Arc<Lock>,
    stream: StreamId,
    domain: String,
    run_id: String,
    cancel: Cancel,
    /// The latest commit of the pipeline that this run knows of.
    last: Mutex<Option<(String, u32)>>,
    load: Mutex<Option<Arc<Load>>>,
    stages: Mutex<HashMap<u32, Arc<Stage>>>,
}

/// Where the rows of a chunk are staged.
struct Stage {
    load: Arc<Load>,
    plan: Plan,
    shape: Arc<Shape>,
    /// For a merge.
    merge: Option<Merge>,
    rows: AtomicU64,
    done: Mutex<Vec<Written>>,
    /// The log may name its files, though nobody can say.
    unsure: AtomicBool,
}

struct Merge {
    keys: Keys,
    /// Of the table.
    key: Vec<usize>,
    /// Of the lanes.
    rank: Option<usize>,
    deleted: Option<usize>,
    /// Columns that only the table has.
    others: Vec<usize>,
    /// Rows in files whose keys came again later. They are known once all lanes are done.
    lost: OnceLock<HashSet<(u32, u32)>>,
}

fn hidden(name: &str) -> Option<(&str, u32)> {
    let (run, chunk) = name.strip_suffix(".json")?.rsplit_once('.')?;
    Some((run, chunk.parse().ok()?))
}

impl Target {
    fn table(&self) -> Result<Option<Table>> {
        Table::open(self.files.folder(), None)
    }

    /// Removes what killed runs have left that nobody else would.
    fn clean(&self) -> Result<()> {
        for item in self.home.list("chunks")? {
            if hidden(&item.name).is_none_or(|(run, _)| run != self.run_id) {
                self.home.delete(&format!("chunks/{}", item.name))?;
            }
        }
        for item in self.files.folder().list(LOG)? {
            if item.name.starts_with(".elver-") {
                self.files.folder().delete(&format!("{LOG}/{}", item.name))?;
            }
        }
        Ok(())
    }

    fn kept(&self, table: Option<&Table>) -> Result<Kept> {
        let Some(table) = table else { return Ok(Kept::default()) };
        let found = table.snapshot.reader().get_domain_metadata(&self.domain, &table.files);
        let Some(text) = found.map_err(|e| table.files.explain(e))? else {
            return Ok(Kept::default());
        };
        let kept: Kept = serde_json::from_str(&text)
            .map_err(|_| Error::fatal(format!("the receipts in {} are damaged", self.domain)))?;
        match &kept.stream {
            Some(other) if *other != self.stream => Err(Error::config(format!(
                "{} holds stream {:?} of this pipeline; set path to a folder for all tables, so \
                 that each stream gets its own",
                self.files.folder().shown(""),
                other.name
            ))),
            _ => Ok(kept),
        }
    }

    /// The chunks of a replace that this run has committed and nobody sees yet, in order.
    fn hidden(&self) -> Result<Vec<Hidden>> {
        let mut out: Vec<Hidden> = vec![];
        for item in self.home.list("chunks")? {
            if hidden(&item.name).is_some_and(|(run, _)| run == self.run_id) {
                let name = format!("chunks/{}", item.name);
                if let Some(bytes) = self.home.read(&name, None)? {
                    out.push(serde_json::from_slice(&bytes).map_err(fatal)?);
                }
            }
        }
        out.sort_by_key(|h| h.receipt.chunk);
        Ok(out)
    }

    /// Forgets those chunks.
    fn forget(&self) -> Result<()> {
        for item in self.home.list("chunks")? {
            self.home.delete(&format!("chunks/{}", item.name))?;
        }
        Ok(())
    }

    fn lane(load: &StreamLoad) -> Result<Vec<Field>> {
        // Appending keeps changes as a history, with what happened.
        Ok(match load.mode {
            WriteMode::Merge => load.schema.fields.clone(),
            _ => load.lane_schema()?.fields,
        })
    }

    /// Works out how the table has to change, and fails if it cannot.
    fn stage(&self, load: &Arc<Load>, chunk: Option<u32>) -> Result<Stage> {
        let table = self.table()?;
        let StreamLoad { mode, key, changes, dedup_cursor, .. } = &load.load;
        let lane = Self::lane(&load.load)?;
        let mut plan = Plan::new(table.as_ref(), &lane, *mode, &self.settings.partition_by)?;
        if let (WriteMode::Replace, Some(chunk)) = (mode, chunk) {
            if chunk == 0 {
                // The load starts over.
                self.forget()?;
            }
            let before = self.hidden()?;
            if before.last().map_or(0, |h| h.receipt.chunk + 1) != chunk {
                let why = format!("chunk {chunk} does not follow the last one; load again");
                return Err(Error::fatal(why));
            }
            if let Some(first) = before.into_iter().next() {
                if !first.plan.is_like(&plan) {
                    let why = "the columns changed during the load; start it again";
                    return Err(Error::new(ErrorClass::Schema, why));
                }
                plan = first.plan;
            }
        }
        let state = plan.begin(table.as_ref(), &self.files)?.state()?;
        let fields = fields(&state)?;
        let from = find(&fields, &lane)?;
        let schema = arrow_of(&fields)?;
        let at = |name: &String| fields.iter().position(|f| f.name() == name);
        let by = match &table {
            Some(table) => table.partition_by().to_vec(),
            None => self.settings.partition_by.clone(),
        };
        let merge = match mode {
            WriteMode::Merge => {
                let key: Vec<_> = key.iter().filter_map(at).collect();
                let types = key.iter().map(|k| schema.field(*k).data_type().clone());
                let types: Vec<_> = types.collect();
                let rank = match changes {
                    true => Some(SEQUENCE),
                    false => dedup_cursor.as_deref(),
                };
                let rank = rank.map(|r| load.lane.index_of(r)).transpose().map_err(fatal)?;
                let deleted = changes.then(|| load.lane.index_of(DELETED)).transpose();
                let ranks = rank.map(|r| load.lane.field(r).data_type());
                let missing = |i: &usize| from[*i].is_none();
                Some(Merge {
                    keys: Keys::new(&types, ranks)?,
                    key,
                    rank,
                    deleted: deleted.map_err(fatal)?,
                    others: (0..fields.len()).filter(missing).collect(),
                    lost: OnceLock::new(),
                })
            }
            _ => None,
        };
        let shape = Shape {
            files: self.files.clone(),
            lock: self.lock.clone(),
            state,
            loose: loose(&schema),
            schema,
            from,
            partition_by: by.iter().filter_map(at).collect(),
            fields,
            compression: self.settings.compression,
            max_rows: self.settings.max_rows,
            max_bytes: self.settings.max_bytes,
        };
        Ok(Stage {
            load: load.clone(),
            plan,
            shape: Arc::new(shape),
            merge,
            rows: AtomicU64::new(0),
            done: Mutex::default(),
            unsure: AtomicBool::new(false),
        })
    }

    fn staged(&self, chunk: u32) -> Result<Arc<Stage>> {
        let mut stages = self.stages.lock().unwrap();
        if let Some(stage) = stages.get(&chunk) {
            return Ok(stage.clone());
        }
        let load = self.load.lock().unwrap().clone();
        let load = load.ok_or_else(|| Error::fatal("write before prepare"))?;
        let stage = Arc::new(self.stage(&load, Some(chunk))?);
        stages.insert(chunk, stage.clone());
        Ok(stage)
    }

    /// Tries until the chunk is in the log, or never can be.
    fn publish(&self, stage: &Stage, receipt: &CommitReceipt) -> Result<CommitReceipt> {
        let (mut before, mut receipts) = (vec![], vec![]);
        if stage.load.load.mode == WriteMode::Replace {
            let chunks = self.hidden()?;
            if !chunks.iter().map(|h| h.receipt.chunk).eq(0..receipt.chunk) {
                let why = "another run took this one's place, so its chunks are gone; load again";
                return Err(Error::new(ErrorClass::Transient, why));
            }
            for chunk in chunks {
                before.extend(chunk.files);
                keep(&mut receipts, chunk.receipt);
            }
        }
        // Whether an earlier attempt may still arrive, and what the last one made.
        let (mut late, mut made) = (false, vec![]);
        for attempt in 0..ATTEMPTS {
            self.cancel.check()?;
            let look = || {
                let table = self.table()?;
                let kept = self.kept(table.as_ref())?;
                Ok((table, kept))
            };
            let (table, mut kept) = look().map_err(|e: Error| match stage.unsure.load(SeqCst) {
                true => Error::new(ErrorClass::CommitUnknown, e.message),
                false => e,
            })?;
            if let Some(done) = kept.find(&receipt.run_id, receipt.chunk) {
                return Ok(done.clone());
            }
            // The last attempt is not in the log, so nobody will ever name these.
            made.drain(..).for_each(|name: String| drop(self.files.folder().delete(&name)));
            stage.unsure.store(late, SeqCst);
            if kept.last() != *self.last.lock().unwrap() {
                let why = format!(
                    "another run of this pipeline has loaded {}",
                    self.files.folder().shown("")
                );
                return Err(Error::new(ErrorClass::Transient, why));
            }
            kept.stream = Some(self.stream.clone());
            for receipt in receipts.iter().chain([receipt]) {
                keep(&mut kept.receipts, receipt.clone());
            }
            match self.attempt(stage, table.as_ref(), &kept, &before, &mut made) {
                Ok(true) => return Ok(receipt.clone()),
                // The version that is there may be this very commit, if the answer to it was lost
                // and the request sent again.
                Ok(false) => stage.unsure.store(true, SeqCst),
                Err(e) if e.class == ErrorClass::CommitUnknown && !late => {
                    // The next attempt sees it, or is refused if it arrives after all.
                    late = true;
                    stage.unsure.store(true, SeqCst);
                    made.clear();
                    continue;
                }
                Err(e) if late || e.class == ErrorClass::CommitUnknown => {
                    stage.unsure.store(true, SeqCst);
                    return Err(Error::new(ErrorClass::CommitUnknown, e.message));
                }
                Err(e) => {
                    made.iter().for_each(|name| drop(self.files.folder().delete(name)));
                    return Err(e);
                }
            }
            std::thread::sleep(Duration::from_millis(u64::from(attempt.min(20)) * 10));
        }
        let why = "other programs commit to it all the time; load it again";
        let why = format!("{}: {why}", self.files.folder().shown(""));
        Err(Error::new(ErrorClass::Transient, why))
    }

    /// `false` if another program was faster. `made` are files that only this attempt needs.
    fn attempt(
        &self,
        stage: &Stage,
        table: Option<&Table>,
        kept: &Kept,
        before: &[Added],
        made: &mut Vec<String>,
    ) -> Result<bool> {
        let begun = stage.plan.begin(table, &self.files)?;
        let state = |state: &WriteState| {
            serde_json::from_slice::<serde_json::Value>(&state.encode().map_err(fatal)?)
                .map_err(fatal)
        };
        if state(&*begun.state()?)? != state(&stage.shape.state)? {
            return Err(changed(&self.files));
        }
        let done = stage.done.lock().unwrap();
        let mut added: Vec<Added> = before.to_vec();
        let mut found = Found::default();
        if let Some(merge) = &stage.merge {
            let pick = |all: &[usize]| all.iter().map(|c| stage.shape.fields[*c].clone()).collect();
            if let Some(table) = table {
                // Columns that this commit adds have no values yet.
                let schema = table.schema();
                let old = |c: &&usize| schema.field(stage.shape.fields[**c].name()).is_some();
                let others: Vec<_> = merge.others.iter().filter(old).copied().collect();
                let (key, others) = (pick(&merge.key), pick(&others));
                found = merge::search(table, &merge.keys, key, others, &self.cancel)?;
            }
            let lost = merge.lost.get_or_init(|| late(merge, &done));
            for written in &*done {
                match found.rewrite(&stage.shape, written, lost, &merge.others)? {
                    None => added.push(written.added.clone()),
                    Some(new) => {
                        made.extend(new.iter().map(|a| a.name.clone()));
                        added.extend(new);
                    }
                }
            }
        } else {
            added.extend(done.iter().map(|w| w.added.clone()));
        }
        let actions = actions(&added, begun.stats()?)?;
        let domain = serde_json::to_string(kept).map_err(fatal)?;
        let committed = match begun {
            Begun::New(new) => self.end(*new, actions, domain)?,
            Begun::Old(mut old) => {
                let table = table.ok_or_else(|| changed(&self.files))?;
                if stage.load.load.mode == WriteMode::Replace {
                    table.list(None)?.1.into_iter().for_each(|files| old.remove_files(files));
                }
                let (vectors, name) = found.vectors(&stage.shape)?;
                made.extend(name);
                if !vectors.is_empty() {
                    let files = table.list(None)?.1.into_iter().map(Ok);
                    old.update_deletion_vectors(vectors, files)
                        .map_err(|e| self.files.explain(e))?;
                }
                if found.removes() {
                    let files = found.removed(table.list(None)?.1)?;
                    files.into_iter().for_each(|files| old.remove_files(files));
                }
                self.end(*old, actions, domain)?
            }
        };
        Ok(committed)
    }

    fn end<S>(
        &self,
        mut begun: Transaction<S>,
        actions: Option<Box<dyn EngineData>>,
        domain: String,
    ) -> Result<bool>
    where
        Transaction<S>: Commit,
    {
        if let Some(actions) = actions {
            begun.add(actions);
        }
        begun.with_domain_metadata(self.domain.clone(), domain).end(&self.files)
    }

    /// A reader of a long log would have to read all of it.
    fn checkpoint(&self) -> Result<()> {
        let Some(table) = self.table()? else { return Ok(()) };
        let every = table.property("delta.checkpointInterval").and_then(|v| v.parse().ok());
        if table.version() > 0 && table.version() % every.unwrap_or(10).max(1) == 0 {
            let done = table.snapshot.checkpoint(&table.files, None);
            done.map_err(|e| table.files.explain(e))?;
        }
        Ok(())
    }
}

/// What both kinds of transaction can do.
trait Commit {
    fn add(&mut self, actions: Box<dyn EngineData>);
    fn end(self, files: &Files) -> Result<bool>;
}

macro_rules! commit {
    ($state:ty) => {
        impl Commit for Transaction<$state> {
            fn add(&mut self, actions: Box<dyn EngineData>) {
                self.add_files(actions);
            }

            fn end(self, files: &Files) -> Result<bool> {
                match self.commit(files).map_err(|e| files.explain(e))? {
                    CommitResult::Committed(_) => Ok(true),
                    CommitResult::Conflicted(_) => Ok(false),
                    CommitResult::Retryable(e) => Err(files.explain(e.error)),
                }
            }
        }
    };
}
commit!(delta_kernel::transaction::UpdateTable);
commit!(delta_kernel::transaction::CreateTable);

fn arrow_of(fields: &[StructField]) -> Result<SchemaRef> {
    let schema = StructType::try_new(fields.iter().cloned()).map_err(fatal)?;
    crate::engine::arrow(&schema).map_err(fatal)
}

fn loose(schema: &SchemaRef) -> SchemaRef {
    let fields = schema.fields().iter().map(|f| f.as_ref().clone().with_nullable(true));
    Arc::new(ArrowSchema::new(fields.collect::<Vec<_>>()))
}

/// Files as the library wants to hear of them.
fn actions(
    added: &[Added],
    stats: delta_kernel::schema::SchemaRef,
) -> Result<Option<Box<dyn EngineData>>> {
    if added.is_empty() {
        return Ok(None);
    }
    let schema = StructType::try_new([
        StructField::not_null("path", Type::STRING),
        StructField::not_null("partitionValues", MapType::new(Type::STRING, Type::STRING, true)),
        StructField::not_null("size", Type::LONG),
        StructField::not_null("modificationTime", Type::LONG),
        StructField::nullable("stats", stats.as_ref().clone()),
    ]);
    let text: StringArray = added.iter().map(|a| Some(a.action.to_string())).collect();
    let text = RecordBatch::try_from_iter([("add", Arc::new(text) as ArrayRef)]).map_err(fatal)?;
    let text = Box::new(ArrowEngineData::new(text));
    parse_json(text, Arc::new(schema.map_err(fatal)?)).map(Some).map_err(fatal)
}

/// Rows in files that turned out not to be the last of their key.
fn late(merge: &Merge, done: &[Written]) -> HashSet<(u32, u32)> {
    let blocks: HashSet<u32> = done.iter().flat_map(|w| &w.origin).map(|(b, _)| *b).collect();
    let lost = |b: u32| merge.keys.lost(b).into_iter().map(move |r| (b, r));
    blocks.into_iter().flat_map(lost).collect()
}

impl elver_sdk::Target for Target {
    fn status(&self) -> Result<Vec<TargetStatus>> {
        let table = self.table()?;
        let kept = self.kept(table.as_ref())?;
        let hidden = self.hidden()?.pop().map(|h| h.receipt);
        let schema = table.as_ref().map(|t| t.columns(true)).transpose()?;
        Ok(vec![TargetStatus {
            schema: schema.map(|fields| Schema { fields }),
            last_commit: hidden.or_else(|| kept.receipts.into_iter().next_back()),
            at_most_once: false,
        }])
    }

    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>> {
        let kept = self.kept(self.table()?.as_ref())?;
        let found = kept.find(run_id, chunk).cloned();
        let hidden = || -> Result<_> {
            let mut all = self.hidden()?.into_iter().map(|h| h.receipt);
            Ok(all.find(|r| r.run_id == run_id && r.chunk == chunk))
        };
        Ok(vec![match found {
            Some(found) => Some(found),
            None => hidden()?,
        }])
    }

    fn prepare(&self, streams: &[StreamLoad], schemas: &[SchemaRef]) -> Result<()> {
        let ([load], [lane]) = (streams, schemas) else {
            return Err(Error::fatal("one target, one load"));
        };
        let load = Arc::new(Load { load: load.clone(), lane: lane.clone() });
        self.stage(&load, None)?;
        *self.load.lock().unwrap() = Some(load);
        Ok(())
    }

    fn writer(&self, slot: Slot, _: &Cancel) -> Result<Box<dyn StageWriter>> {
        let stage = self.staged(slot.chunk)?;
        let split = Split::new(stage.shape.clone())?;
        let block = stage.merge.as_ref().map(|m| m.keys.block(slot.partition));
        let (partition, held) = (slot.partition, vec![]);
        Ok(Box::new(Lane { stage, split, partition, block, held, bytes: 0, count: 0, rows: 0 }))
    }

    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>> {
        let receipt = spec.receipts(&self.run_id)[0].clone();
        let stage = self.staged(spec.chunk)?;
        let rows = stage.rows.load(SeqCst);
        if rows != receipt.rows {
            let why = format!("{rows} rows are staged, but {} were sent", receipt.rows);
            return Err(Error::fatal(why));
        }
        if stage.load.load.mode == WriteMode::Replace && !spec.last {
            let files = stage.done.lock().unwrap().iter().map(|w| w.added.clone()).collect();
            let hidden = Hidden { receipt: receipt.clone(), plan: stage.plan.clone(), files };
            let body = serde_json::to_vec(&hidden).map_err(fatal)?;
            let name = format!("chunks/{}.{}.json", self.run_id, spec.chunk);
            self.home.put(&name, &body, true)?;
            self.stages.lock().unwrap().remove(&spec.chunk);
            return Ok(vec![receipt]);
        }
        let receipt = self.publish(&stage, &receipt)?;
        *self.last.lock().unwrap() = Some((receipt.run_id.clone(), receipt.chunk));
        stage.done.lock().unwrap().clear();
        self.stages.lock().unwrap().remove(&spec.chunk);
        // The rows are there. What is left can wait for the next run.
        let _ = self.checkpoint();
        if stage.load.load.mode == WriteMode::Replace {
            let _ = self.forget();
        }
        Ok(vec![receipt])
    }

    fn abort(&self) {
        for (_, stage) in self.stages.lock().unwrap().drain() {
            if !stage.unsure.load(SeqCst) {
                for written in stage.done.lock().unwrap().iter() {
                    let _ = self.files.folder().delete(&written.added.name);
                }
            }
        }
        self.lock.abort();
    }
}

struct Lane {
    stage: Arc<Stage>,
    split: Split,
    partition: u32,
    /// For a merge: rows are held for a while, as many keys come again soon.
    block: Option<u32>,
    held: Vec<RecordBatch>,
    bytes: usize,
    count: usize,
    rows: u64,
}

impl Lane {
    /// Writes the rows that were held and are still the last of their key.
    fn flush(&mut self) -> Result<()> {
        let (Some(merge), Some(block)) = (&self.stage.merge, self.block) else { return Ok(()) };
        let lost = merge.keys.lost(block);
        let (mut lost, mut first) = (lost.into_iter().peekable(), 0u32);
        for batch in self.held.drain(..) {
            let rows = first..first + batch.num_rows() as u32;
            first = rows.end;
            let mut origin = vec![];
            let stays: BooleanArray = rows
                .map(|row| {
                    while lost.next_if(|l| *l < row).is_some() {}
                    let stays = lost.peek() != Some(&row);
                    if stays {
                        origin.push((block, row));
                    }
                    Some(stays)
                })
                .collect();
            let batch = filter_record_batch(&batch, &stays).map_err(fatal)?;
            self.split.write(&batch, &origin)?;
        }
        (self.bytes, self.count) = (0, 0);
        self.block = Some(merge.keys.block(self.partition));
        Ok(())
    }
}

impl StageWriter for Lane {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.rows += batch.num_rows() as u64;
        let (Some(merge), Some(block)) = (&self.stage.merge, self.block) else {
            return self.split.write(&self.stage.shape.whole(&batch, None)?, &[]);
        };
        let deleted = merge.deleted.map(|c| batch.column(c).as_boolean());
        let whole = self.stage.shape.whole(&batch, deleted)?;
        let key: Vec<_> = merge.key.iter().map(|k| whole.column(*k).clone()).collect();
        let rank = merge.rank.map(|r| batch.column(r));
        merge.keys.add(block, self.count as u32, &key, rank, deleted)?;
        self.count += whole.num_rows();
        let bytes = |c: &ArrayRef| c.to_data().get_slice_memory_size().unwrap_or(0);
        self.bytes += whole.columns().iter().map(bytes).sum::<usize>();
        self.held.push(whole);
        if self.bytes >= HELD_BYTES || self.count >= HELD_ROWS {
            self.flush()?;
        }
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> Result<u64> {
        self.flush()?;
        let done = self.split.finish()?;
        self.stage.done.lock().unwrap().extend(done);
        self.stage.rows.fetch_add(self.rows, SeqCst);
        Ok(self.rows)
    }
}
