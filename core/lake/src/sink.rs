//! Loading into tables. The metadata of a table decides: only one program can make the version that
//! follows another, and it holds the files of a chunk, its receipt and what became of older rows.
//! So a chunk is there completely or not at all, whenever the program ends.
//!
//! - The receipts of a pipeline are in the metadata of the table. Every attempt to commit reads
//!   them again. If the receipt of the chunk is there, an earlier attempt succeeded. If there is
//!   one that this run does not know, another run goes on with the pipeline, and this one gives up.
//! - Another program may commit first. Then everything that depends on the rows of the table is
//!   worked out again. Files that were written stay as they are.
//! - The chunks of a replace are written down beside the table, and the last one commits them all.
//! - Files of a run that was killed stay until a tool for the table removes them, as with other
//!   programs.

use crate::folder::Folder;
use crate::keys::{Keys, Span};
use crate::merge::{search, Found};
use crate::read::Table;
use crate::write::{Added, Layout, Shape, Split, Written};
use crate::{fatal, keep};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::compute::filter_record_batch;
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::*;
use elver_sdk::{Cancel, Error, Result, StageWriter};
use serde::de::DeserializeOwned;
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

/// What a commit has to say. `A` is what the metadata will say about a file.
pub struct Commit<'a, A> {
    pub mode: WriteMode,
    /// To be kept for the pipeline, in the same step.
    pub receipts: String,
    pub added: Vec<Added<A>>,
    pub found: Found,
    /// Files that only this attempt needs.
    pub made: &'a mut Vec<String>,
}

/// One table of a certain kind, for one pipeline.
pub trait Format: Send + Sync + 'static {
    /// One version of it.
    type Table: Table;
    /// How its columns have to change, worked out once for a chunk.
    type Plan: Clone + Serialize + DeserializeOwned + Send + Sync;
    type Layout: Layout;
    /// A commit that was begun.
    type Begun;

    /// The newest version, if there is a table.
    fn open(&self) -> Result<Option<Self::Table>>;
    /// The table as messages show it.
    fn shown(&self) -> String;
    /// The stream's rows would go where those of `other` are.
    fn taken(&self, other: &StreamId) -> Error;
    /// What the pipeline keeps its receipts under, and those in the table.
    fn key(&self) -> &str;
    fn receipts(&self, table: &Self::Table) -> Result<Option<String>>;
    fn columns(&self, table: &Self::Table) -> Result<Vec<Field>>;
    /// Where Elver keeps what it needs to know.
    fn home(&self) -> &Folder;
    /// Deletes a file that was written, if it can.
    fn delete(&self, name: &str);
    /// Gives up files that were begun and not finished.
    fn abort(&self);

    /// Fails if the table cannot take the load. `lane` has the columns of the load, with those that
    /// say what is a delete if they are kept.
    fn plan(
        &self,
        table: Option<&Self::Table>,
        lane: &[Field],
        load: &StreamLoad,
    ) -> Result<Self::Plan>;
    /// Whether both ask for the same, but for what is made up.
    fn is_like(a: &Self::Plan, b: &Self::Plan) -> bool;
    /// How the files look. Columns that the plan adds come after those of the table.
    fn shape(
        &self,
        table: Option<&Self::Table>,
        plan: &Self::Plan,
        lane: &[Field],
    ) -> Result<Shape<Self::Layout>>;
    /// The files that may have one of the keys. `key` are columns of the table.
    fn near(
        &self,
        table: &Self::Table,
        key: &[usize],
        spans: &[Span],
    ) -> Result<Vec<<Self::Table as Table>::File>>;
    /// Begins a commit after the version that `table` is. Fails with [`changed`] if files that were
    /// written for the plan no longer fit.
    fn begin(
        &self,
        table: Option<&Self::Table>,
        plan: &Self::Plan,
        shape: &Shape<Self::Layout>,
    ) -> Result<Self::Begun>;
    /// `false` if another program was faster. The error is `CommitUnknown` if it may have worked.
    fn commit(
        &self,
        begun: Self::Begun,
        table: Option<&Self::Table>,
        shape: &Shape<Self::Layout>,
        commit: Commit<<Self::Layout as Layout>::Action>,
    ) -> Result<bool>;
    /// What is worth doing after a commit.
    fn after(&self) {}
}

/// `shown` is a table that no longer is what it was when the load began.
pub fn changed(shown: &str) -> Error {
    let why = "was changed by another program in a way that this load does not fit";
    Error::new(ErrorClass::Transient, format!("{shown} {why}; load it again"))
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

type ActionOf<F> = <<F as Format>::Layout as Layout>::Action;

/// A chunk of a replace that nobody sees yet.
#[derive(Serialize, Deserialize)]
struct Hidden<P, A> {
    receipt: CommitReceipt,
    plan: P,
    files: Vec<Added<A>>,
}
type HiddenOf<F> = Hidden<<F as Format>::Plan, ActionOf<F>>;

struct Load {
    load: StreamLoad,
    /// What the lanes carry.
    lane: SchemaRef,
}

/// A table that is locked for one run.
pub struct Target<F: Format> {
    format: F,
    stream: StreamId,
    run_id: String,
    cancel: Cancel,
    /// The latest commit of the pipeline that this run knows of.
    last: Mutex<Option<(String, u32)>>,
    load: Mutex<Option<Arc<Load>>>,
    stages: Mutex<HashMap<u32, Arc<Stage<F>>>>,
}

/// Where the rows of a chunk are staged.
struct Stage<F: Format> {
    load: Arc<Load>,
    plan: F::Plan,
    shape: Arc<Shape<F::Layout>>,
    /// For a merge.
    merge: Option<Merge>,
    rows: AtomicU64,
    done: Mutex<Vec<Written<F::Layout>>>,
    /// The metadata may name its files, though nobody can say.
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

fn lane(load: &StreamLoad) -> Result<Vec<Field>> {
    // Appending keeps changes as a history, with what happened.
    Ok(match load.mode {
        WriteMode::Merge => load.schema.fields.clone(),
        _ => load.lane_schema()?.fields,
    })
}

impl<F: Format> Target<F> {
    /// For a table whose lock `format` holds. Removes what killed runs have left that nobody else
    /// would.
    pub fn new(format: F, stream: &StreamId, run_id: &str, cancel: &Cancel) -> Result<Self> {
        let target = Self {
            format,
            stream: stream.clone(),
            run_id: run_id.into(),
            cancel: cancel.clone(),
            last: Mutex::default(),
            load: Mutex::default(),
            stages: Mutex::default(),
        };
        let home = target.format.home();
        for item in home.list("chunks")? {
            if hidden(&item.name).is_none_or(|(run, _)| run != run_id) {
                home.delete(&format!("chunks/{}", item.name))?;
            }
        }
        let kept = target.kept(target.format.open()?.as_ref())?;
        *target.last.lock().unwrap() = kept.last();
        Ok(target)
    }

    fn kept(&self, table: Option<&F::Table>) -> Result<Kept> {
        let Some(table) = table else { return Ok(Kept::default()) };
        let Some(text) = self.format.receipts(table)? else { return Ok(Kept::default()) };
        let damaged = || format!("the receipts in {} are damaged", self.format.key());
        let kept: Kept = serde_json::from_str(&text).map_err(|_| Error::fatal(damaged()))?;
        match &kept.stream {
            Some(other) if *other != self.stream => Err(self.format.taken(other)),
            _ => Ok(kept),
        }
    }

    fn shown(&self) -> String {
        self.format.shown()
    }

    /// The chunks of a replace that this run has committed and nobody sees yet, in order.
    fn hidden(&self) -> Result<Vec<HiddenOf<F>>> {
        let home = self.format.home();
        let mut out: Vec<HiddenOf<F>> = vec![];
        for item in home.list("chunks")? {
            if hidden(&item.name).is_some_and(|(run, _)| run == self.run_id) {
                if let Some(bytes) = home.read(&format!("chunks/{}", item.name), None)? {
                    out.push(serde_json::from_slice(&bytes).map_err(fatal)?);
                }
            }
        }
        out.sort_by_key(|h| h.receipt.chunk);
        Ok(out)
    }

    /// Forgets those chunks.
    fn forget(&self) -> Result<()> {
        let home = self.format.home();
        for item in home.list("chunks")? {
            home.delete(&format!("chunks/{}", item.name))?;
        }
        Ok(())
    }

    /// Works out how the table has to change, and fails if it cannot.
    fn stage(&self, load: &Arc<Load>, chunk: Option<u32>) -> Result<Stage<F>> {
        let table = self.format.open()?;
        let StreamLoad { mode, key, changes, dedup_cursor, .. } = &load.load;
        let lane = lane(&load.load)?;
        let mut plan = self.format.plan(table.as_ref(), &lane, &load.load)?;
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
                if !F::is_like(&first.plan, &plan) {
                    let why = "the columns changed during the load; start it again";
                    return Err(Error::new(ErrorClass::Schema, why));
                }
                plan = first.plan;
            }
        }
        let shape = self.format.shape(table.as_ref(), &plan, &lane)?;
        let merge = match mode {
            WriteMode::Merge => {
                let key: Vec<_> =
                    key.iter().filter_map(|k| shape.schema.index_of(k).ok()).collect();
                let types = key.iter().map(|k| shape.schema.field(*k).data_type().clone());
                let types: Vec<_> = types.collect();
                let rank = match changes {
                    true => Some(SEQUENCE),
                    false => dedup_cursor.as_deref(),
                };
                let rank = rank.map(|r| load.lane.index_of(r)).transpose().map_err(fatal)?;
                let deleted = changes.then(|| load.lane.index_of(DELETED)).transpose();
                let ranks = rank.map(|r| load.lane.field(r).data_type());
                let missing = |i: &usize| shape.from[*i].is_none();
                Some(Merge {
                    keys: Keys::new(&types, ranks)?,
                    key,
                    rank,
                    deleted: deleted.map_err(fatal)?,
                    others: (0..shape.from.len()).filter(missing).collect(),
                    lost: OnceLock::new(),
                })
            }
            _ => None,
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

    fn staged(&self, chunk: u32) -> Result<Arc<Stage<F>>> {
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

    /// Tries until the chunk is in the metadata, or never can be.
    fn publish(&self, stage: &Stage<F>, receipt: &CommitReceipt) -> Result<CommitReceipt> {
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
                let table = self.format.open()?;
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
            // The last attempt is not in the metadata, so nobody will ever name these.
            made.drain(..).for_each(|name: String| self.format.delete(&name));
            stage.unsure.store(late, SeqCst);
            if kept.last() != *self.last.lock().unwrap() {
                let why = format!("another run of this pipeline has loaded {}", self.shown());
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
                    made.iter().for_each(|name| self.format.delete(name));
                    return Err(e);
                }
            }
            std::thread::sleep(Duration::from_millis(u64::from(attempt.min(20)) * 10));
        }
        let why =
            format!("{}: other programs commit to it all the time; load it again", self.shown());
        Err(Error::new(ErrorClass::Transient, why))
    }

    /// `false` if another program was faster. `made` are files that only this attempt needs.
    fn attempt(
        &self,
        stage: &Stage<F>,
        table: Option<&F::Table>,
        kept: &Kept,
        before: &[Added<ActionOf<F>>],
        made: &mut Vec<String>,
    ) -> Result<bool> {
        let begun = self.format.begin(table, &stage.plan, &stage.shape)?;
        let done = stage.done.lock().unwrap();
        let mut added = before.to_vec();
        let mut found = Found::default();
        if let Some(merge) = &stage.merge {
            if let Some(table) = table.filter(|_| !merge.keys.is_empty()) {
                let types = merge.key.iter().map(|k| stage.shape.schema.field(*k).data_type());
                let types: Vec<_> = types.cloned().collect();
                let spans = merge.keys.spans()?;
                let files = self.format.near(table, &merge.key, &spans)?;
                let (keys, key) = ((&merge.keys, &spans[..]), (&merge.key[..], &types[..]));
                found = search(table, &files, keys, key, &merge.others, &self.cancel)?;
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
        let receipts = serde_json::to_string(kept).map_err(fatal)?;
        let commit = Commit { mode: stage.load.load.mode, receipts, added, found, made };
        self.format.commit(begun, table, &stage.shape, commit)
    }
}

/// Rows in files that turned out not to be the last of their key.
fn late<L: Layout>(merge: &Merge, done: &[Written<L>]) -> HashSet<(u32, u32)> {
    let blocks: HashSet<u32> = done.iter().flat_map(|w| &w.origin).map(|(b, _)| *b).collect();
    let lost = |b: u32| merge.keys.lost(b).into_iter().map(move |r| (b, r));
    blocks.into_iter().flat_map(lost).collect()
}

impl<F: Format> elver_sdk::Target for Target<F> {
    fn status(&self) -> Result<Vec<TargetStatus>> {
        let table = self.format.open()?;
        let kept = self.kept(table.as_ref())?;
        let hidden = self.hidden()?.pop().map(|h| h.receipt);
        let schema = table.as_ref().map(|t| self.format.columns(t)).transpose()?;
        Ok(vec![TargetStatus {
            schema: schema.map(|fields| Schema { fields }),
            last_commit: hidden.or_else(|| kept.receipts.into_iter().next_back()),
            at_most_once: false,
        }])
    }

    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>> {
        let kept = self.kept(self.format.open()?.as_ref())?;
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
        let split = Split::new(stage.shape.clone());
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
            let hidden: HiddenOf<F> =
                Hidden { receipt: receipt.clone(), plan: stage.plan.clone(), files };
            let body = serde_json::to_vec(&hidden).map_err(fatal)?;
            let name = format!("chunks/{}.{}.json", self.run_id, spec.chunk);
            self.format.home().put(&name, &body, true)?;
            self.stages.lock().unwrap().remove(&spec.chunk);
            return Ok(vec![receipt]);
        }
        let receipt = self.publish(&stage, &receipt)?;
        *self.last.lock().unwrap() = Some((receipt.run_id.clone(), receipt.chunk));
        stage.done.lock().unwrap().clear();
        self.stages.lock().unwrap().remove(&spec.chunk);
        // The rows are there. What is left can wait for the next run.
        self.format.after();
        if stage.load.load.mode == WriteMode::Replace {
            let _ = self.forget();
        }
        Ok(vec![receipt])
    }

    fn abort(&self) {
        for (_, stage) in self.stages.lock().unwrap().drain() {
            if !stage.unsure.load(SeqCst) {
                for written in stage.done.lock().unwrap().iter() {
                    self.format.delete(&written.added.name);
                }
            }
        }
        self.format.abort();
    }
}

struct Lane<F: Format> {
    stage: Arc<Stage<F>>,
    split: Split<F::Layout>,
    partition: u32,
    /// For a merge: rows are held for a while, as many keys come again soon.
    block: Option<u32>,
    held: Vec<RecordBatch>,
    bytes: usize,
    count: usize,
    rows: u64,
}

impl<F: Format> Lane<F> {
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

impl<F: Format> StageWriter for Lane<F> {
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
