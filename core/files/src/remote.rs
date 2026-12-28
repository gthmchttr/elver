//! Writing to an object store. What makes that safe is in [`elver_cloud::commit`]; here is what it
//! means for files of streams. It behaves like a folder on disk, except that several files do not
//! become visible in one step.

use crate::handle::Handle;
use crate::layout::file_name;
use crate::list::hidden;
use crate::out::Out;
use crate::settings::Place;
use crate::sink::*;
use crate::tree::{Far, Home, Names, Plan, Tree};
use elver_cloud::parallel::heads;
use elver_cloud::{Commit, Held, Object, Options, Problem, Ready, Target as Address};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::*;
use elver_sdk::{Cancel, StageWriter, Target};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

/// A file that is not limited is followed by another one at this size, as an upload has a limited
/// number of parts.
const LARGE: u64 = 64 << 30;
/// The same if several files are written at once. Their parts are smaller, as each has one in
/// memory.
const LARGE_OF_MANY: u64 = 32 << 30;
const PART_OF_MANY: usize = 8 << 20;

/// What is kept with the receipts.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Known {
    stream: Option<StreamId>,
    schema: Option<Schema>,
    /// Number of the newest file in a folder.
    sequence: u64,
    /// The names of its folders for values.
    #[serde(default)]
    partition_by: Vec<String>,
    /// The parts so far of a single file that is loaded in several chunks, and whether they have
    /// rows.
    #[serde(default)]
    parts: Vec<String>,
    #[serde(default)]
    rows: bool,
}

fn read(value: Value) -> Result<Known> {
    match value {
        Value::Null => Ok(Known::default()),
        value => serde_json::from_value(value).map_err(|_| Error::fatal("the state is damaged")),
    }
}

pub(crate) struct Remote<F: Format> {
    target: Address,
    config: Place,
    format: F,
    stream: StreamId,
    names: Names,
    /// Of the newest file, also of those only staged.
    number: Arc<AtomicU64>,
    held: Arc<Held>,
    load: Mutex<Option<Load>>,
    stages: Mutex<HashMap<u32, Chunk<F>>>,
    cancel: Cancel,
}

impl<F: Format> Remote<F> {
    pub fn lock(
        target: Address,
        config: Place,
        format: F,
        pipeline: &str,
        stream: &StreamId,
        run_id: &str,
        cancel: &Cancel,
    ) -> Result<Self> {
        let mut options = Options::default();
        if config.divided() {
            options.part = PART_OF_MANY;
        }
        let held = Arc::new(Held::lock(&target, pipeline, run_id, options, cancel)?);
        let private = held.private("");
        // Different for every run that ever has the target.
        let unique = private.rsplit('/').next().and_then(|name| name.get(..8));
        let names = Names {
            stream: file_name(stream),
            ending: format.ending(),
            endings: F::ENDINGS,
            compression: config.compression,
            unique: format!("-{}", unique.unwrap_or_default()),
        };
        let known = read(held.data()?)?;
        let this = Self {
            target,
            config,
            format,
            stream: stream.clone(),
            names,
            number: Arc::new(known.sequence.into()),
            held,
            load: Mutex::default(),
            stages: Mutex::default(),
            cancel: cancel.clone(),
        };
        let Some(other) = &known.stream else { return Ok(this) };
        // If someone deleted all of it, its state must not outlive it, or an incremental load would
        // go on as if the rows were still there.
        let address = &this.target.address;
        let there = match this.config.one_file {
            true => this.head(&address.key)?.is_some(),
            false => !this.files()?.is_empty(),
        };
        if !there {
            this.held.forget()?;
        } else if *other != this.stream {
            return Err(holds(address, other));
        }
        Ok(this)
    }

    fn failed(&self, problem: Problem) -> Error {
        problem.reading(&self.target.address)
    }

    fn head(&self, key: &str) -> Result<Option<Object>> {
        let found = heads(&*self.target.store, &[key.into()], &self.cancel);
        Ok(found.map_err(|e| self.failed(e))?.pop().flatten())
    }

    /// What the names of all files begin with.
    fn prefix(&self) -> String {
        match &*self.target.address.key {
            "" => String::new(),
            key => format!("{key}/"),
        }
    }

    /// The names of all files of the target.
    fn files(&self) -> Result<Vec<String>> {
        let prefix = self.prefix();
        let found = self.target.store.list(&prefix, &self.cancel).map_err(|e| self.failed(e))?;
        let keys = found.into_iter().map(|o| o.key);
        Ok(keys.filter(|k| !k[prefix.len()..].split('/').any(hidden)).collect())
    }

    /// Those that a new load replaces. Fails if there is one that is not from this connector.
    fn old(&self) -> Result<Vec<String>> {
        let files = self.files()?;
        for key in &files {
            let name = key.rsplit('/').next().unwrap_or(key);
            if self.names.number_of(name).is_none() {
                return Err(foreign(&self.target.address, name));
            }
        }
        Ok(files)
    }

    fn known(&self) -> Result<Known> {
        read(self.held.data()?)
    }

    /// Of the chunks that are committed and not visible yet.
    fn chunks(&self) -> Result<Option<Known>> {
        self.held.chunk_data()?.map(read).transpose()
    }

    /// Where a chunk is staged, made for the first lane that needs it.
    fn chunk(&self, chunk: u32) -> Result<Chunk<F>> {
        let mut stages = self.stages.lock().unwrap();
        if let Some(stage) = stages.get(&chunk) {
            return Ok(stage.clone());
        }
        let load = self.load.lock().unwrap();
        let load = load.as_ref().ok_or_else(|| Error::fatal("write before prepare"))?;
        let replaces = load.mode == WriteMode::Replace;
        if replaces && chunk == 0 {
            // The load starts over.
            self.held.restart()?;
        }
        let before = self.chunks()?;
        if replaces {
            let last = before.is_some().then(|| self.held.last_commit()).transpose()?.flatten();
            follows(chunk, last.map(|r| r.chunk))?;
        }
        let stage = if self.config.one_file {
            let before = before.unwrap_or_default();
            if F::HEADER && chunk > 0 && before.schema.as_ref() != Some(&load.schema) {
                return Err(columns_changed());
            }
            // Only if there is nothing to add later can the upload itself take the place.
            let (key, takes_place) = match load.chunks {
                true => {
                    let number = self.number.fetch_add(1, SeqCst);
                    (self.held.private(&format!("{chunk}-{number}")), false)
                }
                false => (self.target.address.key.clone(), true),
            };
            let out = Out::upload(self.held.upload(&key, takes_place, LARGE, &self.cancel));
            let part = load.part(&self.config, chunk == 0, before.rows);
            let name = self.target.address.to_string();
            Chunk::One(Stage::new(name, out, &self.format, part)?)
        } else {
            Chunk::Many(self.tree(load)?)
        };
        stages.insert(chunk, stage.clone());
        Ok(stage)
    }

    fn tree(&self, load: &Load) -> Result<Arc<Tree<F>>> {
        let mut takes_place = None;
        if load.mode == WriteMode::Replace {
            let old = self.old()?;
            let numbers = old.iter().filter_map(|k| self.names.number_of(k.rsplit('/').next()?));
            self.number.fetch_max(numbers.max().unwrap_or(0), SeqCst);
            let ending = self.names.numbered(0);
            let ending = &ending[ending.find('.').unwrap_or(0)..];
            // One file for one other keeps the old name, even if the load may roll over into
            // more files (Excel always may: a sheet holds so many rows). The first new file
            // takes the place, the rest get new names. Partitioned folders are left out, as
            // their names say a value the new rows may not have.
            if let ([old], false, true) =
                (&old[..], load.chunks, self.config.partition_by.is_empty())
            {
                let name = old.strip_prefix(&self.prefix()).filter(|n| n.ends_with(ending));
                takes_place = name.map(String::from);
            }
        }
        let mut part = load.part(&self.config, true, false);
        let most = if self.config.divided() { LARGE_OF_MANY } else { LARGE };
        let max_bytes = match self.config.max_bytes {
            // Just one, so it cannot be followed by another. A load that rolls over by rows
            // still rolls over by size as well.
            u64::MAX if takes_place.is_some() && !self.config.divided() => u64::MAX,
            u64::MAX => most,
            max => max,
        };
        part.max_bytes = max_bytes;
        Ok(Arc::new(Tree::new(Plan {
            format: self.format.clone(),
            names: self.names.clone(),
            home: Home::Store(Far {
                held: self.held.clone(),
                name: self.target.address.to_string(),
                prefix: self.prefix(),
                takes_place: Mutex::new(takes_place),
                max_bytes: if max_bytes == u64::MAX { LARGE } else { max_bytes },
                cancel: self.cancel.clone(),
            }),
            number: self.number.clone(),
            part,
            by: self.config.partition_by.clone(),
            max_rows: self.config.max_rows,
            max_bytes,
        })?))
    }

    /// One file with the rows of all these.
    fn join(&self, keys: &[String]) -> Result<Ready> {
        let address = &self.target.address;
        let found = heads(&*self.target.store, keys, &self.cancel).map_err(|e| self.failed(e))?;
        let mut parts = vec![];
        for (object, key) in found.into_iter().zip(keys) {
            let place = address.at(key);
            let object = object.ok_or_else(|| Problem::Missing.reading(&place))?;
            let size = object.size;
            let name = place.to_string();
            let file = Handle::object(self.target.store.clone(), object, place, &self.cancel);
            parts.push(Input { name, file, size });
        }
        let total = parts.iter().map(|p| p.size).sum();
        let whole = Out::upload(self.held.upload(&address.key, true, total, &self.cancel));
        let out = whole.try_clone()?;
        whole.explain(self.format.join(&parts, out)).map_err(|e| e.context(address))?;
        whole.ready()
    }
}

impl<F: Format> Target for Remote<F> {
    fn status(&self) -> Result<Vec<TargetStatus>> {
        // Nobody can forbid nulls in a file, so they are always possible.
        let mut schema = self.known()?.schema;
        schema.iter_mut().flat_map(|s| &mut s.fields).for_each(|f| f.nullable = true);
        Ok(vec![TargetStatus { schema, last_commit: self.held.last_commit()? }])
    }

    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>> {
        Ok(vec![self.held.lookup(run_id, chunk)?])
    }

    fn prepare(&self, streams: &[StreamLoad], schemas: &[SchemaRef]) -> Result<()> {
        let ([load], [lane]) = (streams, schemas) else {
            return Err(Error::fatal("one target, one load"));
        };
        let (known, address) = (self.known()?, &self.target.address);
        let next = Load::new(
            &self.config,
            address,
            known.schema.as_ref(),
            &known.partition_by,
            load,
            lane,
        )?;
        if load.mode == WriteMode::Replace && !self.config.one_file {
            self.old()?;
        }
        *self.load.lock().unwrap() = Some(next);
        Ok(())
    }

    fn writer(&self, slot: Slot, _: &Cancel) -> Result<Box<dyn StageWriter>> {
        self.chunk(slot.chunk)?.writer()
    }

    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>> {
        let receipt = spec.receipts(self.held.run_id())[0].clone();
        let chunk = self.chunk(spec.chunk)?;
        chunk.check(receipt.rows)?;
        let load = self.load.lock().unwrap();
        let load = load.as_ref().ok_or_else(|| Error::fatal("commit before prepare"))?;
        let mut known = self.known()?;
        let news = known.schema.is_none() || load.altered;
        known.stream = Some(self.stream.clone());
        known.schema = Some(load.schema.clone());
        known.partition_by = self.config.partitions();
        let (append, last) = (load.mode == WriteMode::Append, receipt.last);
        let mut replaces = (!append).then(Vec::new);
        let mut files = vec![];
        match &chunk {
            // Nothing to show, only a receipt to keep. No file for that.
            Chunk::Many(_) if append && receipt.rows == 0 && !news => {}
            Chunk::Many(tree) => {
                files = tree.complete()?.into_iter().filter_map(|f| f.ready).collect();
                known.sequence = self.number.load(SeqCst);
                if !append && last {
                    // Something may have been put there since the load began.
                    replaces = Some(self.old()?);
                }
            }
            Chunk::One(stage) => {
                let ready = stage.complete(last)?.ok_or_else(|| Error::fatal("lost the file"))?;
                if load.chunks {
                    self.held.finish(&ready, &self.cancel)?;
                    let before = self.chunks()?.unwrap_or_default();
                    known.parts = before.parts;
                    known.parts.push(ready.key().into());
                    known.rows = before.rows || receipt.rows > 0;
                    if last {
                        files = vec![self.join(&std::mem::take(&mut known.parts))?];
                        known.rows = false;
                    }
                } else if last {
                    files = vec![ready];
                } else {
                    return Err(Error::fatal("this load was to have only one chunk"));
                }
            }
        }
        let data = serde_json::to_value(known).map_err(|e| Error::fatal(e.to_string()))?;
        let receipt = self.held.commit(Commit { receipt, data, files, replaces })?;
        self.stages.lock().unwrap().remove(&spec.chunk);
        Ok(vec![receipt])
    }

    fn abort(&self) {
        // Chunks that are already committed stay, so that the same run can go on after them.
        self.held.abort();
    }
}
