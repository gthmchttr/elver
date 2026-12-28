//! Stdout as a sink: one stream, staged whole in a temporary file, written at
//! commit. Stdout keeps no schema, state or receipt, so nothing can be read back,
//! merged, deleted or resumed into; the limits in main.rs say so.

use crate::config::{Format, Write};
use crate::write::{arrow_stream, Formatter};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::*;
use elver_sdk::stdio::UserStream;
use elver_sdk::{ByStream, Cancel, Error, Result, Sink, StageWriter, Target};
use std::collections::BTreeMap;
use std::io::{Seek, SeekFrom, Write as _};
use std::sync::{Arc, Mutex, PoisonError};

pub struct Stdout {
    configs: ByStream<Write>,
    user: Arc<UserStream>,
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    locked: Option<String>,
    /// Receipts this process committed, so lookup can answer within one run. A fresh
    /// process has none: stdout kept nothing.
    receipts: BTreeMap<(String, String, String, u32), CommitReceipt>,
    schemas: BTreeMap<String, Schema>,
    last: BTreeMap<(String, String), CommitReceipt>,
}

impl Stdout {
    pub fn new(configs: ByStream<Write>) -> Result<Self> {
        let user = Arc::new(elver_sdk::stdio::stdout()?);
        Ok(Self { configs, user, state: Arc::default() })
    }
    fn terminal_arrow(&self, config: &Write) -> Result<()> {
        if config.format == Format::Arrow && self.user.is_terminal() {
            return Err(Error::config(
                "format: arrow writes binary, and stdout is a terminal. Redirect or \
                 pipe stdout, as in `elver run export.yaml > orders.arrow`",
            ));
        }
        Ok(())
    }
}

impl Sink for Stdout {
    fn check(&self, _cancel: &Cancel) -> Result<()> {
        // Nothing is written here, in either mode. The format is the one thing worth
        // refusing before a run starts.
        for (_, config) in self.configs.iter() {
            self.terminal_arrow(config)?;
        }
        Ok(())
    }

    fn lock(
        &self,
        pipeline: &str,
        streams: &[StreamId],
        run_id: &str,
        _cancel: &Cancel,
    ) -> Result<Box<dyn Target>> {
        if streams.len() != 1 {
            return Err(Error::config(
                "stdout holds one stream, so one target can be written at a time",
            ));
        }
        self.user.data("stdout")?;
        let target = streams[0].clone();
        let config = self.configs.of(&target)?.clone();
        self.terminal_arrow(&config)?;
        {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.locked.as_deref() != Some(target.name.as_str()) {
                // The lock is on stdout itself, so another elver writing to the same
                // pipe or file is told to retry. It dies with this process.
                lock_stdout(&self.user.file)?;
                state.locked = Some(target.name.clone());
            }
        }
        Ok(Box::new(Locked {
            config,
            target,
            pipeline: pipeline.to_string(),
            run_id: run_id.to_string(),
            user: self.user.clone(),
            state: self.state.clone(),
            load: Mutex::default(),
            lanes: Arc::default(),
        }))
    }

    fn release(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.locked.take().is_some() {
            let _ = unlock_stdout(&self.user.file);
        }
    }
}

struct Locked {
    config: Write,
    target: StreamId,
    pipeline: String,
    run_id: String,
    user: Arc<UserStream>,
    state: Arc<Mutex<State>>,
    load: Mutex<Option<StreamLoad>>,
    lanes: Arc<Mutex<BTreeMap<(u32, u32), Lane>>>,
}

#[derive(Default)]
struct Lane {
    file: Option<tempfile::NamedTempFile>,
    batches: Vec<RecordBatch>,
    rows: u64,
    failed: bool,
    finished: bool,
}

impl Target for Locked {
    fn status(&self) -> Result<Vec<TargetStatus>> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(vec![TargetStatus {
            schema: state.schemas.get(&self.target.name).cloned(),
            last_commit: state
                .last
                .get(&(self.pipeline.clone(), self.target.name.clone()))
                .cloned(),
        }])
    }

    fn lookup(&self, run_id: &str, chunk: u32) -> Result<Vec<Option<CommitReceipt>>> {
        // Only this process can know: stdout kept no receipt to read back.
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(vec![state
            .receipts
            .get(&(self.pipeline.clone(), self.target.name.clone(), run_id.to_string(), chunk))
            .cloned()])
    }

    fn prepare(
        &self,
        streams: &[StreamLoad],
        _schemas: &[elver_sdk::arrow::datatypes::SchemaRef],
    ) -> Result<()> {
        if streams.len() != 1 {
            return Err(Error::config("stdout holds one stream"));
        }
        let load = &streams[0];
        match load.mode {
            WriteMode::Append | WriteMode::Replace => {}
            WriteMode::Merge => {
                return Err(Error::config(
                    "stdout holds no rows to merge into: a row already written cannot \
                     be found and changed. Use append or replace",
                ));
            }
        }
        if load.errors {
            return Err(Error::config(
                "bad rows cannot be saved to stdout beside the data; save them to a \
                 file or database instead",
            ));
        }
        if !load.alter.is_empty() {
            return Err(Error::config(
                "stdout has no existing table to alter; the written document simply \
                 has the new columns",
            ));
        }
        if load.chunks {
            return Err(Error::config(
                "stdout cannot take a load in chunks: an earlier chunk would be \
                 visible before a later one failed, and there is nowhere to remember \
                 where it stopped",
            ));
        }
        *self.load.lock().unwrap_or_else(PoisonError::into_inner) = Some(load.clone());
        Ok(())
    }

    fn writer(&self, slot: Slot, _cancel: &Cancel) -> Result<Box<dyn StageWriter>> {
        let load = self
            .load
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| Error::fatal("writer before prepare"))?;
        let file = if self.config.format == Format::Arrow {
            None
        } else {
            Some(tempfile::NamedTempFile::new().map_err(|e| {
                Error::fatal(format!(
                    "cannot stage stdout output in a temporary file, so nothing was \
                     written: {e}. Free disk space and run again"
                ))
            })?)
        };
        let key = (slot.partition, slot.chunk);
        self.lanes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, Lane { file, ..Lane::default() });
        // The lane schema includes the history columns when changes are appended.
        let schema = load.lane_schema()?;
        Ok(Box::new(LaneWriter {
            config: self.config.clone(),
            schema,
            lanes: self.lanes.clone(),
            key,
            formatter: None,
        }))
    }

    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>> {
        if spec.streams.len() != 1 {
            return Err(Error::config("stdout holds one stream"));
        }
        let load = self
            .load
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| Error::fatal("commit before prepare"))?;
        let mut lanes = self.lanes.lock().unwrap_or_else(PoisonError::into_inner);
        let staged: u64 = lanes.values().map(|lane| lane.rows).sum();
        if lanes.values().any(|lane| lane.failed || !lane.finished) {
            return Err(Error::fatal(
                "a lane did not finish staging, so nothing was written to stdout",
            ));
        }
        if staged != spec.streams[0].staged_rows {
            return Err(Error::fatal(format!(
                "staged {staged} rows but {} were expected, so nothing was written to stdout",
                spec.streams[0].staged_rows
            )));
        }
        // The document is whole before the first byte. From here a failure can leave
        // part of it written, which is why it is commit-unknown, never a plain retry.
        let unknown = |e: std::io::Error| {
            Error::new(
                ErrorClass::CommitUnknown,
                format!(
                    "writing to stdout failed part way ({e}); some or all of the \
                     document may already be there. Check the output before running \
                     again: running again writes the whole stream again"
                ),
            )
        };
        let unknown_io = |e: Error| {
            Error::new(
                ErrorClass::CommitUnknown,
                format!(
                    "writing to stdout failed part way ({}); some or all of the \
                     document may already be there. Check the output before running \
                     again: running again writes the whole stream again",
                    e.message
                ),
            )
        };
        let mut out = self.user.file.try_clone().map_err(unknown)?;
        let schema = load.lane_schema()?;
        if load.mode == WriteMode::Replace && out.metadata().is_ok_and(|m| m.is_file()) {
            // A redirected file can be replaced; a pipe cannot take back what an
            // earlier run wrote, so there the new document simply follows.
            // Truncating is part of the commit: if it or the copy fails, the old
            // content may already be gone, hence commit-unknown above.
            out.seek(SeekFrom::Start(0)).map_err(unknown)?;
            out.set_len(0).map_err(unknown)?;
        }
        match self.config.format {
            Format::Arrow => {
                let batches: Vec<RecordBatch> =
                    lanes.values_mut().flat_map(|lane| lane.batches.drain(..)).collect();
                let mut staged_file = tempfile::NamedTempFile::new().map_err(|e| {
                    Error::fatal(format!(
                        "cannot stage stdout output in a temporary file, so nothing \
                         was written: {e}. Free disk space and run again"
                    ))
                })?;
                arrow_stream(&schema, &batches, &mut staged_file)?;
                staged_file.seek(SeekFrom::Start(0))?;
                std::io::copy(&mut staged_file, &mut out).map_err(unknown)?;
            }
            _ => {
                let formatter = Formatter::new(self.config.clone(), schema.clone());
                formatter.begin(&mut out).map_err(unknown_io)?;
                let mut written = 0u64;
                for lane in lanes.values_mut() {
                    if self.config.format == Format::Json
                        && self.config.json_shape == crate::config::JsonShape::Array
                        && written > 0
                        && lane.rows > 0
                    {
                        out.write_all(b",").map_err(unknown)?;
                    }
                    if let Some(file) = &mut lane.file {
                        file.seek(SeekFrom::Start(0))?;
                        std::io::copy(file.as_file_mut(), &mut out).map_err(unknown)?;
                    }
                    written += lane.rows;
                }
                formatter.finish(&mut out).map_err(unknown_io)?;
            }
        }
        out.flush().map_err(unknown)?;
        let receipts = spec.receipts(&self.run_id);
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        for receipt in &receipts {
            state.receipts.insert(
                (
                    self.pipeline.clone(),
                    self.target.name.clone(),
                    receipt.run_id.clone(),
                    receipt.chunk,
                ),
                receipt.clone(),
            );
            state.last.insert((self.pipeline.clone(), self.target.name.clone()), receipt.clone());
        }
        state.schemas.insert(self.target.name.clone(), load.schema.clone());
        Ok(receipts)
    }

    fn abort(&self) {
        // Staged files are dropped with the lanes; nothing reached stdout.
        self.lanes.lock().unwrap_or_else(PoisonError::into_inner).clear();
    }
}

struct LaneWriter {
    config: Write,
    schema: Schema,
    lanes: Arc<Mutex<BTreeMap<(u32, u32), Lane>>>,
    key: (u32, u32),
    formatter: Option<Formatter>,
}

impl StageWriter for LaneWriter {
    fn write(&mut self, batch: RecordBatch) -> Result<()> {
        let rows = batch.num_rows() as u64;
        let mut lanes = self.lanes.lock().unwrap_or_else(PoisonError::into_inner);
        let lane = lanes.get_mut(&self.key).ok_or_else(|| Error::fatal("no such lane"))?;
        let result = match self.config.format {
            Format::Arrow => {
                lane.batches.push(batch);
                Ok(())
            }
            _ => {
                let formatter = self.formatter.get_or_insert_with(|| {
                    Formatter::new(self.config.clone(), self.schema.clone())
                });
                let file = lane.file.as_mut().ok_or_else(|| Error::fatal("no staging file"))?;
                formatter.batch(file.as_file_mut(), &batch)
            }
        };
        match result {
            Ok(()) => {
                lane.rows += rows;
                Ok(())
            }
            Err(e) => {
                lane.failed = true;
                Err(e)
            }
        }
    }

    fn finish(self: Box<Self>) -> Result<u64> {
        // Lanes hold rows only; the header and footer are written at commit.
        let mut lanes = self.lanes.lock().unwrap_or_else(PoisonError::into_inner);
        let lane = lanes.get_mut(&self.key).ok_or_else(|| Error::fatal("no such lane"))?;
        lane.finished = true;
        Ok(lane.rows)
    }
}

/// Takes the exclusive lock on stdout, or fails with `Transient` if another process
/// holds it. This is a POSIX record lock: it belongs to this process, dies with it,
/// and conflicts between processes even when they share one inherited descriptor,
/// which an `flock` on a duplicated descriptor would not. Nothing in this process
/// may close another descriptor for the same file while the lock is held, as that
/// would release it; the inherited descriptor is never closed explicitly.
fn lock_stdout(file: &std::fs::File) -> Result<()> {
    use rustix::fs::{fcntl_lock, FlockOperation};
    match fcntl_lock(file, FlockOperation::NonBlockingLockExclusive) {
        Ok(()) => Ok(()),
        Err(e) if e == rustix::io::Errno::AGAIN || e == rustix::io::Errno::ACCESS => {
            Err(Error::new(ErrorClass::Transient, "another process is writing to stdout"))
        }
        Err(e) => Err(Error::fatal(format!("cannot lock stdout: {e}"))),
    }
}

fn unlock_stdout(file: &std::fs::File) -> Result<()> {
    use rustix::fs::{fcntl_lock, FlockOperation};
    fcntl_lock(file, FlockOperation::Unlock)
        .map_err(|e| Error::fatal(format!("cannot unlock stdout: {e}")))
}
