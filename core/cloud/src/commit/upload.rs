//! Files on their way.

use super::Shared;
use crate::objects::Upload;
use crate::Problem;
use bytes::{Bytes, BytesMut};
use elver_sdk::{Cancel, Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::mpsc::{channel, Receiver};
use std::sync::Arc;

/// Stores allow this many parts.
const PARTS: usize = 10_000;

/// A file that is uploaded and can be committed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Ready {
    pub(super) upload: Upload,
    pub size: u64,
    /// What the store keeps with it, to recognise it.
    pub(super) load: String,
    /// What had its name before, for stores that cannot keep that.
    pub(super) was: Option<String>,
    pub(super) takes_place: bool,
}

impl Ready {
    pub fn key(&self) -> &str {
        &self.upload.key
    }
}

/// Uploads one file part by part, several at a time.
pub struct Writer {
    shared: Arc<Shared>,
    file: Ready,
    part: usize,
    buffer: BytesMut,
    /// Parts on their way, in order.
    sent: VecDeque<Receiver<std::result::Result<String, Problem>>>,
    count: usize,
    cancel: Cancel,
}

impl Writer {
    pub(super) fn begin(
        shared: Arc<Shared>,
        key: &str,
        takes_place: bool,
        most: u64,
        cancel: &Cancel,
    ) -> Result<Self> {
        let place = shared.address.at(key);
        let failed = |e: Problem| e.unexpected(&place);
        let was = match takes_place {
            true => match shared.store.head(key, cancel) {
                Ok(found) => Some(found.object.version.tag),
                Err(Problem::Missing) => None,
                Err(e) => return Err(failed(e)),
            },
            false => None,
        };
        let load = shared.next_write();
        let id = shared.store.begin(key, &load, cancel).map_err(failed)?;
        shared.begun(key, &id, cancel).map_err(failed)?;
        // All parts must have the same size, so it has to be known now. Some room is left for files
        // that become larger than expected.
        let megabytes = (most / (PARTS as u64 / 2)).div_ceil(1 << 20) as usize;
        let upload = Upload { key: key.into(), id, parts: vec![] };
        let file = Ready { upload, size: 0, load, was, takes_place };
        Ok(Self {
            part: shared.options.part.max(megabytes << 20),
            shared,
            file,
            buffer: BytesMut::new(),
            sent: VecDeque::new(),
            count: 0,
            cancel: cancel.clone(),
        })
    }

    /// Bytes so far.
    pub fn size(&self) -> u64 {
        self.file.size
    }

    pub fn write(&mut self, mut bytes: &[u8]) -> Result<()> {
        self.file.size += bytes.len() as u64;
        while !bytes.is_empty() {
            let (now, later) = bytes.split_at(bytes.len().min(self.part - self.buffer.len()));
            self.buffer.extend_from_slice(now);
            bytes = later;
            if self.buffer.len() == self.part {
                let part = self.buffer.split().freeze();
                self.send(part)?;
            }
        }
        Ok(())
    }

    fn send(&mut self, body: Bytes) -> Result<()> {
        if self.shared.lost.load(SeqCst) {
            // The rest would be for nothing.
            return Err(self.shared.taken());
        }
        let number = self.count;
        if number == PARTS {
            let place = self.shared.address.at(&self.file.upload.key);
            return Err(Error::config(format!(
                "{place} is getting too large for one file; load to a folder and set max_file_size"
            )));
        }
        self.count += 1;
        let (tx, rx) = channel();
        let store = self.shared.store.clone();
        let Upload { key, id, .. } = &self.file.upload;
        let (key, id, cancel) = (key.clone(), id.clone(), self.cancel.clone());
        let upload = move || drop(tx.send(store.part(&key, &id, number, body, &cancel)));
        match self.shared.options.parts {
            0 => upload(),
            _ => drop(std::thread::spawn(upload)),
        }
        self.sent.push_back(rx);
        while self.sent.len() >= self.shared.options.parts.max(1) {
            self.arrived()?;
        }
        Ok(())
    }

    /// Waits for the oldest part.
    fn arrived(&mut self) -> Result<()> {
        let Some(first) = self.sent.pop_front() else { return Ok(()) };
        match first.recv().unwrap_or(Err(Problem::cancelled(true))) {
            Ok(id) => self.file.upload.parts.push(id),
            Err(Problem::Missing) => return Err(self.shared.expired()),
            Err(e) => {
                let place = self.shared.address.at(&self.file.upload.key);
                return Err(e.unexpected(&place));
            }
        }
        Ok(())
    }

    /// Everything is there, and can be committed.
    pub fn finish(mut self) -> Result<Ready> {
        if !self.buffer.is_empty() {
            let rest = self.buffer.split().freeze();
            self.send(rest)?;
        }
        while !self.sent.is_empty() {
            self.arrived()?;
        }
        Ok(self.file)
    }
}
