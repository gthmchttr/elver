//! Records that wait in a temporary file for a lane to read them.
//!
//! A source that reads a log learns only at the end of a transaction whether it counts, and only at
//! the end of the log whether the read succeeds. Until then nothing may go to a lane.

use crate::{Error, Result};
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};

/// Records in the order in which they were written.
pub struct Spool {
    file: BufWriter<File>,
    /// Bytes that count. Whatever the file has behind them does not.
    length: u64,
}

fn failed(e: std::io::Error) -> Error {
    let why = format!("cannot keep changes in the temporary directory: {e}. Set TMPDIR to another");
    Error::fatal(why)
}

impl Spool {
    /// The file has no name, so it is gone with this process, whatever ends it.
    pub fn new() -> Result<Self> {
        let file = BufWriter::new(tempfile::tempfile().map_err(failed)?);
        Ok(Self { file, length: 0 })
    }

    /// Adds one record, which is given in parts.
    pub fn push(&mut self, parts: &[&[u8]]) -> Result<()> {
        let length: usize = parts.iter().map(|p| p.len()).sum();
        let head = u32::try_from(length).map_err(|_| Error::fatal("a change is too large"))?;
        self.file.write_all(&head.to_le_bytes()).map_err(failed)?;
        for part in parts {
            self.file.write_all(part).map_err(failed)?;
        }
        self.length += 4 + u64::from(head);
        Ok(())
    }

    /// Where the next record will start.
    pub fn end(&self) -> u64 {
        self.length
    }

    /// Forgets every record from this place on.
    pub fn truncate(&mut self, end: u64) -> Result<()> {
        if end < self.length {
            self.file.seek(SeekFrom::Start(end)).map_err(failed)?;
            self.length = end;
        }
        Ok(())
    }

    /// Hands over the records from this place on, one after the other.
    pub fn each(&mut self, from: u64, mut take: impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
        let mut records = self.records(from)?;
        while let Some(record) = records.next()? {
            take(record)?;
        }
        self.file.seek(SeekFrom::Start(self.length)).map_err(failed)?;
        Ok(())
    }

    /// The records from this place on. Afterwards, nothing more can be added.
    pub fn records(&mut self, from: u64) -> Result<Records<'_>> {
        self.file.seek(SeekFrom::Start(from)).map_err(failed)?;
        let left = self.length.saturating_sub(from);
        let file = BufReader::with_capacity(1 << 20, self.file.get_ref().take(left));
        Ok(Records { file, record: vec![] })
    }
}

pub struct Records<'a> {
    file: BufReader<std::io::Take<&'a File>>,
    record: Vec<u8>,
}

impl Records<'_> {
    /// Valid until the next call.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<&[u8]>> {
        if self.file.fill_buf().map_err(failed)?.is_empty() {
            return Ok(None);
        }
        let mut length = [0; 4];
        self.file.read_exact(&mut length).map_err(failed)?;
        self.record.resize(u32::from_le_bytes(length) as usize, 0);
        self.file.read_exact(&mut self.record).map_err(failed)?;
        Ok(Some(&self.record))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all(spool: &mut Spool, from: u64) -> Vec<Vec<u8>> {
        let mut all = vec![];
        let add = |r: &[u8]| {
            all.push(r.to_vec());
            Ok(())
        };
        spool.each(from, add).unwrap();
        all
    }

    #[test]
    fn records_come_back_in_order_without_those_that_were_undone() {
        let mut spool = Spool::new().unwrap();
        assert!(all(&mut spool, 0).is_empty());
        spool.push(&[b"on", b"e"]).unwrap();
        let second = spool.end();
        spool.push(&[]).unwrap();
        let large = vec![7; 3 << 20];
        spool.push(&[&large]).unwrap();
        assert_eq!(all(&mut spool, second), [vec![], large]);
        spool.truncate(second).unwrap();
        spool.push(&[b"two"]).unwrap();
        assert_eq!(all(&mut spool, 0), [b"one", b"two"]);
        spool.push(&[b"three"]).unwrap();
        assert_eq!(all(&mut spool, second), [&b"two"[..], b"three"]);
        spool.truncate(spool.end() + 1).unwrap();
        let mut records = spool.records(second).unwrap();
        assert_eq!(records.next().unwrap(), Some(&b"two"[..]));
        assert_eq!(records.next().unwrap(), Some(&b"three"[..]));
        assert_eq!(records.next().unwrap(), None);
    }
}
