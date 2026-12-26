//! Writing formats that are text, or can at least be cut anywhere between two rows: lanes write
//! blocks of rows in any order.

use crate::settings::Compress;
use crate::sink::{self, Part};
use crate::tree::STEPS;
use crate::write::{compress, Target as Column};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::{Error, Result};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

/// The largest block. Smaller ones compress worse.
const BLOCK: usize = 1 << 20;

/// How rows are written in one text format.
pub trait Format: Clone + Send + Sync + 'static {
    /// The endings of such files, like `.csv`.
    const ENDINGS: &'static [&'static str];
    /// A file says once which columns all its rows have.
    const HEADER: bool;

    /// The ending of new files in a folder, one of [`ENDINGS`](Self::ENDINGS).
    fn ending(&self) -> &'static str;

    /// Appends what comes before the first row.
    fn start(&self, names: &[String], out: &mut Vec<u8>);

    /// What stands between two rows, apart from what every row ends with.
    fn between(&self) -> &'static [u8] {
        b""
    }

    /// What comes after the last row.
    fn end(&self) -> &'static [u8] {
        b""
    }

    /// Appends all rows of a batch, with [`between`](Self::between) in front of each unless `out`
    /// is empty. Calls `full` after each row, which may take what is there.
    fn rows(
        &self,
        names: &[String],
        batch: &RecordBatch,
        columns: &[Column],
        out: &mut Vec<u8>,
        full: impl FnMut(&mut Vec<u8>) -> Result<()>,
    ) -> Result<()>;
}

/// Makes a text format one that [`sink::Files`] can write.
#[derive(Clone)]
pub struct Text<F>(pub F);

pub struct Body<F> {
    format: F,
    names: Vec<String>,
    columns: Vec<Column>,
    file: File,
    end: Mutex<End>,
    compression: Compress,
    /// What stands between two blocks, compressed.
    between: Vec<u8>,
    /// Text collected by a lane before it is written.
    block: usize,
}

/// Where the next block goes.
struct End {
    at: u64,
    /// Rows come before it, in this file or in one that it will be joined to.
    rows: bool,
    /// The end of the file is written.
    complete: bool,
}

impl<F: Format> sink::Format for Text<F> {
    const ENDINGS: &'static [&'static str] = F::ENDINGS;
    const HEADER: bool = F::HEADER;
    type Body = Body<F>;

    fn ending(&self) -> &'static str {
        self.0.ending()
    }

    fn begin(&self, out: File, part: Part) -> Result<Body<F>> {
        let between = match self.0.between() {
            b"" => vec![], // which a compressed file would still give a size
            some => compress(part.compression, some)?,
        };
        let body = Body {
            format: self.0.clone(),
            names: part.fields.into_iter().map(|f| f.name).collect(),
            columns: part.columns,
            file: out,
            end: Mutex::new(End { at: 0, rows: part.rows_before, complete: false }),
            compression: part.compression,
            between,
            block: usize::try_from(part.max_bytes / STEPS).unwrap_or(BLOCK).clamp(1 << 14, BLOCK),
        };
        if part.first {
            let mut out = vec![];
            self.0.start(&body.names, &mut out);
            body.append(&out, false)?;
        }
        Ok(body)
    }

    fn join(&self, parts: &[PathBuf], whole: &mut File) -> Result<()> {
        for part in parts {
            let from = File::open(part);
            from.and_then(|mut from| std::io::copy(&mut from, whole))
                .map_err(|e| Error::from(e).context(part.display()))?;
        }
        Ok(())
    }
}

impl<F: Format> Body<F> {
    /// Whole rows only, or what comes before or after all rows. Lanes may do this at the same
    /// time: each gets its own place in the file.
    fn append(&self, text: &[u8], rows: bool) -> Result<()> {
        if text.is_empty() {
            return Ok(());
        }
        let packed;
        let bytes = match self.compression {
            Compress::None => text,
            how => {
                packed = compress(how, text)?;
                &packed
            }
        };
        let (at, between) = {
            let mut end = self.end.lock().unwrap();
            let between: &[u8] = if rows && end.rows { &self.between } else { b"" };
            let at = end.at;
            end.at += (between.len() + bytes.len()) as u64;
            end.rows |= rows;
            (at, between)
        };
        self.file.write_all_at(between, at)?;
        self.file.write_all_at(bytes, at + between.len() as u64)?;
        Ok(())
    }
}

impl<F: Format> sink::Body for Body<F> {
    type Lane = Lane<F>;

    fn lane(self: &Arc<Self>) -> Result<Lane<F>> {
        Ok(Lane { body: self.clone(), text: Vec::with_capacity(self.block + self.block / 4) })
    }

    fn end(&self, complete: bool) -> Result<u64> {
        if complete && !std::mem::replace(&mut self.end.lock().unwrap().complete, true) {
            self.append(self.format.end(), false)?;
        }
        Ok(self.end.lock().unwrap().at)
    }

    fn size(&self) -> u64 {
        self.end.lock().unwrap().at
    }
}

pub struct Lane<F> {
    body: Arc<Body<F>>,
    text: Vec<u8>,
}

impl<F: Format> sink::Lane for Lane<F> {
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let body = &self.body;
        body.format.rows(&body.names, batch, &body.columns, &mut self.text, |text| {
            if text.len() >= body.block {
                body.append(text, true)?;
                text.clear();
            }
            Ok(())
        })
    }

    fn finish(&mut self) -> Result<()> {
        self.body.append(&self.text, true)
    }
}
