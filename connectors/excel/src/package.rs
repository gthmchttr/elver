//! The zip around a workbook, read so that a small file cannot fill memory: what is kept in
//! memory may unpack to so much and no more, and a sheet is read bit by bit.

use crate::sheet::bad_data;
use crate::xml::{Event, Tag, Xml};
use elver_sdk::Result;
use std::io::{Cursor, Read};
use std::sync::mpsc::{sync_channel, Receiver};
use zip::read::ZipFile;
use zip::ZipArchive;

/// All that is unpacked to be kept, like the texts that cells share.
pub const MAX_KEPT: u64 = 2 << 30;

pub struct Package<'a> {
    zip: ZipArchive<Cursor<&'a [u8]>>,
    /// What may still be kept.
    left: u64,
}

pub fn too_large(what: &str) -> elver_sdk::Error {
    bad_data(format!(
        "{what} unpacks to more than {} GB, which is more than is read into memory",
        MAX_KEPT >> 30
    ))
}

/// Counts what goes through, and ends with an error past the limit.
pub struct Limited<R> {
    from: R,
    left: u64,
}

impl<R: Read> Read for Limited<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.from.read(buf)?;
        self.left = self
            .left
            .checked_sub(n as u64)
            .ok_or_else(|| std::io::Error::other("it unpacks to more than can be kept"))?;
        Ok(n)
    }
}

impl<'a> Package<'a> {
    pub fn open(bytes: &'a [u8], what: &str) -> Result<Self> {
        let zip = ZipArchive::new(Cursor::new(bytes))
            .map_err(|e| bad_data(format!("not a readable {what} workbook: {e}")))?;
        Ok(Self { zip, left: MAX_KEPT })
    }

    /// The name of a part as the zip has it. Some programs differ in case.
    pub fn find(&self, part: &str) -> Option<usize> {
        let part = part.trim_start_matches('/');
        self.zip.index_for_name(part).or_else(|| {
            let at = self
                .zip
                .file_names()
                .position(|n| n.is_ok_and(|n| n.replace('\\', "/").eq_ignore_ascii_case(part)));
            at
        })
    }

    pub fn names(&self) -> impl Iterator<Item = String> + '_ {
        self.zip.file_names().filter_map(|n| n.ok()).map(|n| n.to_string())
    }

    /// A part to be read as it comes. `None` if there is none.
    pub fn stream(&mut self, part: &str) -> Result<Option<ZipFile<'_, Cursor<&'a [u8]>>>> {
        let Some(index) = self.find(part) else { return Ok(None) };
        let failed = |e| bad_data(format!("the workbook is damaged: {e}"));
        self.zip.by_index(index).map(Some).map_err(failed)
    }

    /// A part to be kept, which counts against what may be.
    pub fn kept(&mut self, part: &str) -> Result<Option<Xml<Kept<'_, 'a>>>> {
        let left = self.left;
        Ok(self.stream(part)?.map(|from| Xml::new(Limited { from, left })))
    }

    /// Calls `each` for all start tags and texts of a part that is read into memory.
    pub fn each_tag(
        &mut self,
        part: &str,
        mut each: impl FnMut(Event<'_>, &str) -> Result<()>,
    ) -> Result<bool> {
        let Some(index) = self.find(part) else { return Ok(false) };
        self.charge(index, part)?;
        let Some(mut xml) = self.kept(part)? else { return Ok(false) };
        let mut inside = String::new();
        loop {
            match xml.next()? {
                Event::Eof => return Ok(true),
                Event::Start(tag) => {
                    inside.clear();
                    inside += tag.local();
                    each(Event::Start(tag), "")?;
                }
                other => each(other, &inside)?,
            }
        }
    }

    /// Takes the size of a part from what may be kept, by what the zip says, which may be a
    /// lie: reading it is limited as well.
    pub fn charge(&mut self, index: usize, part: &str) -> Result<()> {
        let size = self.zip.by_index_raw(index).map(|f| f.size()).unwrap_or(0);
        self.left = self.left.checked_sub(size).ok_or_else(|| too_large(part))?;
        Ok(())
    }

    /// Unpacks a part that a library will keep, to see that it is no larger than it may be.
    pub fn measure(&mut self, part: &str) -> Result<()> {
        let left = self.left;
        let Some(from) = self.stream(part)? else { return Ok(()) };
        let read = std::io::copy(&mut Limited { from, left }, &mut std::io::sink())
            .map_err(|_| too_large(part))?;
        self.left -= read;
        Ok(())
    }
}

pub type Kept<'b, 'a> = Limited<ZipFile<'b, Cursor<&'a [u8]>>>;

/// The value of an attribute that must be there.
pub fn attribute(tag: &Tag<'_>, name: &str) -> Result<String> {
    let value = tag.attribute(name)?;
    value.map(|v| v.into_owned()).ok_or_else(|| {
        bad_data(format!("the workbook is damaged: <{}> has no {name}", tag.local()))
    })
}

/// Calls `then` with what `from` gives, read on a thread of its own: unpacking a sheet takes
/// about as long as a fifth of reading it, which need not wait.
pub fn ahead<T>(mut from: impl Read + Send, then: impl FnOnce(Ahead) -> T) -> T {
    let (send, blocks) = sync_channel(4);
    std::thread::scope(|threads| {
        threads.spawn(move || loop {
            let mut block = vec![0; 128 << 10];
            let read = from.read(&mut block);
            let last = !matches!(read, Ok(n) if n > 0);
            // Nothing is received once the reader has what it wants.
            if send.send(read.map(|n| (block, n))).is_err() || last {
                return;
            }
        });
        then(Ahead { blocks, block: vec![], filled: 0, at: 0 })
    })
}

pub struct Ahead {
    blocks: Receiver<std::io::Result<(Vec<u8>, usize)>>,
    block: Vec<u8>,
    filled: usize,
    at: usize,
}

impl Read for Ahead {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.at == self.filled {
            // The thread is gone after the last block.
            let Ok(next) = self.blocks.recv() else { return Ok(0) };
            (self.block, self.filled) = next?;
            self.at = 0;
        }
        let n = out.len().min(self.filled - self.at);
        out[..n].copy_from_slice(&self.block[self.at..self.at + n]);
        self.at += n;
        Ok(n)
    }
}
