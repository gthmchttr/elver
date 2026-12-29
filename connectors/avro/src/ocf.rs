//! The object container file framing: header, blocks and sync markers. The schema and the rows
//! are the library's work; where the blocks are is ours, so that lanes can read them in parallel
//! and a file in a store is not downloaded whole to count its rows.

use crate::config::Codec;
use elver_files::handle::Handle;
use elver_sdk::{Error, ErrorClass, Result};
use std::io::{Read, Write};

pub const MAGIC: &[u8; 4] = b"Obj\x01";
/// A schema larger than this is not one.
const MAX_SCHEMA: u64 = 64 << 20;
const MAX_METADATA: usize = 1024;

pub fn bad(why: impl Into<String>) -> Error {
    Error::new(ErrorClass::BadData, why)
}

/// One block of rows: where its (compressed) data is, and how many rows it holds.
#[derive(Debug, Clone, Copy)]
pub struct Block {
    pub at: u64,
    pub size: u64,
    pub rows: u64,
    /// The number of its first row in the file, from 0.
    pub first: u64,
}

/// What the header of a file says.
#[derive(Debug, Clone)]
pub struct Header {
    pub schema: String,
    pub codec: Codec,
}

/// A file that was scanned: its header and where its blocks are.
#[derive(Debug, Clone)]
pub struct Index {
    pub header: Header,
    pub blocks: Vec<Block>,
    pub rows: u64,
}

/// Reading at a place, from a handle or from bytes in memory.
pub enum At<'a> {
    Handle(&'a Handle),
    Bytes(&'a [u8]),
}

impl At<'_> {
    fn read_at(&self, out: &mut [u8], at: u64) -> Result<usize> {
        match self {
            At::Handle(file) => Ok(file.read_at(out, at)?),
            At::Bytes(bytes) => {
                let start = usize::try_from(at).unwrap_or(usize::MAX).min(bytes.len());
                let n = out.len().min(bytes.len() - start);
                out[..n].copy_from_slice(&bytes[start..start + n]);
                Ok(n)
            }
        }
    }

    pub fn bytes(&self, at: u64, size: u64) -> Result<Vec<u8>> {
        let size = usize::try_from(size).map_err(|_| bad("a block is too large"))?;
        let mut out = vec![0; size];
        let mut done = 0;
        while done < size {
            let n = self.read_at(&mut out[done..], at + done as u64)?;
            if n == 0 {
                return Err(bad("the file ends in the middle of a block"));
            }
            done += n;
        }
        Ok(out)
    }
}

struct Cursor<'a> {
    at: At<'a>,
    pos: u64,
    /// Where the file ends, if that is known.
    end: Option<u64>,
}

impl Cursor<'_> {
    fn exact(&mut self, out: &mut [u8], what: &str) -> Result<()> {
        let mut done = 0;
        while done < out.len() {
            let n = self.at.read_at(&mut out[done..], self.pos + done as u64)?;
            if n == 0 {
                return Err(bad(format!("the file ends in the middle of {what}")));
            }
            done += n;
        }
        self.pos += out.len() as u64;
        Ok(())
    }

    fn byte(&mut self) -> Result<Option<u8>> {
        if self.end.is_some_and(|end| self.pos >= end) {
            return Ok(None);
        }
        let mut one = [0];
        match self.at.read_at(&mut one, self.pos)? {
            0 => Ok(None),
            _ => {
                self.pos += 1;
                Ok(Some(one[0]))
            }
        }
    }

    /// An Avro long: zigzag varint.
    fn long(&mut self, what: &str) -> Result<i64> {
        let mut value: u64 = 0;
        for i in 0..10 {
            let byte = self
                .byte()?
                .ok_or_else(|| bad(format!("the file ends in the middle of {what}")))?;
            value |= u64::from(byte & 0x7f) << (7 * i.min(9));
            if byte & 0x80 == 0 {
                if i == 9 && byte > 1 {
                    return Err(bad(format!("{what} is not a number Avro can hold")));
                }
                return Ok(((value >> 1) as i64) ^ -((value & 1) as i64));
            }
        }
        Err(bad(format!("{what} is not a number Avro can hold")))
    }

    fn sized(&mut self, most: u64, what: &str) -> Result<Vec<u8>> {
        let size = self.long(what)?;
        let size = u64::try_from(size).map_err(|_| bad(format!("{what} has a negative size")))?;
        if size > most {
            return Err(bad(format!("{what} is larger than {} MB", most >> 20)));
        }
        if self.end.is_some_and(|end| self.pos + size > end) {
            return Err(bad(format!("the file ends in the middle of {what}")));
        }
        let out = self.at.bytes(self.pos, size)?;
        self.pos += size;
        Ok(out)
    }

    fn text(&mut self, most: u64, what: &str) -> Result<String> {
        let bytes = self.sized(most, what)?;
        String::from_utf8(bytes).map_err(|_| bad(format!("{what} is not valid UTF-8")))
    }
}

/// Scans a file: its header, and where every block is. Block data is not read, only skipped, and
/// every sync marker is checked, so a torn file is found here and not halfway through a load.
pub fn scan(at: At<'_>, size: Option<u64>) -> Result<Index> {
    let mut cursor = Cursor { at, pos: 0, end: size };
    let mut magic = [0; 4];
    cursor.exact(&mut magic, "the header").map_err(|_| {
        bad("not an Avro file: it does not begin with the Avro magic, or it is empty")
    })?;
    if &magic != MAGIC {
        return Err(bad("not an Avro file: it does not begin with the Avro magic"));
    }
    let mut schema = None;
    let mut codec = None;
    let mut entries = 0;
    loop {
        let count = cursor.long("the header")?;
        if count == 0 {
            break;
        }
        if count < 0 {
            // The byte size of the block of entries follows, and says nothing new.
            cursor.long("the header")?;
        }
        for _ in 0..count.unsigned_abs() {
            entries += 1;
            if entries > MAX_METADATA {
                return Err(bad("the header has too many entries"));
            }
            let key = cursor.text(1 << 20, "a header key")?;
            let value = cursor.sized(MAX_SCHEMA, "a header value")?;
            match key.as_str() {
                "avro.schema" => {
                    schema = Some(
                        String::from_utf8(value)
                            .map_err(|_| bad("the schema in the header is not valid UTF-8"))?,
                    );
                }
                "avro.codec" => {
                    codec = Some(
                        String::from_utf8(value)
                            .map_err(|_| bad("the codec in the header is not valid UTF-8"))?,
                    );
                }
                _ => {}
            }
        }
    }
    let schema = schema.ok_or_else(|| bad("the header has no avro.schema"))?;
    if codec.as_deref() == Some("bzip2") {
        return Err(bad(
            "the file is compressed with bzip2, which this connector does not read yet: \
             write it with deflate, snappy, zstandard or xz",
        ));
    }
    let codec = Codec::of_header(codec.as_deref()).ok_or_else(|| {
        bad(format!(
            "the file is compressed with {:?}, which this connector cannot read",
            codec.as_deref().unwrap_or_default()
        ))
    })?;
    let mut sync = [0; 16];
    cursor.exact(&mut sync, "the header")?;
    let header = Header { schema, codec };

    let (mut blocks, mut rows) = (vec![], 0u64);
    loop {
        if cursor.end.is_some_and(|end| cursor.pos >= end) {
            break;
        }
        // One byte first, so that a file that just ends is not an error.
        let Some(first) = cursor.byte()? else { break };
        cursor.pos -= 1;
        let _ = first;
        let count = cursor.long("a block")?;
        if count <= 0 {
            return Err(bad("a block says it has no rows, or a negative number of them"));
        }
        let size = cursor.long("a block")?;
        let size = u64::try_from(size).map_err(|_| bad("a block has a negative size"))?;
        let at = cursor.pos;
        if cursor.end.is_some_and(|end| at + size + 16 > end) {
            return Err(bad("the file ends in the middle of a block"));
        }
        cursor.pos += size;
        let mut marker = [0; 16];
        cursor.exact(&mut marker, "a block")?;
        if marker != sync {
            return Err(bad("a block does not end with the sync marker of the header"));
        }
        blocks.push(Block { at, size, rows: count as u64, first: rows });
        rows += count as u64;
    }
    Ok(Index { header, blocks, rows })
}

/// A whole file compressed with gzip or zstd, decompressed. `None` if it is neither, by content.
pub fn whole(file: &Handle) -> Result<Option<Vec<u8>>> {
    let mut magic = [0; 4];
    let n = file.read_at(&mut magic, 0)?;
    let gzip = magic[..n].starts_with(&[0x1f, 0x8b]);
    let zstd = magic[..n].starts_with(&[0x28, 0xb5, 0x2f, 0xfd]);
    if !gzip && !zstd {
        return Ok(None);
    }
    let input = file.reader(0..u64::MAX);
    let mut out = vec![];
    let read = if gzip {
        flate2::read::MultiGzDecoder::new(input).read_to_end(&mut out)
    } else {
        zstd::Decoder::new(input)?.read_to_end(&mut out)
    };
    read.map_err(|e| bad(format!("the file cannot be decompressed: {e}")))?;
    Ok(Some(out))
}

fn put_long(out: &mut Vec<u8>, value: i64) {
    let mut value = ((value << 1) ^ (value >> 63)) as u64;
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_long(out, bytes.len() as i64);
    out.extend_from_slice(bytes);
}

/// The header of a new file, with this schema and codec.
pub fn header(schema: &str, codec: Codec, sync: &[u8; 16]) -> Vec<u8> {
    let mut out = MAGIC.to_vec();
    let entries: Vec<(&str, &[u8])> = match codec.header_name() {
        Some(name) => vec![
            ("avro.schema", schema.as_bytes()),
            ("avro.codec", name.as_bytes()),
            ("created-by", PROGRAM.as_bytes()),
        ],
        None => vec![("avro.schema", schema.as_bytes()), ("created-by", PROGRAM.as_bytes())],
    };
    put_long(&mut out, entries.len() as i64);
    for (key, value) in entries {
        put_bytes(&mut out, key.as_bytes());
        put_bytes(&mut out, value);
    }
    put_long(&mut out, 0);
    out.extend_from_slice(sync);
    out
}

const PROGRAM: &str = concat!("elver-connector-avro ", env!("CARGO_PKG_VERSION"));

/// One block: count, size, the data compressed with `codec`, and the sync marker.
pub fn block(
    out: &mut impl Write,
    codec: Codec,
    sync: &[u8; 16],
    rows: u64,
    data: &[u8],
) -> Result<u64> {
    let mut data = data.to_vec();
    codec.library().compress(&mut data).map_err(crate::failed)?;
    let mut head = vec![];
    put_long(&mut head, rows as i64);
    put_long(&mut head, data.len() as i64);
    out.write_all(&head)?;
    out.write_all(&data)?;
    out.write_all(sync)?;
    Ok((head.len() + data.len() + 16) as u64)
}

/// The rows of a block, decompressed.
pub fn unblock(codec: Codec, data: Vec<u8>) -> Result<Vec<u8>> {
    let mut data = data;
    codec
        .library()
        .decompress(&mut data)
        .map_err(|e| bad(format!("a block cannot be decompressed: {e}")))?;
    Ok(data)
}

/// A sync marker that other files will not have.
pub fn sync() -> [u8; 16] {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    let mut state = time ^ (u64::from(std::process::id()) << 32) ^ NEXT.fetch_add(1, Relaxed);
    let mut out = [0; 16];
    for chunk in out.chunks_mut(8) {
        // SplitMix64.
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        chunk.copy_from_slice(&(z ^ (z >> 31)).to_le_bytes()[..chunk.len()]);
    }
    out
}

/// One block whose data is already compressed with the file's codec, copied as it is.
pub fn raw_block(out: &mut impl Write, sync: &[u8; 16], rows: u64, data: &[u8]) -> Result<u64> {
    let mut head = vec![];
    put_long(&mut head, rows as i64);
    put_long(&mut head, data.len() as i64);
    out.write_all(&head)?;
    out.write_all(data)?;
    out.write_all(sync)?;
    Ok((head.len() + data.len() + 16) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(schema: &str, codec: Codec, blocks: &[(u64, &[u8])]) -> Vec<u8> {
        let sync = [7; 16];
        let mut out = header(schema, codec, &sync);
        for (rows, data) in blocks {
            block(&mut out, codec, &sync, *rows, data).unwrap();
        }
        out
    }

    #[test]
    fn scan_round_trip() {
        let data = file(
            r#"{"type":"record","name":"r","fields":[]}"#,
            Codec::Snappy,
            &[(2, b"abcd"), (1, b"e")],
        );
        let index = scan(At::Bytes(&data), Some(data.len() as u64)).unwrap();
        assert_eq!(index.rows, 3);
        assert_eq!(index.blocks.len(), 2);
        assert_eq!(index.blocks[1].first, 2);
        assert_eq!(index.header.codec, Codec::Snappy);
        let block = index.blocks[0];
        let raw = At::Bytes(&data).bytes(block.at, block.size).unwrap();
        assert_eq!(unblock(Codec::Snappy, raw).unwrap(), b"abcd");
        // Header only: no rows, still a file.
        let empty = file(r#"{"type":"record","name":"r","fields":[]}"#, Codec::None, &[]);
        assert_eq!(scan(At::Bytes(&empty), None).unwrap().rows, 0);
    }

    #[test]
    fn scan_refuses() {
        assert!(scan(At::Bytes(&[]), Some(0)).is_err());
        assert!(scan(At::Bytes(b"nope"), Some(4)).is_err());
        // No schema in the header.
        let mut out = MAGIC.to_vec();
        put_long(&mut out, 0);
        out.extend_from_slice(&[0; 16]);
        assert!(scan(At::Bytes(&out), None).is_err());
        // A block with no rows, and one with a negative size.
        let sync = [3; 16];
        let mut out = header(r#"{"type":"record","name":"r","fields":[]}"#, Codec::None, &sync);
        put_long(&mut out, 0);
        put_long(&mut out, 0);
        out.extend_from_slice(&sync);
        assert!(scan(At::Bytes(&out), None).is_err());
        let mut out = header(r#"{"type":"record","name":"r","fields":[]}"#, Codec::None, &sync);
        put_long(&mut out, 1);
        put_long(&mut out, -1);
        out.extend_from_slice(&sync);
        assert!(scan(At::Bytes(&out), None).is_err());
        // Truncated in the header and in a block.
        let good = file(r#"{"type":"record","name":"r","fields":[]}"#, Codec::None, &[(1, b"x")]);
        assert!(scan(At::Bytes(&good[..10]), None).is_err());
        assert!(scan(At::Bytes(&good[..good.len() - 3]), None).is_err());
        assert!(At::Bytes(&good).bytes(0, good.len() as u64 + 1).is_err());
        assert!(unblock(Codec::Snappy, vec![1, 2]).is_err());
    }

    #[test]
    fn metadata_in_blocks() {
        // A negative count, with the byte size after it, as some writers make.
        let sync = [9; 16];
        let mut entries = vec![];
        put_bytes(&mut entries, b"avro.schema");
        put_bytes(&mut entries, br#"{"type":"record","name":"r","fields":[]}"#);
        put_bytes(&mut entries, b"other");
        put_bytes(&mut entries, b"ignored");
        let mut out = MAGIC.to_vec();
        put_long(&mut out, -2);
        put_long(&mut out, entries.len() as i64);
        out.extend_from_slice(&entries);
        put_long(&mut out, 0);
        out.extend_from_slice(&sync);
        let index = scan(At::Bytes(&out), None).unwrap();
        assert_eq!(index.header.codec, Codec::None);
    }

    #[test]
    fn sync_markers_differ() {
        assert_ne!(sync(), sync());
    }
}
