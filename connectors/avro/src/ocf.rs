//! The object container file framing: header, blocks and sync markers. The schema and the rows
//! are the library's work; where the blocks are is ours, so that lanes can read them in parallel
//! and a file in a store is not downloaded whole to count its rows.

use crate::config::Codec;
use elver_files::handle::Handle;
use elver_sdk::{Error, ErrorClass, Result};
use std::io::{BufRead, BufReader, Read, Write};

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
    /// The file is compressed as a whole.
    pub packed: bool,
}

/// A block larger than this, compressed or not, is not loaded. Writers make blocks of some
/// kilobytes to some megabytes, and one of the connector's ends at 16 MB.
pub const MAX_BLOCK: u64 = 256 << 20;
/// Rows without a single byte, such as rows of nulls only, that one block may have.
const MAX_EMPTY_ROWS: u64 = 16 << 20;
/// What is read at once where the file is on a disk or in a store.
const WINDOW: usize = 8 << 10;

/// A file read from front to back.
enum Input<'a> {
    /// Where it lies, so that what is not wanted is not read.
    Plain { file: &'a Handle, at: u64, end: u64, window: Vec<u8>, window_at: u64 },
    /// Compressed as a whole, and decompressed as it is read.
    Packed(BufReader<Box<dyn Read + 'a>>),
}

/// A decompressor fails on bad data. Errors of the file or the store stay what they are.
fn packed(e: std::io::Error) -> Error {
    match e.get_ref().is_some_and(|inner| inner.is::<Error>()) {
        true => e.into(),
        false => bad(format!("the file cannot be decompressed: {e}")),
    }
}

fn short(what: &str) -> Error {
    bad(format!("the file ends in the middle of {what}"))
}

impl<'a> Input<'a> {
    /// A file compressed with gzip or zstd is known by its content, whatever its name.
    fn open(file: &'a Handle, size: u64) -> Result<Self> {
        let mut magic = [0; 4];
        let n = file.read_at(&mut magic, 0)?;
        let gzip = magic[..n].starts_with(&[0x1f, 0x8b]);
        let zstd = magic[..n].starts_with(&[0x28, 0xb5, 0x2f, 0xfd]);
        if !gzip && !zstd {
            let (end, window) = (file.size(size), vec![]);
            return Ok(Self::Plain { file, at: 0, end, window, window_at: 0 });
        }
        let input = file.reader(0..u64::MAX);
        let decompressed: Box<dyn Read> = if gzip {
            Box::new(flate2::read::MultiGzDecoder::new(input))
        } else {
            Box::new(zstd::Decoder::new(input)?)
        };
        Ok(Self::Packed(BufReader::with_capacity(64 << 10, decompressed)))
    }

    fn is_packed(&self) -> bool {
        matches!(self, Self::Packed(_))
    }

    /// Where the next byte is, in the file as it is decompressed.
    fn at(&self) -> u64 {
        match self {
            Self::Plain { at, .. } => *at,
            Self::Packed(_) => 0,
        }
    }

    /// Some of what comes next, nothing at the end.
    fn fill(&mut self) -> Result<&[u8]> {
        match self {
            Self::Plain { file, at, end, window, window_at } => {
                if *at >= *end {
                    return Ok(&[]);
                }
                if *at < *window_at || *at >= *window_at + window.len() as u64 {
                    window.resize((*end - *at).min(WINDOW as u64) as usize, 0);
                    let n = file.read_at(window, *at)?;
                    window.truncate(n);
                    *window_at = *at;
                }
                Ok(&window[((*at - *window_at) as usize).min(window.len())..])
            }
            Self::Packed(read) => read.fill_buf().map_err(packed),
        }
    }

    fn consume(&mut self, n: usize) {
        match self {
            Self::Plain { at, .. } => *at += n as u64,
            Self::Packed(read) => read.consume(n),
        }
    }

    fn byte(&mut self, what: &str) -> Result<u8> {
        let byte = *self.fill()?.first().ok_or_else(|| short(what))?;
        self.consume(1);
        Ok(byte)
    }

    fn exact(&mut self, out: &mut [u8], what: &str) -> Result<()> {
        let mut done = 0;
        while done < out.len() {
            let some = self.fill()?;
            if some.is_empty() {
                return Err(short(what));
            }
            let n = some.len().min(out.len() - done);
            out[done..done + n].copy_from_slice(&some[..n]);
            self.consume(n);
            done += n;
        }
        Ok(())
    }

    /// An Avro long: zigzag varint.
    fn long(&mut self, what: &str) -> Result<i64> {
        let mut value: u64 = 0;
        for i in 0..10 {
            let byte = self.byte(what)?;
            value |= u64::from(byte & 0x7f) << (7 * i);
            if byte & 0x80 == 0 {
                if i == 9 && byte > 1 {
                    break;
                }
                return Ok(((value >> 1) as i64) ^ -((value & 1) as i64));
            }
        }
        Err(bad(format!("{what} is not a number Avro can hold")))
    }

    fn length(&mut self, most: u64, what: &str) -> Result<u64> {
        let size = self.long(what)?;
        let size = u64::try_from(size).map_err(|_| bad(format!("{what} has a negative size")))?;
        if size > most {
            return Err(bad(format!("{what} is larger than {} MB", most >> 20)));
        }
        if let Self::Plain { at, end, .. } = self {
            if size > end.saturating_sub(*at) {
                return Err(short(what));
            }
        }
        Ok(size)
    }

    /// The next `size` bytes. No memory is taken for bytes the file does not have.
    fn data(&mut self, size: u64, what: &str) -> Result<Vec<u8>> {
        let mut out = vec![];
        match self {
            Self::Plain { file, at, .. } => {
                out.resize(size as usize, 0);
                let mut done = 0;
                while done < out.len() {
                    match file.read_at(&mut out[done..], *at + done as u64)? {
                        0 => return Err(short(what)),
                        n => done += n,
                    }
                }
                *at += size;
            }
            Self::Packed(read) => {
                read.take(size).read_to_end(&mut out).map_err(packed)?;
                if out.len() as u64 != size {
                    return Err(short(what));
                }
            }
        }
        Ok(out)
    }

    fn skip(&mut self, size: u64, what: &str) -> Result<()> {
        match self {
            Self::Plain { at, .. } => *at += size,
            Self::Packed(read) => {
                let skipped = std::io::copy(&mut read.take(size), &mut std::io::sink());
                if skipped.map_err(packed)? != size {
                    return Err(short(what));
                }
            }
        }
        Ok(())
    }

    fn sized(&mut self, most: u64, what: &str) -> Result<Vec<u8>> {
        let size = self.length(most, what)?;
        self.data(size, what)
    }

    /// The header of a file, and the marker that ends each of its blocks.
    fn header(&mut self) -> Result<(Header, [u8; 16])> {
        let mut magic = [0; 4];
        self.exact(&mut magic, "the header").map_err(|e| match e.class {
            ErrorClass::BadData => {
                bad("not an Avro file: it does not begin with the Avro magic, or it is empty")
            }
            _ => e,
        })?;
        if &magic != MAGIC {
            return Err(bad("not an Avro file: it does not begin with the Avro magic"));
        }
        let mut schema = None;
        let mut codec = None;
        let mut entries = 0;
        loop {
            let count = self.long("the header")?;
            if count == 0 {
                break;
            }
            if count < 0 {
                // The byte size of the block of entries follows, and says nothing new.
                self.long("the header")?;
            }
            for _ in 0..count.unsigned_abs() {
                entries += 1;
                if entries > MAX_METADATA {
                    return Err(bad("the header has too many entries"));
                }
                let key = self.sized(1 << 20, "a header key")?;
                let value = self.sized(MAX_SCHEMA, "a header value")?;
                let text = |value| {
                    String::from_utf8(value).map_err(|_| bad("the header is not valid UTF-8"))
                };
                match &key[..] {
                    b"avro.schema" => schema = Some(text(value)?),
                    b"avro.codec" => codec = Some(text(value)?),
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
        self.exact(&mut sync, "the header")?;
        Ok((Header { schema, codec }, sync))
    }

    /// How many rows the next block has and its size, or `None` where the file ends.
    fn block(&mut self) -> Result<Option<(u64, u64)>> {
        if self.fill()?.is_empty() {
            return Ok(None);
        }
        let rows = self.long("a block")?;
        if rows <= 0 {
            return Err(bad("a block says it has no rows, or a negative number of them"));
        }
        Ok(Some((rows as u64, self.length(MAX_BLOCK, "a block")?)))
    }

    /// The rows of a block that was found when the file was scanned, decompressed. `sync` is
    /// given where the file is read from its start on.
    fn again(&mut self, index: &Index, sync: Option<&[u8; 16]>, block: &Block) -> Result<Vec<u8>> {
        let changed = || bad("the file changed while it was read");
        let data = match sync {
            Some(sync) => {
                if self.block()? != Some((block.rows, block.size)) {
                    return Err(changed());
                }
                let data = self.data(block.size, "a block")?;
                self.marker(sync)?;
                data
            }
            None => {
                let Self::Plain { at, .. } = self else { return Err(changed()) };
                *at = block.at;
                self.data(block.size, "a block")?
            }
        };
        let data = unblock(index.header.codec, data)?;
        if block.rows > data.len() as u64 + MAX_EMPTY_ROWS {
            return Err(bad("a block claims more rows than it holds"));
        }
        Ok(data)
    }

    fn marker(&mut self, sync: &[u8; 16]) -> Result<()> {
        let mut marker = [0; 16];
        self.exact(&mut marker, "a block")?;
        match marker == *sync {
            true => Ok(()),
            false => Err(bad("a block does not end with the sync marker of the header")),
        }
    }
}

/// Scans a file: its header, and where every block is. Block data is not kept, only stepped
/// over, and every sync marker is checked, so a torn file is found here and not halfway
/// through a load.
pub fn scan(file: &Handle, size: u64) -> Result<Index> {
    let mut input = Input::open(file, size)?;
    let (header, sync) = input.header()?;
    let (mut blocks, mut rows) = (vec![], 0u64);
    while let Some((count, size)) = input.block()? {
        blocks.push(Block { at: input.at(), size, rows: count, first: rows });
        input.skip(size, "a block")?;
        input.marker(&sync)?;
        rows = rows.checked_add(count).ok_or_else(|| bad("the file claims too many rows"))?;
    }
    Ok(Index { header, blocks, rows, packed: input.is_packed() })
}

/// Calls `each` with the rows of some blocks of a scanned file, decompressed. A file that is
/// compressed as a whole can only be read from its start, so for one that must be all blocks.
pub fn read(
    file: &Handle,
    name: &str,
    size: u64,
    index: &Index,
    blocks: std::ops::Range<usize>,
    mut each: impl FnMut(&Block, Vec<u8>) -> Result<()>,
) -> Result<()> {
    // Errors of `each` say where they are themselves.
    let named = |e: Error| e.context(name);
    let mut input = Input::open(file, size).map_err(named)?;
    let sync = match index.packed {
        true => Some(input.header().map_err(named)?.1),
        false => None,
    };
    for block in &index.blocks[blocks] {
        let data = input.again(index, sync.as_ref(), block).map_err(named)?;
        each(block, data)?;
    }
    Ok(())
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

/// Compresses the rows of a block in place.
pub fn compress(codec: Codec, data: &mut Vec<u8>) -> Result<()> {
    codec.library().compress(data).map_err(elver_avro::failed)
}

/// The rows of a block, decompressed.
pub fn unblock(codec: Codec, data: Vec<u8>) -> Result<Vec<u8>> {
    let mut data = data;
    codec.library().decompress(&mut data).map_err(|e| {
        // The library's words for this are about its own settings.
        match e.to_string().contains("max_allocation_bytes") {
            true => bad(format!("a block is larger than {} MB, decompressed", MAX_BLOCK >> 20)),
            false => bad(format!("a block cannot be decompressed: {e}")),
        }
    })?;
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

/// One block: count, size, the data, already compressed with the file's codec, and the sync
/// marker.
pub fn block(out: &mut impl Write, sync: &[u8; 16], rows: u64, data: &[u8]) -> Result<u64> {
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
            let mut data = data.to_vec();
            compress(codec, &mut data).unwrap();
            block(&mut out, &sync, *rows, &data).unwrap();
        }
        out
    }

    fn scanned(data: &[u8]) -> Result<Index> {
        scan(&Handle::Memory(data.to_vec().into()), data.len() as u64)
    }

    #[test]
    fn scan_round_trip() {
        let data = file(
            r#"{"type":"record","name":"r","fields":[]}"#,
            Codec::Snappy,
            &[(2, b"abcd"), (1, b"e")],
        );
        let index = scanned(&data).unwrap();
        assert_eq!(index.rows, 3);
        assert_eq!(index.blocks.len(), 2);
        assert_eq!(index.blocks[1].first, 2);
        assert_eq!(index.header.codec, Codec::Snappy);
        let mut got = vec![];
        let file_of = Handle::Memory(data.clone().into());
        read(&file_of, "t", data.len() as u64, &index, 0..2, |block, rows| {
            got.push((block.rows, rows));
            Ok(())
        })
        .unwrap();
        assert_eq!(got, [(2, b"abcd".to_vec()), (1, b"e".to_vec())]);
        // Header only: no rows, still a file.
        let empty = file(r#"{"type":"record","name":"r","fields":[]}"#, Codec::None, &[]);
        assert_eq!(scanned(&empty).unwrap().rows, 0);
    }

    #[test]
    fn scan_refuses() {
        assert!(scanned(&[]).is_err());
        assert!(scanned(b"nope").is_err());
        // No schema in the header.
        let mut out = MAGIC.to_vec();
        put_long(&mut out, 0);
        out.extend_from_slice(&[0; 16]);
        assert!(scanned(&out).is_err());
        // A block with no rows, and one with a negative size.
        let sync = [3; 16];
        let mut out = header(r#"{"type":"record","name":"r","fields":[]}"#, Codec::None, &sync);
        put_long(&mut out, 0);
        put_long(&mut out, 0);
        out.extend_from_slice(&sync);
        assert!(scanned(&out).is_err());
        let mut out = header(r#"{"type":"record","name":"r","fields":[]}"#, Codec::None, &sync);
        put_long(&mut out, 1);
        put_long(&mut out, -1);
        out.extend_from_slice(&sync);
        assert!(scanned(&out).is_err());
        // Truncated in the header and in a block.
        let good = file(r#"{"type":"record","name":"r","fields":[]}"#, Codec::None, &[(1, b"x")]);
        assert!(scanned(&good[..10]).is_err());
        assert!(scanned(&good[..good.len() - 3]).is_err());
        // Rows that take no bytes, more than any block holds.
        let many =
            file(r#"{"type":"record","name":"r","fields":[]}"#, Codec::None, &[(1 << 60, b"")]);
        let index = scanned(&many).unwrap();
        let handle = Handle::Memory(many.clone().into());
        let refused = read(&handle, "t", many.len() as u64, &index, 0..1, |_, _| Ok(()));
        assert!(refused.unwrap_err().message.contains("more rows than it holds"));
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
        let index = scanned(&out).unwrap();
        assert_eq!(index.header.codec, Codec::None);
    }

    #[test]
    fn sync_markers_differ() {
        assert_ne!(sync(), sync());
    }
}
