//! What is in one file: its schema and where each batch is, without reading the batches.
//!
//! Both IPC formats are reduced to the same list of events. The file format says where its
//! dictionary and record batches are in the footer; the stream format is walked message by
//! message, reading only the small headers and stepping over the bodies. Either way the rows of
//! each batch are known, batches can be read in any order and in parallel, and a dictionary that
//! a stream replaces part-way through is applied to the batches after it, as it should be.

use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::FileDecoder;
use arrow::ipc::{root_as_footer, root_as_message, Block, MessageHeader, MetadataVersion};
use elver_files::handle::Handle;
use elver_sdk::arrow::buffer::Buffer;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::ErrorClass;
use elver_sdk::{Error, Result};
use std::sync::Arc;

const MAGIC: &[u8] = b"ARROW1";
const CONTINUATION: [u8; 4] = [0xff; 4];
/// A header larger than this is not a header; it also bounds what a corrupt file makes us read.
const MAX_HEADER: u64 = 64 << 20;

fn bad(why: impl Into<String>) -> Error {
    Error::new(ErrorClass::BadData, why)
}

/// Where one message is: its header (with the length in front of it) and then its body.
#[derive(Debug, Clone, Copy)]
pub struct At {
    pub offset: u64,
    pub header: u64,
    pub body: u64,
}

impl At {
    fn block(&self) -> Block {
        Block::new(self.offset as i64, self.header as i32, self.body as i64)
    }
    pub fn bytes(&self) -> u64 {
        self.header + self.body
    }
}

#[derive(Debug, Clone, Copy)]
pub enum Event {
    Dictionary(At),
    Batch(At, u64),
}

/// One file, looked at.
#[derive(Debug, Clone)]
pub struct Input {
    pub schema: SchemaRef,
    pub version: MetadataVersion,
    pub events: Vec<Event>,
    pub rows: u64,
}

impl Input {
    /// The batches, as the event they are, the row they begin at, and how many rows they have.
    pub fn batches(&self) -> Vec<(usize, u64, u64, u64)> {
        let mut out = vec![];
        let mut row = 0;
        for (i, event) in self.events.iter().enumerate() {
            if let Event::Batch(at, rows) = event {
                out.push((i, row, *rows, at.bytes()));
                row += rows;
            }
        }
        out
    }

    pub fn look(handle: &Handle, size: u64) -> Result<Self> {
        handle.in_parts("Arrow")?;
        if size == 0 {
            return Err(bad("the file is empty, so it is not an Arrow file"));
        }
        let head = read(handle, 0, size.min(8))?;
        if head.starts_with(&[0x1f, 0x8b]) || head.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
            return Err(bad("the file is compressed as a whole, which Arrow files are not: \
                 decompress it, or write it with compression inside the file"));
        }
        if head.starts_with(MAGIC) {
            Self::file(handle, size)
        } else {
            Self::stream(handle, size)
        }
    }

    fn file(handle: &Handle, size: u64) -> Result<Self> {
        // Magic, the schema message, the batches, the end of the stream, the footer, its length
        // and the magic again.
        if size < 18 {
            return Err(bad("the file is too short to be an Arrow file"));
        }
        let tail = read(handle, size - 10, 10)?;
        if &tail[4..] != MAGIC {
            return Err(bad("the file does not end as an Arrow file does; it may be cut short"));
        }
        let footer = i32::from_le_bytes(tail[..4].try_into().unwrap());
        let footer = u64::try_from(footer).map_err(|_| bad("the footer length is negative"))?;
        if footer > MAX_HEADER || footer + 10 > size {
            return Err(bad("the footer length does not fit in the file; it may be cut short"));
        }
        let at = size - 10 - footer;
        let bytes = read(handle, at, footer)?;
        let footer =
            root_as_footer(&bytes).map_err(|e| bad(format!("the footer cannot be read: {e}")))?;
        let schema = footer.schema().ok_or_else(|| bad("the footer has no schema"))?;
        if !schema.endianness().equals_to_target_endianness() {
            return Err(bad("the file was written on a machine with the other byte order"));
        }
        let schema = arrow::ipc::convert::try_fb_to_schema(schema)
            .map_err(|e| bad(format!("the schema cannot be read: {e}")))?;
        let mut events = vec![];
        let mut rows = 0;
        // What the messages say counts. pyarrow can give the footer a later version than them.
        let mut version = None;
        let dictionaries = footer.dictionaries().map(|d| d.iter().collect::<Vec<_>>());
        for block in dictionaries.unwrap_or_default() {
            let place = place(block, at)?;
            let header = header(handle, &place)?;
            if !matches!(header.kind, Header::Dictionary) {
                return Err(bad("a dictionary in the footer is not a dictionary"));
            }
            version.get_or_insert(header.version);
            events.push(Event::Dictionary(place));
        }
        let batches = footer.recordBatches().map(|b| b.iter().collect::<Vec<_>>());
        for block in batches.unwrap_or_default() {
            let place = place(block, at)?;
            let header = header(handle, &place)?;
            let Header::Batch(n) = header.kind else {
                return Err(bad("a batch in the footer is not a record batch"));
            };
            version.get_or_insert(header.version);
            rows += n;
            events.push(Event::Batch(place, n));
        }
        let version = version.unwrap_or(footer.version());
        Ok(Self { schema: Arc::new(schema), version, events, rows })
    }

    fn stream(handle: &Handle, size: u64) -> Result<Self> {
        let (mut schema, mut version, mut events, mut rows) = (None, None, vec![], 0);
        let (mut at, mut ended) = (0, false);
        while at < size {
            let (place, header) = match message(handle, at, size)? {
                Message::Is(place, header) => (place, header),
                // The end of the stream: only padding may follow its marker.
                Message::End(marker) => {
                    let rest = read(handle, at + marker, size - at - marker)?;
                    if rest.iter().any(|b| *b != 0) {
                        return Err(bad("there is more in the file after the end of the stream"));
                    }
                    ended = true;
                    break;
                }
            };
            version.get_or_insert(header.version);
            match header.kind {
                Header::Schema(found) => {
                    match &schema {
                        None => schema = Some(found),
                        // The columns of a stream are fixed when it is opened, so a stream that
                        // changes them part-way cannot be loaded as one stream.
                        Some(old) if *old != found => {
                            return Err(Error::new(
                                ErrorClass::Schema,
                                "the schema changes part-way through the file; split it where it \
                                 changes and load the parts as separate streams",
                            ));
                        }
                        Some(_) => {}
                    }
                }
                Header::Dictionary => {
                    if schema.is_none() {
                        return Err(bad("a dictionary comes before the schema"));
                    }
                    events.push(Event::Dictionary(place));
                }
                Header::Batch(n) => {
                    if schema.is_none() {
                        return Err(bad("a batch comes before the schema"));
                    }
                    rows += n;
                    events.push(Event::Batch(place, n));
                }
                Header::Other(other) => {
                    return Err(bad(format!(
                        "the file holds {other:?}, which is not a table of rows"
                    )));
                }
            }
            at = place.offset + place.bytes();
            at = at.div_ceil(8) * 8;
            if at > size {
                return Err(bad("the file ends in the middle of a batch; it may be cut short"));
            }
        }
        let schema = schema.ok_or_else(|| bad("the file has no schema, so it is not Arrow"))?;
        // Writers may leave the end out, so this cannot be refused.
        if !ended {
            eprintln!(
                "a stream has no end marker: if it was cut between two batches, rows are missing"
            );
        }
        Ok(Self {
            schema: Arc::new(schema),
            version: version.unwrap_or(MetadataVersion::V5),
            events,
            rows,
        })
    }

    /// Reads the batches of `events` (a range of event numbers), applying the dictionaries that
    /// come before and among them. `projection` is the columns wanted, in the order wanted.
    pub fn read(
        &self,
        handle: &Handle,
        events: std::ops::Range<usize>,
        projection: Option<Vec<usize>>,
        mut each: impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        let mut decoder = FileDecoder::new(self.schema.clone(), self.version);
        if let Some(projection) = projection {
            decoder = decoder.with_projection(projection);
        }
        let apply = |decoder: &mut FileDecoder, at: &At| -> Result<()> {
            let buf = Buffer::from(read(handle, at.offset, at.bytes())?);
            decoder.read_dictionary(&at.block(), &buf).map_err(broken)
        };
        for event in &self.events[..events.start] {
            if let Event::Dictionary(at) = event {
                apply(&mut decoder, at)?;
            }
        }
        for event in &self.events[events] {
            match event {
                Event::Dictionary(at) => apply(&mut decoder, at)?,
                Event::Batch(at, _) => {
                    let buf = Buffer::from(read(handle, at.offset, at.bytes())?);
                    let batch = decoder.read_record_batch(&at.block(), &buf).map_err(broken)?;
                    let batch = batch.ok_or_else(|| bad("a batch is empty where rows were"))?;
                    each(batch)?;
                }
            }
        }
        Ok(())
    }
}

/// A batch the library cannot decode is not a good Arrow file, unless the system says otherwise.
pub fn broken(e: arrow::error::ArrowError) -> Error {
    use arrow::error::ArrowError;
    match e {
        ArrowError::IoError(_, inner) => Error::from(inner),
        other => bad(other.to_string()),
    }
}

fn count(rows: i64) -> Result<u64> {
    u64::try_from(rows).map_err(|_| bad("a batch says it has a negative number of rows"))
}

fn read(handle: &Handle, at: u64, len: u64) -> Result<Vec<u8>> {
    Ok(handle.bytes(at..at + len)?.to_vec())
}

fn place(block: &Block, before: u64) -> Result<At> {
    let (offset, header, body) = (block.offset(), block.metaDataLength(), block.bodyLength());
    let at = At {
        offset: u64::try_from(offset).map_err(|_| bad("a batch begins before the file"))?,
        header: u64::try_from(header).map_err(|_| bad("a batch header has a negative length"))?,
        body: u64::try_from(body).map_err(|_| bad("a batch body has a negative length"))?,
    };
    if at.offset + at.bytes() > before {
        return Err(bad("a batch in the footer reaches past it; the file may be cut short"));
    }
    Ok(at)
}

/// A message header, read into values of our own.
struct Parsed {
    version: MetadataVersion,
    kind: Header,
}

enum Header {
    Schema(arrow::datatypes::Schema),
    Dictionary,
    Batch(u64),
    Other(MessageHeader),
}

fn parse(bytes: &[u8]) -> Result<(Parsed, u64)> {
    // The length in front of the message, and the continuation marker before that in newer files.
    let rest = match bytes.get(..4) {
        Some(mark) if mark == CONTINUATION => bytes.get(8..),
        _ => bytes.get(4..),
    };
    let rest = rest.ok_or_else(|| bad("a message header is cut short"))?;
    let message =
        root_as_message(rest).map_err(|e| bad(format!("a message cannot be read: {e}")))?;
    let body = u64::try_from(message.bodyLength())
        .map_err(|_| bad("a batch body has a negative length"))?;
    let kind = match message.header_type() {
        MessageHeader::Schema => {
            let found = message.header_as_schema().ok_or_else(|| bad("no schema"))?;
            if !found.endianness().equals_to_target_endianness() {
                return Err(bad("the file was written on a machine with the other byte order"));
            }
            let found = arrow::ipc::convert::try_fb_to_schema(found)
                .map_err(|e| bad(format!("the schema cannot be read: {e}")))?;
            Header::Schema(found)
        }
        MessageHeader::DictionaryBatch => Header::Dictionary,
        MessageHeader::RecordBatch => {
            let batch =
                message.header_as_record_batch().ok_or_else(|| bad("a batch cannot be read"))?;
            Header::Batch(count(batch.length())?)
        }
        other => Header::Other(other),
    };
    Ok((Parsed { version: message.version(), kind }, body))
}

/// The header of the message at `place`, checked against the body the footer says it has.
fn header(handle: &Handle, place: &At) -> Result<Parsed> {
    if place.header > MAX_HEADER {
        return Err(bad("a batch header is implausibly large"));
    }
    let bytes = read(handle, place.offset, place.header)?;
    let (parsed, body) = parse(&bytes)?;
    if body != place.body {
        return Err(bad("a batch and the footer disagree about its size"));
    }
    Ok(parsed)
}

enum Message {
    /// Where it is, and its header.
    Is(At, Parsed),
    /// The marker of this many bytes that ends a stream.
    End(u64),
}

/// The message of a stream at `at`.
fn message(handle: &Handle, at: u64, size: u64) -> Result<Message> {
    let cut = || bad("the file ends in the middle of a message; it may be cut short");
    if size - at < 4 {
        return Err(cut());
    }
    let first = read(handle, at, 4)?;
    // Before Arrow 0.15 there was no continuation marker, only the length.
    let (prefix, length) = if first == CONTINUATION {
        if size - at < 8 {
            return Err(cut());
        }
        (8, i32::from_le_bytes(read(handle, at + 4, 4)?.try_into().unwrap()))
    } else {
        (4, i32::from_le_bytes(first.try_into().unwrap()))
    };
    if length == 0 {
        return Ok(Message::End(prefix));
    }
    let length = u64::try_from(length).map_err(|_| bad("a message has a negative length"))?;
    if length > MAX_HEADER || at + prefix + length > size {
        return Err(bad("a message reaches past the end of the file; it may be cut short"));
    }
    // The header is padded to a multiple of eight, and the padding is part of where it sits.
    let header = (prefix + length).div_ceil(8) * 8;
    let bytes = read(handle, at, prefix + length)?;
    let (parsed, body) = parse(&bytes)?;
    if at + header + body > size {
        return Err(bad("a batch reaches past the end of the file; it may be cut short"));
    }
    Ok(Message::Is(At { offset: at, header, body }, parsed))
}
