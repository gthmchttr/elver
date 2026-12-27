//! The binary log as the server sends it to its replicas: events one after the other, taken out of
//! whatever they are packed in.
//!
//! Every event is checked against its CRC, if the server writes one. An event that is not known is
//! an error, unless the server marked it as one that nobody needs.

use crate::cdc::position_lost;
use crate::gtid::Gtid;
use crate::settings::Settings;
use crate::wire::{code, garbled, Connection, Values, LONGEST};
use elver_sdk::cancel::HookGuard;
use elver_sdk::sql::literal;
use elver_sdk::{Cancel, Error, Result};
use serde::{Deserialize, Serialize};
use std::io::{BufReader, Read};

/// The events that this connector looks at, by their numbers in the log.
pub mod kind {
    pub const QUERY: u8 = 2;
    pub const ROTATE: u8 = 4;
    pub const FORMAT: u8 = 15;
    pub const XID: u8 = 16;
    pub const TABLE_MAP: u8 = 19;
    pub const WRITE_V1: u8 = 23;
    pub const DELETE_V1: u8 = 25;
    pub const INCIDENT: u8 = 26;
    pub const HEARTBEAT: u8 = 27;
    pub const WRITE: u8 = 30;
    pub const DELETE: u8 = 32;
    pub const GTID: u8 = 33;
    pub const ANONYMOUS_GTID: u8 = 34;
    pub const PREVIOUS_GTIDS: u8 = 35;
    pub const XA_PREPARE: u8 = 38;
    pub const PARTIAL_UPDATE: u8 = 39;
    pub const PAYLOAD: u8 = 40;
    pub const HEARTBEAT_V2: u8 = 41;
    pub const GTID_TAGGED: u8 = 42;
    pub const MARIA_GTID: u8 = 162;
    pub const MARIA_GTID_LIST: u8 = 163;
    pub const QUERY_COMPRESSED: u8 = 165;
    /// Three of the first kind of row events, and three of the second.
    pub const ROWS_COMPRESSED: std::ops::RangeInclusive<u8> = 166..=171;

    /// STOP, variables of statements that are refused themselves, annotations, checkpoints, and
    /// the start of encryption, which the server has undone.
    pub const IRRELEVANT: [u8; 9] = [3, 5, 13, 14, 29, 36, 160, 161, 164];
}

/// The server marks events that a reader who does not know them can leave out.
const IGNORABLE: u16 = 0x80;
/// Not in the log itself: the server made it up for this connection.
const ARTIFICIAL: u16 = 0x20;
const HEAD: usize = 19;
/// The CRC of some bytes that are followed by their own.
const WHOLE: u32 = 0x2144_df1c;

/// One event, without its head and its CRC.
#[derive(Debug, Clone, Copy)]
pub struct Event<'a> {
    pub kind: u8,
    /// Of the server that first wrote it.
    pub server: u32,
    pub flags: u16,
    pub body: &'a [u8],
}

/// A place in the log of one server.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Place {
    pub file: String,
    pub offset: u64,
}

impl Place {
    /// Files are numbered in their order.
    fn order(&self) -> Option<(u64, u64)> {
        let number = self.file.rsplit_once('.')?.1.parse().ok()?;
        Some((number, self.offset))
    }

    pub fn reaches(&self, other: &Self) -> bool {
        self.order() >= other.order()
    }
}

impl std::fmt::Display for Place {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.file, self.offset)
    }
}

struct Head {
    time: u32,
    kind: u8,
    server: u32,
    size: usize,
    /// The lower half of where the event ends, or 0.
    end: u32,
    flags: u16,
}

impl Head {
    fn read(event: &[u8]) -> Result<Self> {
        let mut values = Values(event);
        let time = u32::from_le_bytes(values.array()?);
        let [kind] = values.array()?;
        let server = u32::from_le_bytes(values.array()?);
        let size = u32::from_le_bytes(values.array()?) as usize;
        let end = u32::from_le_bytes(values.array()?);
        let flags = u16::from_le_bytes(values.array()?);
        if !(HEAD..=LONGEST).contains(&size) {
            return Err(damaged("an event has no possible size"));
        }
        Ok(Self { time, kind, server, size, end, flags })
    }
}

pub fn damaged(why: &str) -> Error {
    Error::fatal(format!("the binary log of the server cannot be read: {why}"))
}

/// Where a server is to start.
pub enum From<'a> {
    Place(&'a Place),
    /// After these transactions, wherever they are in its log.
    After(&'a Gtid),
}

pub struct Dump {
    db: Connection,
    _guard: HookGuard,
    /// Where the next event starts.
    pub place: Place,
    /// Where the last one started, and its checksum. `None` right after the start of a file, whose
    /// first event the server changes when it closes the file.
    pub last: Option<(u64, u32)>,
    /// When the current file was made.
    pub stamp: Option<u32>,
    /// Whether events have a CRC. Not known before the first event says so.
    checked: Option<bool>,
    /// An event that took several packets.
    long: Vec<u8>,
}

impl Dump {
    /// Starts to read the log up to its current end.
    pub fn open(settings: &Settings, from: From, cancel: &Cancel) -> Result<Self> {
        let mut db = Connection::open(settings, cancel)?;
        let guard = db.cut_on(cancel)?;
        // Says that this client knows about CRCs. Without it the server refuses, or leaves them out.
        db.execute("SET @master_binlog_checksum = 'CRC32', @source_binlog_checksum = 'CRC32'")?;
        let maria = db.version.is_maria();
        if maria {
            db.execute("SET @mariadb_slave_capability = 4")?;
        }
        // Stop at the end instead of waiting. A server that calls itself 0 is no replica, so it
        // takes the place of none.
        let (stop_at_end, server) = (1u16.to_le_bytes(), 0u32.to_le_bytes());
        let place = match from {
            From::Place(place) => place.clone(),
            From::After(_) => Place { file: String::new(), offset: 4 },
        };
        let offset = u32::try_from(place.offset).map_err(|_| garbled())?;
        let by_place = [&offset.to_le_bytes()[..], &stop_at_end, &server, place.file.as_bytes()];
        match from {
            From::After(Gtid::MySql(set)) => {
                let set = set.encode(db.version);
                let length = (set.len() as u32).to_le_bytes();
                let body = [
                    &(1u16 | 4).to_le_bytes()[..],
                    &server,
                    &0u32.to_le_bytes(),
                    &4u64.to_le_bytes(),
                    &length,
                    &set,
                ];
                db.start_dump(0x1e, &body.concat())?;
            }
            From::After(Gtid::MariaDb(position)) => {
                db.execute(&format!(
                    "SET @slave_connect_state = {}, @slave_gtid_strict_mode = 1",
                    literal(&position.to_string())
                ))?;
                db.start_dump(0x12, &by_place.concat())?;
            }
            From::Place(_) => db.start_dump(0x12, &by_place.concat())?,
        }
        Ok(Self { db, _guard: guard, place, last: None, stamp: None, checked: None, long: vec![] })
    }

    /// Hands over the next event, or all that are packed in it. `false` at the end of the log.
    pub fn next(&mut self, take: &mut dyn FnMut(&Place, Event) -> Result<()>) -> Result<bool> {
        let Some((first, last)) = self.db.event().map_err(dump_error)? else { return Ok(false) };
        let head = Head::read(first)?;
        if head.kind == kind::PAYLOAD && !last {
            let checked = self.checked.unwrap_or(false);
            let mut parts =
                Parts { piece: first.to_vec(), db: Some(&mut self.db), at: HEAD, left: 0 };
            parts.left = head.size - HEAD - if checked { 4 } else { 0 };
            let mut sum = crc32fast::Hasher::new();
            sum.update(&parts.piece);
            let mut parts = Summed { parts, sum };
            let place = &self.place;
            unpack(&mut parts, &mut |event| take(place, event))?;
            let crc = parts.finish()?;
            return self.passed(&head, crc, checked).map(|()| true);
        }
        let event = if last {
            first
        } else {
            self.long.clear();
            self.long.extend_from_slice(first);
            loop {
                let (piece, last) = self.db.more()?;
                if self.long.len() + piece.len() > LONGEST {
                    return Err(garbled());
                }
                self.long.extend_from_slice(piece);
                if last {
                    break &self.long;
                }
            }
        };
        if event.len() != head.size {
            return Err(damaged("an event has another size than it says"));
        }
        let crc = crc32fast::hash(event);
        let checked = match (self.checked, head.kind) {
            // Says itself whether those after it have one. Here there always is room for it.
            (_, kind::FORMAT) => {
                let tail = event.len().checked_sub(5).filter(|at| *at >= HEAD);
                let algorithm = event[tail.ok_or_else(garbled)?];
                if algorithm > 1 {
                    return Err(damaged("its checksums are of a kind that Elver does not know"));
                }
                self.checked = Some(algorithm == 1);
                algorithm == 1
            }
            (Some(checked), _) => checked,
            // The very first event only names the file.
            (None, _) => crc == WHOLE,
        };
        let body = event.len() - if checked || head.kind == kind::FORMAT { 4 } else { 0 };
        let body = event.get(HEAD..body).ok_or_else(garbled)?;
        let mut moved = None;
        match head.kind {
            kind::ROTATE => {
                let mut values = Values(body);
                let offset = u64::from_le_bytes(values.array()?);
                let file = String::from_utf8(values.0.to_vec()).map_err(|_| garbled())?;
                moved = Some(Place { file, offset });
            }
            kind::FORMAT => {
                self.stamp = Some(head.time);
                // Without a place it only repeats the first event of the file.
                if head.end != 0 {
                    take(
                        &self.place,
                        Event { kind: head.kind, server: head.server, flags: head.flags, body },
                    )?;
                }
            }
            kind::PAYLOAD => {
                let place = &self.place;
                unpack(&mut &*body, &mut |event| take(place, event))?;
            }
            kind::HEARTBEAT | kind::HEARTBEAT_V2 => {}
            // The server says where a transaction starts, but not that it could not write it all.
            kind::INCIDENT => {
                return Err(position_lost(
                    "the server had to leave changes out of its log, as an incident in it says",
                ))
            }
            kind => {
                take(&self.place, Event { kind, server: head.server, flags: head.flags, body })?
            }
        }
        self.passed(&head, crc, checked)?;
        if let Some(place) = moved {
            if place.file != self.place.file {
                (self.stamp, self.last) = (None, None);
            }
            self.place = place;
        }
        Ok(true)
    }

    /// Keeps track of where the event was, once it is known to be whole.
    fn passed(&mut self, head: &Head, crc: u32, checked: bool) -> Result<()> {
        if checked && crc != WHOLE {
            return Err(damaged("the checksum of an event is wrong"));
        }
        let repeated = head.kind == kind::FORMAT && head.end == 0;
        let beside = matches!(head.kind, kind::HEARTBEAT | kind::HEARTBEAT_V2);
        if head.flags & ARTIFICIAL != 0 || repeated || beside {
            return Ok(());
        }
        // Events that the server did not send lie between. It tells the lower half of the place
        // only, and within a transaction MariaDB tells nothing.
        let mut end = self.place.offset + head.size as u64;
        if head.end != 0 {
            end += u64::from(head.end.wrapping_sub(end as u32));
        }
        let start = end - head.size as u64;
        self.last = (head.kind != kind::FORMAT).then_some((start, crc));
        self.place.offset = end;
        Ok(())
    }
}

/// Explains what the server says when it cannot send its log.
fn dump_error(e: Error) -> Error {
    match code(&e) {
        1236 if e.message.contains("max_allowed_packet") => Error::config(format!(
            "{}. Raise max_allowed_packet of the server to its highest value, 1G",
            e.message
        )),
        // Files that are gone, places behind the end, transactions that this server never had.
        1236 => position_lost(e.message),
        1227 => Error::config(format!(
            "{}. Reading changes needs this right: GRANT REPLICATION SLAVE ON *.* TO the user",
            e.message
        )),
        _ => e,
    }
}

/// The parts of an event, each of which is as long as a packet.
struct Parts<'a> {
    db: Option<&'a mut Connection>,
    piece: Vec<u8>,
    at: usize,
    /// How many bytes of the event may still be read.
    left: usize,
}

/// Bytes on their way through a checksum.
struct Summed<'a> {
    parts: Parts<'a>,
    sum: crc32fast::Hasher,
}

impl Summed<'_> {
    /// Takes in one more packet. `false` if there was none.
    fn fill(&mut self) -> Result<bool> {
        let Some(db) = &mut self.parts.db else { return Ok(false) };
        let (piece, last) = db.more()?;
        self.sum.update(piece);
        self.parts.piece.clear();
        self.parts.piece.extend_from_slice(piece);
        self.parts.at = 0;
        if last {
            self.parts.db = None;
        }
        Ok(true)
    }

    fn finish(mut self) -> Result<u32> {
        while self.fill()? {}
        Ok(self.sum.finalize())
    }
}

impl Read for Summed<'_> {
    fn read(&mut self, to: &mut [u8]) -> std::io::Result<usize> {
        while self.parts.at == self.parts.piece.len() && self.parts.left > 0 {
            if !self.fill().map_err(std::io::Error::other)? {
                return Ok(0);
            }
        }
        let rest = &self.parts.piece[self.parts.at..];
        let length = to.len().min(rest.len()).min(self.parts.left);
        to[..length].copy_from_slice(&rest[..length]);
        self.parts.at += length;
        self.parts.left -= length;
        Ok(length)
    }
}

/// Passes on what went wrong below a reader.
fn unreadable(e: std::io::Error) -> Error {
    match e.downcast::<Error>() {
        Ok(e) => e,
        Err(e) => damaged(&format!("a compressed part of it is damaged ({e})")),
    }
}

/// A number written in 1 to 9 bytes.
fn number(from: &mut dyn Read) -> Result<u64> {
    let mut read = |count: usize| {
        let mut bytes = [0; 8];
        from.read_exact(&mut bytes[..count]).map_err(unreadable)?;
        Ok::<_, Error>(u64::from_le_bytes(bytes))
    };
    match read(1)? {
        0xfc => read(2),
        0xfd => read(3),
        0xfe => read(8),
        small @ 0..=0xfa => Ok(small),
        _ => Err(garbled()),
    }
}

/// Takes the events of a transaction out of the one event that MySQL compressed them into, without
/// holding more than one of them.
pub fn unpack(from: &mut dyn Read, take: &mut dyn FnMut(Event) -> Result<()>) -> Result<()> {
    let (mut size, mut compressed) = (0, true);
    loop {
        let field = number(from)?;
        if field == 0 {
            break;
        }
        let length = number(from)?;
        match field {
            1 => size = number(from)?,
            2 => match number(from)? {
                0 => {}
                255 => compressed = false,
                _ => return Err(damaged("a transaction is compressed in an unknown way")),
            },
            // Anything else only describes it. No description is long.
            _ if length > 1024 => return Err(garbled()),
            _ => {
                std::io::copy(&mut from.take(length), &mut std::io::sink()).map_err(unreadable)?;
            }
        }
    }
    let from = from.take(size);
    let mut plain: Box<dyn Read> = match compressed {
        true => {
            Box::new(BufReader::new(zstd::stream::read::Decoder::new(from).map_err(unreadable)?))
        }
        false => Box::new(from),
    };
    let mut event = vec![];
    loop {
        event.clear();
        (&mut plain).take(HEAD as u64).read_to_end(&mut event).map_err(unreadable)?;
        if event.is_empty() {
            return Ok(());
        }
        let head = Head::read(&event)?;
        let rest = (head.size - HEAD) as u64;
        (&mut plain).take(rest).read_to_end(&mut event).map_err(unreadable)?;
        if event.len() != head.size || head.kind == kind::PAYLOAD {
            return Err(garbled());
        }
        take(Event {
            kind: head.kind,
            server: head.server,
            flags: head.flags,
            body: &event[HEAD..],
        })?;
    }
}

/// Whether a reader that does not know this event may go on without it.
pub fn can_be_ignored(event: &Event) -> bool {
    event.flags & IGNORABLE != 0 || kind::IRRELEVANT.contains(&event.kind)
}

/// What MariaDB compressed: its first byte says how many bytes the length takes.
pub fn inflate(packed: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let mut values = Values(packed);
    let [head] = values.array()?;
    // The kind of compression, of which there is one.
    if head & 0xf0 != 0x80 {
        return Err(damaged("an event is compressed in an unknown way"));
    }
    let length = length_of(values.take((head & 7).into())?)?;
    out.clear();
    let mut plain = flate2::read::ZlibDecoder::new(values.0).take(length as u64 + 1);
    plain.read_to_end(out).map_err(unreadable)?;
    match out.len() == length {
        true => Ok(()),
        false => Err(damaged("a compressed event has another length than it says")),
    }
}

/// A length whose highest byte comes first.
pub fn length_of(bytes: &[u8]) -> Result<usize> {
    let length =
        bytes.iter().try_fold(0usize, |all, b| all.checked_mul(256)?.checked_add((*b).into()));
    length.filter(|l| *l <= LONGEST).ok_or_else(garbled)
}

/// A statement in the log.
pub struct Query<'a> {
    pub database: &'a str,
    pub sql: std::borrow::Cow<'a, str>,
    pub sql_mode: u64,
    /// Names in it that are not ASCII may have been written in another character set.
    pub foreign: bool,
}

impl<'a> Query<'a> {
    pub fn read(body: &'a [u8]) -> Result<Self> {
        let mut values = Values(body);
        values.take(8)?;
        let [database] = values.array()?;
        values.take(2)?;
        let status = u16::from_le_bytes(values.array()?);
        let mut status = Values(values.take(status.into())?);
        let (mut sql_mode, mut charset) = (0, 45);
        // They come in a fixed order, and what is needed comes first.
        while let Ok([field]) = status.array() {
            match field {
                0 => drop(status.take(4)?),
                1 => sql_mode = u64::from_le_bytes(status.array()?),
                6 => {
                    let [length] = status.array()?;
                    status.take(length.into())?;
                }
                3 => drop(status.take(4)?),
                4 => {
                    charset = u16::from_le_bytes(status.array()?);
                    status.take(4)?;
                }
                _ => break,
            }
        }
        let database = values.take(database.into())?;
        let database = std::str::from_utf8(database).map_err(|_| garbled())?;
        values.take(1)?;
        let sql = String::from_utf8_lossy(values.0);
        // Collations of utf8mb3 and utf8mb4.
        let utf8 = matches!(charset, 33 | 45 | 46 | 76 | 83 | 192..=247 | 255..=323 | 2048..);
        let foreign = !sql.is_ascii() && (!utf8 || matches!(sql, std::borrow::Cow::Owned(_)));
        Ok(Self { database, sql, sql_mode, foreign })
    }

    /// MariaDB can compress the statement itself.
    pub fn inflated(body: &[u8]) -> Result<Vec<u8>> {
        let mut values = Values(body);
        let fixed = values.take(13)?;
        let status = u16::from_le_bytes([fixed[11], fixed[12]]);
        values.take(usize::from(status) + usize::from(fixed[8]) + 1)?;
        let mut sql = vec![];
        inflate(values.0, &mut sql)?;
        Ok([&body[..body.len() - values.0.len()], &sql].concat())
    }
}
