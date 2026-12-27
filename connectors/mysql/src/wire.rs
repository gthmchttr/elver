//! A blocking connection to MySQL or MariaDB: the client/server protocol, version 10.
//!
//! Written here rather than taken from a crate because the connector needs rows without a copy per
//! value, `LOAD DATA LOCAL` that is fed by its caller, connections that can be cut from another
//! thread, and certificates checked as `sslmode` says. Encryption comes from the SDK.

use crate::login;
use crate::settings::{Settings, MYSQL, PUBLIC_KEY};
use elver_sdk::cancel::HookGuard;
use elver_sdk::server::{Stream, Tls};
use elver_sdk::sql::{literal, named};
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use std::io::ErrorKind;
use std::ops::Range;
use std::path::Path;
use std::time::Duration;

/// Large enough that a system call moves many rows.
const READ: usize = 256 << 10;
/// The most that one packet holds. Whatever is longer goes on in the next.
const PACKET: usize = 0xff_ffff;
/// The most that `max_allowed_packet` can be, and so the longest message that a server sends.
pub const LONGEST: usize = if cfg!(test) { 40 << 20 } else { 1 << 30 };
/// The most columns that a table or a query can have.
const COLUMNS: usize = 4096;
/// A server needs one or two steps to log somebody in.
const STEPS: usize = 8;
/// As long as the server allows it to wait for us, in seconds: a year.
const FOREVER: u32 = 31_536_000;

mod can {
    pub const LONG_PASSWORD: u32 = 1;
    /// Counts the rows that an update found, not only those that it changed.
    pub const FOUND_ROWS: u32 = 1 << 1;
    pub const LONG_FLAG: u32 = 1 << 2;
    pub const DATABASE: u32 = 1 << 3;
    pub const LOCAL_FILES: u32 = 1 << 7;
    pub const PROTOCOL_41: u32 = 1 << 9;
    pub const TLS: u32 = 1 << 11;
    pub const TRANSACTIONS: u32 = 1 << 13;
    pub const SECURE: u32 = 1 << 15;
    pub const PLUGINS: u32 = 1 << 19;
    pub const ATTRIBUTES: u32 = 1 << 20;
    pub const LONG_ANSWERS: u32 = 1 << 21;
    pub const NO_EOF: u32 = 1 << 24;
}

pub type Rows = Vec<Vec<Option<String>>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flavour {
    MySql,
    MariaDb,
}

/// What a server is and how it behaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Version {
    pub flavour: Flavour,
    pub number: (u32, u32, u32),
}

impl Version {
    pub fn is_maria(self) -> bool {
        self.flavour == Flavour::MariaDb
    }

    /// Whether a column can be there for those only who ask for it.
    pub fn hides_columns(self) -> bool {
        self.is_maria() || self.number >= (8, 0, 23)
    }

    /// From what `@@version` says, as `8.4.13` or `11.4.14-MariaDB-ubu2404`.
    pub fn read(text: &str) -> Option<Self> {
        let flavour = match text.to_lowercase().contains("mariadb") {
            true => Flavour::MariaDb,
            false => Flavour::MySql,
        };
        // MariaDB used to say this first, for old replicas.
        let text = text.strip_prefix("5.5.5-").unwrap_or(text);
        let mut parts = text.split(|c: char| !c.is_ascii_digit()).map(str::parse);
        let (Some(Ok(major)), Some(Ok(minor))) = (parts.next(), parts.next()) else { return None };
        let patch = parts.next().and_then(|p| p.ok()).unwrap_or(0);
        Some(Self { flavour, number: (major, minor, patch) })
    }

    /// The oldest whose behaviour this connector relies on.
    fn check(self) -> Result<()> {
        let (name, oldest) = match self.flavour {
            Flavour::MySql => ("MySQL", (8, 0, 0)),
            Flavour::MariaDb => ("MariaDB", (10, 11, 0)),
        };
        if self.number >= oldest {
            return Ok(());
        }
        let ((a, b, _), (c, d, _)) = (self.number, oldest);
        Err(Error::config(format!("this server is {name} {a}.{b}; {c}.{d} or newer is needed")))
    }
}

/// What a statement did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Done {
    pub rows: u64,
    pub warnings: u16,
}

/// One column of an answer, as far as reading its values needs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sent {
    /// The type that the server names it, which says how its values are written.
    pub ty: u8,
    pub unsigned: bool,
}

/// What it takes to ask the server to stop whatever a connection is doing.
#[derive(Clone)]
pub struct Canceller {
    settings: Settings,
    id: String,
}

impl Canceller {
    /// Best effort, and never blocks the caller.
    pub fn cancel(&self) {
        let this = self.clone();
        std::thread::spawn(move || {
            if let Ok(mut other) = Connection::open(&this.settings, &Cancel::default()) {
                let _ = other.execute(&format!("KILL QUERY {}", this.id));
            }
        });
    }
}

pub struct Connection {
    stream: Stream,
    host: (String, u16),
    settings: Settings,
    pub version: Version,
    /// How the server calls this connection.
    pub id: String,
    /// The number of the next packet of this exchange.
    sequence: u8,
    /// Ends an answer with one packet instead of two of an older kind.
    no_eof: bool,
    input: Vec<u8>,
    /// The part of `input` that was received and not yet handled.
    start: usize,
    end: usize,
    /// A message that took several packets.
    long: Vec<u8>,
    /// Nothing more can be said over this connection.
    lost: bool,
}

fn lost(e: std::io::Error) -> Error {
    MYSQL.lost(e)
}

pub fn garbled() -> Error {
    Error::fatal("the server sent something that is not the MySQL protocol")
}

/// What the server says first.
struct Greeting {
    version: String,
    capabilities: u32,
    nonce: Vec<u8>,
    plugin: String,
}

impl Greeting {
    fn read(packet: &[u8]) -> Option<Self> {
        let (protocol, rest) = packet.split_first()?;
        let zero = rest.iter().position(|b| *b == 0)?;
        let version = String::from_utf8_lossy(&rest[..zero]).into_owned();
        // The number of the connection, 8 bytes of the nonce, a zero, capabilities, character set,
        // status, more capabilities, the length of the nonce, 10 unused bytes, and its rest.
        let rest = rest.get(zero + 1..)?;
        let low = u16::from_le_bytes(rest.get(13..15)?.try_into().ok()?);
        let high = u16::from_le_bytes(rest.get(18..20)?.try_into().ok()?);
        let mut nonce = rest.get(4..12)?.to_vec();
        let more = usize::from(*rest.get(20)?).saturating_sub(8).max(13);
        let after = rest.get(31..)?;
        nonce.extend(after.get(..more)?);
        unterminated(&mut nonce);
        let plugin = c_string(after.get(more..)?);
        let capabilities = u32::from(high) << 16 | u32::from(low);
        (*protocol == 10).then_some(Self { version, capabilities, nonce, plugin })
    }
}

/// A nonce of 20 bytes is followed by a zero. Longer ones are not, and may end in one themselves.
fn unterminated(nonce: &mut Vec<u8>) {
    if nonce.len() == 21 && nonce.last() == Some(&0) {
        nonce.pop();
    }
}

/// One packet, and not a byte of what follows it.
fn exactly_one(stream: &mut Stream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut read = |wanted: usize| -> std::io::Result<Vec<u8>> {
        let (mut bytes, mut got) = (vec![0; wanted], 0);
        while got < wanted {
            match stream.read(&mut bytes[got..])? {
                0 => return Err(ErrorKind::UnexpectedEof.into()),
                n => got += n,
            }
        }
        Ok(bytes)
    };
    let head = read(4)?;
    let length = u32::from_le_bytes([head[0], head[1], head[2], 0]) as usize;
    // Whatever is no database may seem to announce megabytes.
    Ok((head[3], read(length.min(1 << 16))?))
}

impl Connection {
    /// Connects to the first host that answers.
    pub fn open(settings: &Settings, cancel: &Cancel) -> Result<Self> {
        settings.server.first(cancel, |host| Self::login(settings, host, cancel))
    }

    fn login(settings: &Settings, host: &(String, u16), cancel: &Cancel) -> Result<Self> {
        let server = &settings.server;
        let failed = |e| server.unreachable(host, e);
        let mut stream = server.connect(host, Path::new(&host.0))?;
        let (mut sequence, packet) = exactly_one(&mut stream).map_err(failed)?;
        if packet.first() == Some(&0xff) {
            return Err(server_error(&packet, "MySQL"));
        }
        let greeting = Greeting::read(&packet).ok_or_else(garbled)?;
        if greeting.capabilities & can::PROTOCOL_41 == 0 {
            return Err(garbled());
        }
        let mut wanted = can::LONG_PASSWORD
            | can::FOUND_ROWS
            | can::LONG_FLAG
            | can::LOCAL_FILES
            | can::PROTOCOL_41
            | can::TRANSACTIONS
            | can::SECURE
            | can::PLUGINS
            | can::ATTRIBUTES
            | can::LONG_ANSWERS
            | can::NO_EOF;
        if settings.database().is_some() {
            wanted |= can::DATABASE;
        }
        let offers_tls = greeting.capabilities & can::TLS != 0;
        let encrypt = server.tls != Tls::Disable && stream.is_tcp() && offers_tls;
        if encrypt {
            wanted |= can::TLS;
        } else if stream.is_tcp() {
            server.without_tls(host)?;
        }
        let capabilities = wanted & greeting.capabilities;

        // Up to here the answer is the same as the request to encrypt. 45 is utf8mb4.
        let mut answer = capabilities.to_le_bytes().to_vec();
        answer.extend((1u32 << 30).to_le_bytes());
        answer.push(45);
        answer.resize(32, 0);
        if encrypt {
            sequence += 1;
            let head = [32, 0, 0, sequence];
            stream.write_all(&[&head, &answer[..]].concat()).map_err(failed)?;
            stream = stream.encrypt(server, host, None)?;
        }
        let mut this = Self {
            stream,
            host: host.clone(),
            settings: settings.clone(),
            version: Version { flavour: Flavour::MySql, number: (0, 0, 0) },
            id: String::new(),
            sequence: sequence + 1,
            no_eof: capabilities & can::NO_EOF != 0,
            input: vec![0; 8 << 10],
            start: 0,
            end: 0,
            long: vec![],
            lost: false,
        };
        let guard = this.cut_on(cancel)?;
        this.authenticate(answer, capabilities, greeting)?;
        this.stream.set_read_timeout(None).map_err(lost)?;
        this.set_session()?;
        drop(guard);
        Ok(this)
    }

    fn authenticate(&mut self, mut answer: Vec<u8>, can: u32, greeting: Greeting) -> Result<()> {
        let Greeting { mut nonce, mut plugin, version, .. } = greeting;
        if version.contains("MariaDB") {
            self.version.flavour = Flavour::MariaDb;
        }
        let database = self.settings.database().unwrap_or_default().to_string();
        let first = match &*plugin {
            "caching_sha2_password" | "mysql_native_password" | "client_ed25519" => {
                self.proof(&plugin, &nonce)?
            }
            // The server says what it wants once it knows the user.
            _ => vec![],
        };
        answer.extend(self.settings.server.user.bytes().chain([0]));
        answer.push(first.len() as u8);
        answer.extend(first);
        if can & can::DATABASE != 0 {
            answer.extend(database.bytes().chain([0]));
        }
        if can & can::PLUGINS != 0 {
            answer.extend(plugin.bytes().chain([0]));
        }
        if can & can::ATTRIBUTES != 0 {
            let mut attributes = vec![];
            for text in ["program_name", "elver", "_client_version", env!("CARGO_PKG_VERSION")] {
                attributes.push(text.len() as u8);
                attributes.extend(text.bytes());
            }
            answer.push(attributes.len() as u8);
            answer.extend(attributes);
        }
        self.send(&answer)?;
        for _ in 0..STEPS {
            let packet = self.packet()?.to_vec();
            match packet.split_first().ok_or_else(garbled)? {
                (0x00, _) => return Ok(()),
                (0xff, _) => return Err(self.error(&packet)),
                (0xfe, []) => return Err(old_password()),
                // Another way to log in than the one it offered.
                (0xfe, rest) => {
                    plugin = c_string(rest);
                    nonce = rest.get(plugin.len() + 1..).unwrap_or_default().to_vec();
                    unterminated(&mut nonce);
                    let proof = self.proof(&plugin, &nonce)?;
                    self.send(&proof)?;
                }
                (0x01, [3]) if plugin == "caching_sha2_password" => {}
                (0x01, [4]) if plugin == "caching_sha2_password" => self.whole_password(&nonce)?,
                (_, _) if plugin == "parsec" => {
                    let salt = packet.strip_prefix(&[1]).unwrap_or(&packet);
                    let proof = login::parsec(&self.password()?, &nonce, salt)?;
                    self.send(&proof)?;
                }
                // Nobody has asked for data yet.
                (0xfb, _) => return Err(self.refuse_data()),
                _ => return Err(garbled()),
            }
        }
        Err(garbled())
    }

    fn password(&self) -> Result<Vec<u8>> {
        let server = &self.settings.server;
        let password = server.password.clone().unwrap_or_default();
        Ok(password.into_bytes())
    }

    /// The first thing a way to log in wants to have.
    fn proof(&self, plugin: &str, nonce: &[u8]) -> Result<Vec<u8>> {
        let password = self.password()?;
        let empty = password.is_empty();
        Ok(match plugin {
            "mysql_native_password" | "caching_sha2_password" if empty => vec![],
            "mysql_native_password" => login::native(&password, nonce),
            "caching_sha2_password" => login::cached(&password, nonce),
            "client_ed25519" => login::ed25519(&password, nonce),
            // First it says how it stores the password.
            "parsec" => vec![],
            // For PAM, LDAP and the tokens of cloud providers.
            "mysql_clear_password" if !self.is_private() => {
                return Err(Error::config(format!(
                "the server wants the password in readable form ({plugin}). Elver sends it only \
                     over a connection that is safe: set sslmode to verify-full or verify-ca"
            )))
            }
            "mysql_clear_password" => [&password[..], &[0]].concat(),
            "mysql_old_password" => return Err(old_password()),
            _ => {
                return Err(Error::config(format!(
                    "the user logs in with {plugin:?}, which Elver does not know; use a user with \
                     caching_sha2_password, mysql_native_password, ed25519 or parsec"
                )))
            }
        })
    }

    /// Nobody can read along, or pretend to be the server.
    fn is_private(&self) -> bool {
        let checked = matches!(self.settings.server.tls, Tls::VerifyCa | Tls::VerifyFull);
        !self.stream.is_tcp() || (self.stream.is_encrypted() && checked)
    }

    /// For a server that does not remember the password from an earlier login.
    fn whole_password(&mut self, nonce: &[u8]) -> Result<()> {
        let password = self.password()?;
        if self.stream.is_encrypted() || !self.stream.is_tcp() {
            return self.send(&[&password[..], &[0]].concat());
        }
        if !self.settings.trust_public_key {
            return Err(Error::config(format!(
                "the server does not remember the password from an earlier login and wants all of \
                 it, which Elver does not send without TLS. Turn on TLS on the server and set \
                 sslmode to require or verify-full, or set {PUBLIC_KEY} to true if nobody can \
                 change traffic on this network"
            )));
        }
        self.send(&[2])?;
        let packet = self.packet()?.to_vec();
        let key = match packet.split_first() {
            Some((1, key)) => key,
            Some((0xff, _)) => return Err(self.error(&packet)),
            _ => return Err(garbled()),
        };
        self.send(&login::sealed(&password, nonce, key)?)
    }

    /// Whatever the server's own settings are, this program finds the same.
    fn set_session(&mut self) -> Result<()> {
        let row = self.query("SELECT @@version, CONNECTION_ID()", &[])?.pop().unwrap_or_default();
        let mut row = row.into_iter().flatten();
        let (Some(version), Some(id)) = (row.next(), row.next()) else { return Err(garbled()) };
        self.version = Version::read(&version).ok_or_else(garbled)?;
        self.version.check()?;
        self.id = id;
        let own = match self.version.flavour {
            Flavour::MySql => "max_execution_time = 0, information_schema_stats_expiry = 0",
            Flavour::MariaDb => "max_statement_time = 0",
        };
        // Text sorts by its first `max_sort_length` bytes only. A key has at most 3072.
        self.execute(&format!(
            "SET NAMES utf8mb4, sql_mode = 'ANSI_QUOTES,STRICT_ALL_TABLES,NO_BACKSLASH_ESCAPES,\
             NO_AUTO_VALUE_ON_ZERO', time_zone = '+00:00', autocommit = 1, lc_messages = 'en_US', \
             sql_safe_updates = 0, sql_select_limit = DEFAULT, sql_notes = 1, \
             max_sort_length = 8192, net_read_timeout = {FOREVER}, net_write_timeout = {FOREVER}, \
             wait_timeout = {FOREVER}, {own}"
        ))?;
        Ok(())
    }

    /// Settings for more connections to the very same server.
    pub fn same_server(&self) -> Settings {
        let mut same = self.settings.clone();
        same.server.hosts = vec![self.host.clone()];
        same
    }

    pub fn canceller(&self) -> Canceller {
        Canceller { settings: self.same_server(), id: self.id.clone() }
    }

    /// The server cannot be asked any more, so what it did last may be unknown.
    pub fn is_lost(&self) -> bool {
        self.lost
    }

    /// Cuts the connection when cancelled, which ends whatever it is waiting for.
    pub fn cut_on(&self, cancel: &Cancel) -> Result<HookGuard> {
        self.stream.cut_on(cancel).map_err(lost)
    }

    // Packets.

    fn write(&mut self, bytes: &[u8]) -> Result<()> {
        let written = self.stream.write_all(bytes);
        written.map_err(|e| {
            self.lost = true;
            // The server often said why before it hung up.
            let _ = self.stream.set_read_timeout(Some(Duration::from_secs(1)));
            match self.packet().map(<[u8]>::to_vec) {
                Ok(packet) if packet.first() == Some(&0xff) => self.error(&packet),
                _ => lost(e),
            }
        })
    }

    fn head(&mut self, length: usize) -> [u8; 4] {
        let [a, b, c, _] = (length as u32).to_le_bytes();
        let sequence = self.sequence;
        self.sequence = sequence.wrapping_add(1);
        [a, b, c, sequence]
    }

    /// One message, in as many packets as it needs.
    fn send(&mut self, message: &[u8]) -> Result<()> {
        let mut rest = message;
        loop {
            let (now, after) = rest.split_at(rest.len().min(PACKET));
            let head = self.head(now.len());
            self.write(&[&head, now].concat())?;
            rest = after;
            if now.len() < PACKET {
                return Ok(());
            }
        }
    }

    fn command(&mut self, command: u8, body: &[u8]) -> Result<()> {
        self.sequence = 0;
        self.send(&[&[command], body].concat())
    }

    /// The next message, whatever it is. It is valid until the next call.
    fn packet(&mut self) -> Result<&[u8]> {
        let place = self.receive()?;
        Ok(self.at(place))
    }

    fn at(&self, place: Option<Range<usize>>) -> &[u8] {
        place.map_or(&self.long, |place| &self.input[place])
    }

    /// Takes in one message. Returns where it is in `input`, or `None` if it is in `long`.
    fn receive(&mut self) -> Result<Option<Range<usize>>> {
        let (body, mut last) = self.part()?;
        if last {
            return Ok(Some(body));
        }
        self.long.clear();
        self.long.extend_from_slice(&self.input[body]);
        while !last {
            let (body, end) = self.part()?;
            if self.long.len() + body.len() > LONGEST {
                self.lost = true;
                return Err(garbled());
            }
            self.long.extend_from_slice(&self.input[body]);
            last = end;
        }
        Ok(None)
    }

    /// Where the content of the next packet is, and whether its message ends there.
    fn part(&mut self) -> Result<(Range<usize>, bool)> {
        self.fill(4)?;
        let head = &self.input[self.start..self.start + 4];
        let length = u32::from_le_bytes([head[0], head[1], head[2], 0]) as usize;
        if head[3] != self.sequence {
            self.lost = true;
            return Err(garbled());
        }
        self.sequence = self.sequence.wrapping_add(1);
        self.fill(4 + length)?;
        let body = self.start + 4..self.start + 4 + length;
        self.start = body.end;
        Ok((body, length < PACKET))
    }

    /// Waits until `wanted` bytes are there.
    fn fill(&mut self, wanted: usize) -> Result<()> {
        while self.end - self.start < wanted {
            if self.start == self.end {
                (self.start, self.end) = (0, 0);
            }
            if self.start + wanted > self.input.len() || self.input.len() - self.end < 1024 {
                self.input.copy_within(self.start..self.end, 0);
                self.end -= self.start;
                self.start = 0;
                if wanted > self.input.len() || self.input.len() - self.end < 1024 {
                    self.input.resize((self.input.len() * 2).max(wanted), 0);
                }
            }
            match self.stream.read(&mut self.input[self.end..]) {
                Ok(0) => {
                    self.lost = true;
                    return Err(lost(ErrorKind::UnexpectedEof.into()));
                }
                Ok(n) => self.end += n,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => {
                    self.lost = true;
                    return Err(lost(e));
                }
            }
        }
        Ok(())
    }

    fn error(&self, packet: &[u8]) -> Error {
        server_error(packet, if self.version.is_maria() { "MariaDB" } else { "MySQL" })
    }

    // Statements.

    /// The start of an answer: done already, or the number of its columns.
    fn answer(&mut self) -> Result<Answer> {
        let packet = self.packet()?;
        match packet.first() {
            Some(0x00) => done(packet).map(Answer::Done),
            Some(0xff) => {
                let packet = packet.to_vec();
                Err(self.error(&packet))
            }
            // Only one who asked may be sent on to its files.
            Some(0xfb) => Ok(Answer::WantsData),
            Some(_) => {
                let count = Values(packet).length()?.ok_or_else(garbled)?;
                Ok(Answer::Columns(count as usize))
            }
            None => Err(garbled()),
        }
    }

    fn columns(&mut self, count: usize) -> Result<Vec<Sent>> {
        if count > COLUMNS {
            self.lost = true;
            return Err(garbled());
        }
        let mut columns = vec![];
        for _ in 0..count {
            let mut values = Values(self.packet()?);
            // Catalog, database, table, its real name, column, its real name.
            for _ in 0..6 {
                values.bytes()?;
            }
            values.length()?;
            let fixed = values.0;
            let (Some(ty), Some(flags)) = (fixed.get(6), fixed.get(7)) else {
                return Err(garbled());
            };
            columns.push(Sent { ty: *ty, unsigned: flags & 32 != 0 });
        }
        if !self.no_eof && count > 0 {
            self.packet()?;
        }
        Ok(columns)
    }

    /// The next row of an answer, or `None` and how it ended.
    fn row(&mut self) -> Result<(Option<&[u8]>, Done)> {
        let place = self.receive()?;
        let packet = self.at(place.clone());
        match packet.first() {
            Some(0xff) => Err(self.error(packet)),
            Some(0xfe) if packet.len() < PACKET => Ok((
                None,
                match self.no_eof {
                    true => done(packet)?,
                    false => Done::default(),
                },
            )),
            _ => Ok((Some(self.at(place)), Done::default())),
        }
    }

    /// One statement with its rows, all as text. `$1` stands for the first parameter.
    pub fn query(&mut self, sql: &str, params: &[&str]) -> Result<Rows> {
        self.run(sql, params).map(|(rows, _)| rows)
    }

    pub fn execute(&mut self, sql: &str) -> Result<Done> {
        self.run(sql, &[]).map(|(_, done)| done)
    }

    pub fn run(&mut self, sql: &str, params: &[&str]) -> Result<(Rows, Done)> {
        // The server reads nothing but doubled quotes in a text as special, see `set_session`.
        let sql = match params {
            [] => sql.to_string(),
            _ => named(sql, |n| params.get(n - 1).map_or("NULL".into(), |p| literal(p))),
        };
        self.command(3, sql.as_bytes())?;
        let count = match self.answer()? {
            Answer::Done(done) => return Ok((vec![], done)),
            Answer::WantsData => return Err(self.refuse_data()),
            Answer::Columns(count) => count,
        };
        self.columns(count)?;
        let mut rows = vec![];
        loop {
            match self.row()? {
                (Some(row), _) => rows.push(text_row(row, count)?),
                (None, done) => return Ok((rows, done)),
            }
        }
    }

    /// One statement in two parts, which may hold any bytes.
    pub fn insert(&mut self, head: &[u8], values: &[u8]) -> Result<Done> {
        self.command(3, &[head, values].concat())?;
        match self.answer()? {
            Answer::Done(done) => Ok(done),
            Answer::WantsData => Err(self.refuse_data()),
            Answer::Columns(_) => Err(garbled()),
        }
    }

    /// The server asks for a file that nobody offered.
    fn refuse_data(&mut self) -> Error {
        self.lost = true;
        self.stream.close();
        Error::fatal("the server asked for a file of this machine, which it does not get")
    }

    /// Has the server check a statement without running it. Returns how many parameters it has.
    pub fn check(&mut self, sql: &str) -> Result<u16> {
        let (id, parameters, _) = self.prepare(sql)?;
        self.command(0x19, &id)?;
        Ok(parameters)
    }

    fn prepare(&mut self, sql: &str) -> Result<([u8; 4], u16, u16)> {
        self.command(0x16, sql.as_bytes())?;
        let packet = self.packet()?.to_vec();
        if packet.first() == Some(&0xff) {
            return Err(self.error(&packet));
        }
        let Some([0, id @ .., c0, c1, p0, p1]) = packet.first_chunk::<9>() else {
            return Err(garbled());
        };
        let (columns, parameters) =
            (u16::from_le_bytes([*c0, *c1]), u16::from_le_bytes([*p0, *p1]));
        if usize::from(parameters) > COLUMNS {
            self.command(0x19, id)?;
            return Err(Error::config("the statement has too many parameters"));
        }
        self.columns(parameters.into())?;
        self.columns(columns.into())?;
        Ok((*id, parameters, columns))
    }

    /// Runs a query whose rows then come from [`next`](Self::next), in binary.
    pub fn start(&mut self, sql: &str) -> Result<Vec<Sent>> {
        let (id, ..) = self.prepare(sql)?;
        // No cursor on the server, and run it once.
        self.command(0x17, &[&id[..], &[0, 1, 0, 0, 0]].concat())?;
        let count = match self.answer()? {
            Answer::Columns(count) => count,
            Answer::WantsData => return Err(self.refuse_data()),
            Answer::Done(_) => return Err(garbled()),
        };
        let columns = self.columns(count)?;
        if self.input.len() < READ {
            self.input.resize(READ, 0);
        }
        Ok(columns)
    }

    /// The next row, without its first byte. `None` at the end.
    pub fn next(&mut self) -> Result<Option<&[u8]>> {
        self.row()?.0.map(|row| row.get(1..).ok_or_else(garbled)).transpose()
    }

    // The log.

    /// Has the server send its log, with [`event`](Self::event) for each part of it. Nothing else
    /// can be asked over this connection afterwards.
    pub fn start_dump(&mut self, command: u8, body: &[u8]) -> Result<()> {
        self.command(command, body)?;
        if self.input.len() < READ {
            self.input.resize(READ, 0);
        }
        Ok(())
    }

    /// The next event, or the start of one that takes several packets. `false` says that
    /// [`more`](Self::more) follows. `None` at the end of the log.
    pub fn event(&mut self) -> Result<Option<(&[u8], bool)>> {
        let (place, last) = self.part()?;
        match self.input[place.clone()].split_first() {
            Some((0x00, _)) => Ok(Some((&self.input[place.start + 1..place.end], last))),
            Some((0xfe, rest)) if rest.len() < 8 => Ok(None),
            Some((0xff, _)) => Err(self.error(&self.input[place])),
            _ => Err(garbled()),
        }
    }

    pub fn more(&mut self) -> Result<(&[u8], bool)> {
        let (place, last) = self.part()?;
        Ok((&self.input[place], last))
    }

    // LOAD DATA.

    /// Starts a `LOAD DATA LOCAL`, which then waits for data. The name of a file that the server
    /// answers with means nothing: it gets what the caller hands to [`load`](Self::load).
    pub fn start_load(&mut self, sql: &str) -> Result<()> {
        self.command(3, sql.as_bytes())?;
        match self.answer()? {
            Answer::WantsData => Ok(()),
            _ => Err(garbled()),
        }
    }

    /// The server takes everything in, even after an error, and reports it at the end.
    pub fn load(&mut self, data: &[u8]) -> Result<()> {
        // A packet may not be longer than `max_allowed_packet`, which is 1 MB at least in practice.
        for piece in data.chunks(512 << 10) {
            let head = self.head(piece.len());
            self.write(&head)?;
            self.write(piece)?;
        }
        Ok(())
    }

    pub fn end_load(&mut self) -> Result<Done> {
        self.send(&[])?;
        match self.answer()? {
            Answer::Done(done) => Ok(done),
            Answer::WantsData => Err(self.refuse_data()),
            Answer::Columns(_) => Err(garbled()),
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        if !self.lost {
            let _ = self.stream.write_all(&[1, 0, 0, 0, 1]);
        }
        self.stream.close();
    }
}

enum Answer {
    Done(Done),
    Columns(usize),
    /// The content of a `LOAD DATA LOCAL`.
    WantsData,
}

fn old_password() -> Error {
    Error::config(
        "the user still has a password of the kind used before MySQL 4.1, which protects nothing; \
         set its password again",
    )
}

fn c_string(body: &[u8]) -> String {
    let end = body.iter().position(|b| *b == 0).unwrap_or(body.len());
    String::from_utf8_lossy(&body[..end]).into_owned()
}

/// Takes apart what the server sends, front to back.
pub struct Values<'a>(pub &'a [u8]);

impl<'a> Values<'a> {
    #[inline]
    pub fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let (value, rest) = self.0.split_at_checked(length).ok_or_else(garbled)?;
        self.0 = rest;
        Ok(value)
    }

    #[inline]
    pub fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let (value, rest) = self.0.split_first_chunk().ok_or_else(garbled)?;
        self.0 = rest;
        Ok(*value)
    }

    /// A number written in 1 to 9 bytes. `None` stands for null.
    #[inline]
    pub fn length(&mut self) -> Result<Option<u64>> {
        let [first] = self.array()?;
        Ok(Some(match first {
            0xfb => return Ok(None),
            0xfc => u16::from_le_bytes(self.array()?).into(),
            0xfd => {
                let [a, b, c] = self.array()?;
                u32::from_le_bytes([a, b, c, 0]).into()
            }
            0xfe => u64::from_le_bytes(self.array()?),
            0xff => return Err(garbled()),
            small => small.into(),
        }))
    }

    /// Bytes with their length before them.
    #[inline]
    pub fn bytes(&mut self) -> Result<Option<&'a [u8]>> {
        match self.length()? {
            Some(length) => self.take(length as usize).map(Some),
            None => Ok(None),
        }
    }
}

fn done(packet: &[u8]) -> Result<Done> {
    let mut values = Values(&packet[1..]);
    let rows = values.length()?.ok_or_else(garbled)?;
    values.length()?;
    values.array::<2>()?;
    Ok(Done { rows, warnings: u16::from_le_bytes(values.array()?) })
}

fn text_row(row: &[u8], count: usize) -> Result<Vec<Option<String>>> {
    let mut values = Values(row);
    let text = |value: &[u8]| {
        let bad = |_| Error::new(ErrorClass::BadData, "the server sent text that is not UTF-8");
        String::from_utf8(value.to_vec()).map_err(bad)
    };
    (0..count).map(|_| values.bytes()?.map(text).transpose()).collect()
}

/// Turns what the server reports into an error whose class says what to do about it.
fn server_error(packet: &[u8], name: &str) -> Error {
    let code = packet.get(1..3).map_or(0, |c| u16::from_le_bytes([c[0], c[1]]));
    let rest = packet.get(3..).unwrap_or_default();
    // Before the login there is no state.
    let (state, message) = match rest.split_first_chunk::<6>() {
        Some(([b'#', state @ ..], message)) => (state, message),
        _ => (b"HY000", rest),
    };
    let message = String::from_utf8_lossy(message);
    let why = without_values(code, &message);
    Error::new(classify(code, state), format!("{name} says: {why} [{code}]"))
}

/// Errors end up in logs, where the user's data has no place. The session has the server speak
/// English, so its texts are known.
pub fn without_values(code: u16, message: &str) -> String {
    let value = match code {
        // Duplicate entry '1-x' for key 't.PRIMARY'
        1062 | 1586 => (message.find("entry '"), message.rfind("' for key"), "entry '"),
        // Incorrect integer value: 'x' for column 'c' at row 1
        1366 | 1292 | 1300 | 1411 | 1525 | 1367 | 3854 => {
            let end = message.rfind("' for ").or_else(|| message.rfind('\''));
            (message.find(": '"), end, ": '")
        }
        // BIGINT value is out of range in '...'
        1690 => (message.find(" in '"), message.rfind('\''), " in '"),
        // An error that a trigger or procedure made up may say anything, as a constraint's name may.
        _ => return message.into(),
    };
    match value {
        (Some(from), Some(to), start) if from + start.len() <= to => {
            format!("{}...{}", &message[..from + start.len()], &message[to..])
        }
        (Some(from), _, start) => format!("{}...", &message[..from + start.len()]),
        _ => message.into(),
    }
}

fn classify(code: u16, state: &[u8]) -> ErrorClass {
    use ErrorClass::*;
    match code {
        // Permissions, a server that may not be written to, and names that do not exist.
        1044 | 1045 | 1049 | 1130 | 1142 | 1143 | 1146 | 1148 | 1227 | 1290 | 1370 | 1698
        | 1820 | 1836 | 1862 | 3118 | 3159 | 3948 | 3950 | 4031 | 4151 | 4166 => Config,
        // Waiting, or doing the same again, may help.
        1020
        | 1040
        | 1053
        | 1158..=1161
        | 1184
        | 1203
        | 1205
        | 1213
        | 1226
        | 1317
        | 1412
        | 1613
        | 1614
        | 1637
        | 1927
        | 1969
        | 3024
        | 3058
        | 3101
        | 3572 => Transient,
        1048
        | 1062
        | 1153
        | 1216
        | 1217
        | 1264
        | 1265
        | 1292
        | 1300
        | 1364
        | 1366
        | 1406
        | 1411
        | 1451
        | 1452
        | 1525
        | 1526
        | 1586
        | 1644
        | 1690
        | 3140..=3158
        | 3819
        | 3903
        | 4025 => BadData,
        _ => match &state[..2] {
            b"08" | b"40" => Transient,
            b"22" | b"23" => BadData,
            b"28" => Config,
            b"42" => Schema,
            _ => Fatal,
        },
    }
}

/// The number of an error of the server, or 0.
pub fn code(e: &Error) -> u16 {
    let code = e.message.rsplit_once('[').and_then(|(_, code)| code.strip_suffix(']'));
    code.and_then(|code| code.parse().ok()).unwrap_or(0)
}

/// Whether the server stopped before it could say how a statement ended: it shuts down, or somebody
/// ended the connection.
pub fn was_stopped(e: &Error) -> bool {
    matches!(code(e), 1053 | 1158..=1161 | 1317 | 1927)
}

#[cfg(test)]
mod tests;
