//! A blocking connection to Postgres: the frontend/backend protocol, version 3.0.
//!
//! Written here rather than taken from a crate because the connector needs three things together
//! that none offers: rows of a binary `COPY` without a copy or a task switch per row, the logical
//! replication protocol, and no async runtime. Password hashing comes from `postgres-protocol`.

use crate::settings::{Binding, Settings, Wanted};
use crate::tls;
use elver_sdk::cancel::HookGuard;
use elver_sdk::server::Tls;
use elver_sdk::sql::literal;
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use postgres_protocol::authentication::{md5_hash, sasl};
use rustls::{ClientConnection, StreamOwned};
use socket2::{SockRef, TcpKeepalive};
use std::io::{ErrorKind, Read, Write};
use std::mem::MaybeUninit;
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

/// Large enough that a system call moves many rows.
const READ: usize = 256 << 10;
/// Oldest version whose behaviour this connector is tested against.
const OLDEST: u32 = 15;

pub type Rows = Vec<Vec<Option<String>>>;

pub enum Socket {
    Tcp(TcpStream),
    Unix(UnixStream),
}

impl Socket {
    fn reference(&self) -> SockRef<'_> {
        match self {
            Self::Tcp(s) => SockRef::from(s),
            Self::Unix(s) => SockRef::from(s),
        }
    }
    pub fn try_clone(&self) -> std::io::Result<Self> {
        Ok(match self {
            Self::Tcp(s) => Self::Tcp(s.try_clone()?),
            Self::Unix(s) => Self::Unix(s.try_clone()?),
        })
    }
    /// Ends every blocked call on this connection, in any thread.
    pub fn close(&self) {
        let _ = self.reference().shutdown(Shutdown::Both);
    }
    /// Something has arrived that was not read yet, or the connection has ended.
    fn ready(&self) -> bool {
        let mut byte = [MaybeUninit::uninit()];
        let flags = peek_flags();
        match self.reference().recv_with_flags(&mut byte, flags) {
            Ok(_) => true,
            Err(e) => !matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted),
        }
    }
}

/// Look, but neither take nor wait. The numbers are the same on Linux and macOS for `MSG_PEEK`, and
/// differ for `MSG_DONTWAIT`.
fn peek_flags() -> i32 {
    const PEEK: i32 = 2;
    const DONTWAIT: i32 = if cfg!(target_os = "linux") { 0x40 } else { 0x80 };
    PEEK | DONTWAIT
}

impl Read for Socket {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Tcp(s) => s.read(buf),
            Self::Unix(s) => s.read(buf),
        }
    }
}

impl Write for Socket {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Tcp(s) => s.write(buf),
            Self::Unix(s) => s.write(buf),
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

enum Stream {
    Plain(Socket),
    Tls(Box<StreamOwned<ClientConnection, Socket>>),
}

impl Stream {
    fn socket(&self) -> &Socket {
        match self {
            Self::Plain(s) => s,
            Self::Tls(s) => &s.sock,
        }
    }
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(s) => s.read(buf),
            Self::Tls(s) => s.read(buf),
        }
    }
    fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        match self {
            Self::Plain(s) => s.write_all(buf),
            Self::Tls(s) => {
                s.write_all(buf)?;
                s.flush()
            }
        }
    }
    /// Reading would give something at once.
    fn ready(&mut self) -> bool {
        match self {
            Self::Plain(s) => s.ready(),
            // What arrived may be part of the TLS conversation only.
            Self::Tls(s) => {
                let pending = |c: &mut ClientConnection| {
                    c.process_new_packets()
                        .map_or(true, |state| state.plaintext_bytes_to_read() > 0)
                };
                pending(&mut s.conn)
                    || (s.sock.ready()
                        && (s.conn.read_tls(&mut s.sock).is_err() || pending(&mut s.conn)))
            }
        }
    }
}

/// What it takes to ask the server to stop whatever a connection is doing.
#[derive(Clone)]
pub struct Canceller {
    settings: Settings,
    host: (String, u16),
    pid: u32,
    key: u32,
}

impl Canceller {
    /// Best effort, and never blocks the caller.
    pub fn cancel(&self) {
        let this = self.clone();
        std::thread::spawn(move || {
            let Ok(mut stream) = dial(&this.settings, &this.host) else { return };
            let mut message = 16u32.to_be_bytes().to_vec();
            for part in [80_877_102u32, this.pid, this.key] {
                message.extend(part.to_be_bytes());
            }
            let _ = stream.write_all(&message);
            // The server closes the connection once it has sent the signal.
            let _ = stream.read(&mut [0]);
        });
    }
}

pub struct Connection {
    stream: Stream,
    host: (String, u16),
    settings: Settings,
    pid: u32,
    key: u32,
    /// Major version of the server.
    pub version: u32,
    input: Vec<u8>,
    /// The part of `input` that was received and not yet handled.
    start: usize,
    end: usize,
    /// Nothing more can be said over this connection.
    lost: bool,
}

fn lost(e: std::io::Error) -> Error {
    let why = match e.kind() {
        ErrorKind::UnexpectedEof => "the server closed the connection".to_string(),
        ErrorKind::WouldBlock | ErrorKind::TimedOut => "the server does not answer".to_string(),
        _ => e.to_string(),
    };
    Error::new(ErrorClass::Transient, format!("lost the connection to Postgres: {why}"))
}

/// Opens a socket and, if wanted, encrypts it.
fn dial(settings: &Settings, (host, port): &(String, u16)) -> Result<Stream> {
    let failed = |e: std::io::Error| {
        let why = format!("cannot connect to Postgres at {host} port {port}: {e}");
        Error::new(ErrorClass::Transient, why)
    };
    if host.starts_with('/') {
        let path = Path::new(host).join(format!(".s.PGSQL.{port}"));
        let socket = Socket::Unix(UnixStream::connect(path).map_err(failed)?);
        socket
            .reference()
            .set_read_timeout(Some(settings.server.connect_timeout))
            .map_err(failed)?;
        // It never leaves this machine.
        return Ok(Stream::Plain(socket));
    }
    let mut last = std::io::Error::new(ErrorKind::NotFound, "the name has no address");
    let mut found = None;
    for address in (host.as_str(), *port).to_socket_addrs().map_err(failed)? {
        match TcpStream::connect_timeout(&address, settings.server.connect_timeout) {
            Ok(socket) => {
                found = Some(socket);
                break;
            }
            Err(e) => last = e,
        }
    }
    let socket = found.ok_or_else(|| failed(last))?;
    socket.set_nodelay(true).map_err(failed)?;
    let mut socket = Socket::Tcp(socket);
    // Notices a server or a network that has gone without saying so.
    let keepalive = TcpKeepalive::new()
        .with_time(Duration::from_secs(30))
        .with_interval(Duration::from_secs(10))
        .with_retries(3);
    socket.reference().set_tcp_keepalive(&keepalive).map_err(failed)?;
    #[cfg(target_os = "linux")]
    socket.reference().set_tcp_user_timeout(Some(Duration::from_secs(60))).map_err(failed)?;
    socket.reference().set_read_timeout(Some(settings.server.connect_timeout)).map_err(failed)?;

    if settings.server.tls == Tls::Disable {
        return Ok(Stream::Plain(socket));
    }
    socket.write_all(&[0, 0, 0, 8, 4, 210, 22, 47]).map_err(failed)?;
    let mut answer = [0];
    socket.read_exact(&mut answer).map_err(failed)?;
    if answer[0] != b'S' {
        if settings.server.tls == Tls::Prefer {
            return Ok(Stream::Plain(socket));
        }
        return Err(Error::config(format!(
            "the server at {host} does not offer TLS, which sslmode asks for"
        )));
    }
    let name = host.trim_end_matches('.').to_string();
    let name = rustls::pki_types::ServerName::try_from(name)
        .map_err(|_| Error::config(format!("{host:?} is not a name that TLS can check")))?;
    let connection = ClientConnection::new(Arc::new(tls::config(settings)?), name)
        .map_err(|e| Error::config(format!("TLS cannot be set up: {e}")))?;
    let mut stream = StreamOwned::new(connection, socket);
    while stream.conn.is_handshaking() {
        stream.conn.complete_io(&mut stream.sock).map_err(|e| {
            let certificate = e.get_ref().and_then(|e| e.downcast_ref::<rustls::Error>());
            match certificate {
                Some(e) => Error::config(format!(
                    "no trusted connection to {host}: {e}. Set sslrootcert to the authority that \
                     signed the server's certificate, or choose another sslmode"
                )),
                None => failed(e),
            }
        })?;
    }
    Ok(Stream::Tls(Box::new(stream)))
}

impl Connection {
    /// Connects to the first host that answers and is of the wanted kind.
    pub fn open(settings: &Settings, cancel: &Cancel) -> Result<Self> {
        Self::open_as(settings, false, cancel)
    }

    /// A connection that speaks replication commands as well as simple queries.
    pub fn replication(settings: &Settings, cancel: &Cancel) -> Result<Self> {
        Self::open_as(settings, true, cancel)
    }

    fn open_as(settings: &Settings, replication: bool, cancel: &Cancel) -> Result<Self> {
        let mut problems: Vec<Error> = vec![];
        for host in &settings.server.hosts {
            cancel.check()?;
            match Self::login(settings, host, replication, cancel).and_then(|mut c| {
                c.check_wanted()?;
                Ok(c)
            }) {
                Ok(connection) => return Ok(connection),
                Err(e) => problems.push(e),
            }
        }
        // One that may pass says more than one that will not, if another host could still work.
        let transient = problems.iter().position(|e| e.class == ErrorClass::Transient);
        let class = transient.map_or(ErrorClass::Config, |_| ErrorClass::Transient);
        if problems.len() == 1 {
            return Err(problems.remove(0));
        }
        let all: Vec<_> = problems.into_iter().map(|e| e.message).collect();
        Err(Error::new(class, all.join("; ")))
    }

    fn login(
        settings: &Settings,
        host: &(String, u16),
        replication: bool,
        cancel: &Cancel,
    ) -> Result<Self> {
        let mut this = Self {
            stream: dial(settings, host)?,
            host: host.clone(),
            settings: settings.clone(),
            pid: 0,
            key: 0,
            version: 0,
            input: vec![0; 8 << 10],
            start: 0,
            end: 0,
            lost: false,
        };
        let mut startup = 196_608u32.to_be_bytes().to_vec();
        let mut parameters = vec![
            ("user", settings.server.user.as_str()),
            ("database", &settings.server.database),
            ("application_name", &settings.application),
            ("client_encoding", "UTF8"),
        ];
        if replication {
            parameters.push(("replication", "database"));
        }
        for (name, value) in parameters {
            startup.extend(name.bytes().chain([0]).chain(value.bytes()).chain([0]));
        }
        startup.push(0);
        let length = (startup.len() as u32 + 4).to_be_bytes();
        let guard = this.cut_on(cancel)?;
        this.write(&[&length[..], &startup].concat())?;
        this.authenticate()?;
        if this.version < OLDEST {
            let version = this.version;
            return Err(Error::config(format!(
                "this server speaks as Postgres {version}; {OLDEST} or newer is needed"
            )));
        }
        let socket = this.stream.socket();
        socket.reference().set_read_timeout(None).map_err(lost)?;
        this.set_session()?;
        drop(guard);
        Ok(this)
    }

    fn authenticate(&mut self) -> Result<()> {
        let mut scram: Option<sasl::ScramSha256> = None;
        let user = self.settings.server.user.clone();
        let password = self.settings.server.password.clone();
        let need = || {
            let why = format!("the server asks for the password of user {user:?}; set `password`");
            password.as_deref().ok_or_else(|| Error::config(why))
        };
        let refused = |e: std::io::Error| Error::config(format!("could not log in: {e}"));
        let must_bind = self.settings.binding == Binding::Require;
        // Whether this login uses the certificate, and whether the server proved its part of it.
        let (mut binds, mut bound) = (false, false);
        loop {
            let (tag, body) = self.message()?;
            let body = &body.to_vec()[..];
            match tag {
                b'R' => {
                    let (kind, data) = body.split_first_chunk().ok_or_else(garbled)?;
                    match u32::from_be_bytes(*kind) {
                        0 if must_bind && !bound => {
                            return Err(Error::config(
                                "channel_binding=require, but the server did not use it",
                            ))
                        }
                        0 => {}
                        3 => {
                            let answer = [need()?.as_bytes(), &[0]].concat();
                            self.send(b'p', &answer)?;
                        }
                        5 => {
                            let salt = data.try_into().map_err(|_| garbled())?;
                            let hash = md5_hash(user.as_bytes(), need()?.as_bytes(), salt);
                            self.send(b'p', &[hash.as_bytes(), &[0]].concat())?;
                        }
                        10 => {
                            let offered: Vec<Vec<u8>> =
                                data.split(|b| *b == 0).map(<[u8]>::to_vec).collect();
                            let has = |name: &str| offered.iter().any(|m| m == name.as_bytes());
                            let (plus, plain) =
                                (has(sasl::SCRAM_SHA_256_PLUS), has(sasl::SCRAM_SHA_256));
                            let hash = self.certificate_hash();
                            let (name, binding) = match hash {
                                Some(hash) if plus => {
                                    binds = true;
                                    let hash = sasl::ChannelBinding::tls_server_end_point(hash);
                                    (sasl::SCRAM_SHA_256_PLUS, hash)
                                }
                                Some(_) if plain => {
                                    (sasl::SCRAM_SHA_256, sasl::ChannelBinding::unrequested())
                                }
                                None if plain => {
                                    (sasl::SCRAM_SHA_256, sasl::ChannelBinding::unsupported())
                                }
                                _ => {
                                    return Err(Error::config(
                                        "the server offers no way to log in that Elver knows",
                                    ))
                                }
                            };
                            let login = sasl::ScramSha256::new(need()?.as_bytes(), binding);
                            let first = login.message();
                            let mut answer = [name.as_bytes(), &[0]].concat();
                            answer.extend((first.len() as u32).to_be_bytes());
                            answer.extend(first);
                            self.send(b'p', &answer)?;
                            scram = Some(login);
                        }
                        11 => {
                            let login = scram.as_mut().ok_or_else(garbled)?;
                            login.update(data).map_err(refused)?;
                            let answer = login.message().to_vec();
                            self.send(b'p', &answer)?;
                        }
                        12 => {
                            scram.as_mut().ok_or_else(garbled)?.finish(data).map_err(refused)?;
                            bound = binds;
                        }
                        kind => {
                            let name = match kind {
                                7..=9 => "Kerberos or SSPI",
                                _ => "a method Elver does not know",
                            };
                            return Err(Error::config(format!(
                                "the server wants user {user:?} to log in with {name}; use a \
                                 password or a client certificate"
                            )));
                        }
                    }
                }
                b'K' => {
                    let number = |i: usize| -> Result<u32> {
                        let bytes = body.get(i..i + 4).ok_or_else(garbled)?;
                        Ok(u32::from_be_bytes(bytes.try_into().map_err(|_| garbled())?))
                    };
                    (self.pid, self.key) = (number(0)?, number(4)?);
                }
                b'S' => {
                    let mut parts = body.split(|b| *b == 0);
                    if parts.next() == Some(b"server_version") {
                        let version = parts.next().unwrap_or_default();
                        let digits = version.iter().take_while(|b| b.is_ascii_digit());
                        let version = digits.fold(0, |n, b| n * 10 + u32::from(b - b'0'));
                        self.version = version;
                    }
                }
                b'E' => return Err(server_error(body)),
                b'Z' => return Ok(()),
                _ => {}
            }
        }
    }

    fn certificate_hash(&self) -> Option<Vec<u8>> {
        match &self.stream {
            Stream::Tls(s) if self.settings.binding != Binding::Disable => {
                tls::end_point(s.conn.peer_certificates()?.first()?)
            }
            _ => None,
        }
    }

    /// Makes everything this program sees and does independent of how the server is set up.
    fn set_session(&mut self) -> Result<()> {
        let mut settings = vec![
            ("timezone", "UTC"),
            ("datestyle", "ISO, MDY"),
            ("intervalstyle", "postgres"),
            ("extra_float_digits", "1"),
            ("bytea_output", "hex"),
            ("standard_conforming_strings", "on"),
            ("array_nulls", "on"),
            ("xmloption", "content"),
            ("quote_all_identifiers", "off"),
            ("default_transaction_isolation", "read committed"),
            ("client_min_messages", "warning"),
            // Fail rather than quietly leave out rows that a policy hides.
            ("row_security", "off"),
            // A large load takes as long as it takes. Cancelling works without these.
            ("statement_timeout", "0"),
            ("idle_in_transaction_session_timeout", "0"),
            ("idle_session_timeout", "0"),
            ("lock_timeout", "0"),
            // Compiling pays off for few queries here and delays all of them.
            ("jit", "off"),
            // Locks must not outlive a machine that has gone.
            ("tcp_keepalives_idle", "30"),
            ("tcp_keepalives_interval", "10"),
            ("tcp_keepalives_count", "3"),
        ];
        if self.version >= 17 {
            settings.push(("transaction_timeout", "0"));
        }
        let set: Vec<_> = settings
            .iter()
            .map(|(name, value)| format!("pg_catalog.set_config('{name}', '{value}', false)"))
            .collect();
        // Built-in names must mean what they say even if someone's search_path hides them. The rest
        // of the path stays, because the user's own functions and triggers may rely on it.
        self.batch(&format!(
            "SELECT {}; \
             SELECT pg_catalog.set_config('search_path', 'pg_catalog, ' || s, false) \
             FROM pg_catalog.current_setting('search_path') AS s WHERE s LIKE '%pg_catalog%'; \
             SELECT pg_catalog.set_config('synchronous_commit', 'on', false) \
             WHERE pg_catalog.current_setting('synchronous_commit') = 'off'",
            set.join(", ")
        ))?;
        // Such a database holds bytes, not text. Without this one bad value would end a whole read.
        self.batch(
            "SELECT pg_catalog.set_config('client_encoding', 'SQL_ASCII', false) \
             WHERE pg_catalog.current_setting('server_encoding') = 'SQL_ASCII'",
        )?;
        // Lets the server stop working for a client that has gone. Not every platform can.
        let _ = self.batch("SET client_connection_check_interval = '1s'");
        Ok(())
    }

    fn check_wanted(&mut self) -> Result<()> {
        if self.settings.wanted == Wanted::Any {
            return Ok(());
        }
        let sql = "SELECT pg_is_in_recovery()::text, current_setting('transaction_read_only')";
        let row = self.simple(sql)?.into_iter().next().unwrap_or_default();
        let standby = row.first().and_then(|v| v.as_deref()) == Some("true");
        let read_only = standby || row.get(1).and_then(|v| v.as_deref()) == Some("on");
        let fits = match self.settings.wanted {
            Wanted::Any => true,
            Wanted::ReadWrite => !read_only,
            Wanted::ReadOnly => read_only,
            Wanted::Primary => !standby,
            Wanted::Standby => standby,
        };
        if fits {
            return Ok(());
        }
        let why =
            format!("the server at {} is not what target_session_attrs asks for", self.host.0);
        Err(Error::new(ErrorClass::Transient, why))
    }

    /// Settings for more connections to the very same server.
    pub fn same_server(&self) -> Settings {
        let mut same = self.settings.clone();
        same.server.hosts = vec![self.host.clone()];
        same.wanted = Wanted::Any;
        same
    }

    pub fn canceller(&self) -> Canceller {
        let (settings, host) = (self.settings.clone(), self.host.clone());
        Canceller { settings, host, pid: self.pid, key: self.key }
    }

    /// The server cannot be asked any more, so what it did last may be unknown.
    pub fn is_lost(&self) -> bool {
        self.lost
    }

    /// Cuts the connection when cancelled, which ends whatever it is waiting for.
    pub fn cut_on(&self, cancel: &Cancel) -> Result<HookGuard> {
        let socket = self.stream.socket().try_clone().map_err(lost)?;
        Ok(cancel.on_cancel(move || socket.close()))
    }

    // Messages.

    fn write(&mut self, bytes: &[u8]) -> Result<()> {
        let written = self.stream.write_all(bytes);
        written.map_err(|e| {
            self.lost = true;
            // The server usually said why before it hung up.
            self.last_words().unwrap_or_else(|| lost(e))
        })
    }

    fn last_words(&mut self) -> Option<Error> {
        let timeout = Some(Duration::from_secs(1));
        self.stream.socket().reference().set_read_timeout(timeout).ok()?;
        loop {
            match self.message().ok()? {
                (b'E', body) => return Some(server_error(body)),
                _ => continue,
            }
        }
    }

    pub fn send(&mut self, tag: u8, body: &[u8]) -> Result<()> {
        let mut message = Vec::with_capacity(body.len() + 5);
        put(&mut message, tag, body);
        self.write(&message)
    }

    /// The next message, whatever it is. Its body is valid until the next call.
    pub fn message(&mut self) -> Result<(u8, &[u8])> {
        self.fill(5)?;
        let head = &self.input[self.start..self.start + 5];
        let tag = head[0];
        let length = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        if !(4..1 << 31).contains(&length) {
            self.lost = true;
            return Err(garbled());
        }
        self.fill(length + 1)?;
        let body = self.start + 5..self.start + 1 + length;
        self.start = body.end;
        Ok((tag, &self.input[body]))
    }

    /// Waits until `wanted` bytes are there.
    fn fill(&mut self, wanted: usize) -> Result<()> {
        while self.end - self.start < wanted {
            if self.start == self.end {
                (self.start, self.end) = (0, 0);
            }
            if self.start + wanted > self.input.len() || self.input.len() - self.end < 1024 {
                if self.start > 0 {
                    self.input.copy_within(self.start..self.end, 0);
                    self.end -= self.start;
                    self.start = 0;
                }
                // Only as data arrives: what is not Postgres may seem to announce gigabytes.
                if wanted > self.input.len() && self.input.len() - self.end < 1024 {
                    self.input.resize(self.input.len() * 2, 0);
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

    /// Something can be read without waiting.
    pub fn ready(&mut self) -> bool {
        self.end > self.start || self.stream.ready()
    }

    /// Reads up to where the server is ready again, and returns the first error on the way.
    fn settle(&mut self, mut first: Option<Error>) -> Result<()> {
        loop {
            match self.message() {
                Ok((b'Z', _)) => return first.map_or(Ok(()), Err),
                Ok((b'E', body)) => {
                    let e = server_error(body);
                    first.get_or_insert(e);
                }
                Ok(_) => {}
                Err(e) => return Err(first.unwrap_or(e)),
            }
        }
    }

    // Statements.

    /// Statements without parameters, in one go. Returns the rows of all of them.
    pub fn simple(&mut self, sql: &str) -> Result<Rows> {
        self.send(b'Q', &[sql.as_bytes(), &[0]].concat())?;
        self.collect().map(|(rows, _)| rows)
    }

    pub fn batch(&mut self, sql: &str) -> Result<()> {
        self.simple(sql).map(drop)
    }

    /// One statement. Parameters are text, and so are the values that come back.
    pub fn query(&mut self, sql: &str, params: &[&str]) -> Result<Rows> {
        self.run(sql, params).map(|(rows, _)| rows)
    }

    /// Like [`query`](Self::query), and also returns what the server says it did.
    pub fn run(&mut self, sql: &str, params: &[&str]) -> Result<(Rows, String)> {
        let mut out = vec![];
        put(&mut out, b'P', &[&[0], sql.as_bytes(), &[0, 0, 0]].concat());
        let mut bind = vec![0, 0, 0, 0];
        bind.extend((params.len() as u16).to_be_bytes());
        for p in params {
            bind.extend((p.len() as u32).to_be_bytes());
            bind.extend(p.as_bytes());
        }
        bind.extend([0, 0]);
        put(&mut out, b'B', &bind);
        put(&mut out, b'E', &[0, 0, 0, 0, 0]);
        put(&mut out, b'S', &[]);
        self.write(&out)?;
        self.collect()
    }

    fn collect(&mut self) -> Result<(Rows, String)> {
        let (mut rows, mut done, mut failed) = (vec![], String::new(), None);
        loop {
            match self.message().map_err(|e| failed.take().unwrap_or(e))? {
                (b'D', body) => rows.push(text_row(body)?),
                (b'C', body) => done = c_string(body),
                (b'E', body) => {
                    let e = server_error(body);
                    failed.get_or_insert(e);
                }
                (b'Z', _) => return failed.map_or(Ok((rows, done)), Err),
                _ => {}
            }
        }
    }

    // COPY.

    /// Sends a statement that answers by copying, and waits until the server is ready to.
    pub fn start_copy(&mut self, sql: &str) -> Result<()> {
        self.send(b'Q', &[sql.as_bytes(), &[0]].concat())?;
        loop {
            match self.message()? {
                (b'G' | b'H' | b'W', _) => break,
                (b'E', body) => {
                    let e = server_error(body);
                    return self.settle(Some(e));
                }
                (b'Z', _) => return Err(garbled()),
                _ => {}
            }
        }
        if self.input.len() < READ {
            self.input.resize(READ, 0);
        }
        Ok(())
    }

    /// The next piece of a `COPY ... TO STDOUT`, in binary one row each. `None` at the end.
    pub fn copied(&mut self) -> Result<Option<&[u8]>> {
        loop {
            // Borrow twice, because a returned borrow would last through the loop.
            self.fill(5)?;
            let head = &self.input[self.start..self.start + 5];
            if head[0] == b'd' {
                let (_, body) = self.message()?;
                return Ok(Some(body));
            }
            match self.message()? {
                (b'c', _) => {
                    self.settle(None)?;
                    return Ok(None);
                }
                (b'E', body) => {
                    let e = server_error(body);
                    self.settle(Some(e))?;
                }
                (b'Z', _) => return Err(garbled()),
                _ => {}
            }
        }
    }

    /// Sends data of a `COPY ... FROM STDIN`. Fails soon after the server has refused something.
    pub fn copy(&mut self, data: &[u8]) -> Result<()> {
        // The server takes everything in, even after an error, so look for one.
        while self.ready() {
            if let (b'E', body) = self.message()? {
                let e = server_error(body);
                // It waits for the end of the data before it is ready again.
                self.send(b'c', &[])?;
                return self.settle(Some(e));
            }
        }
        for piece in data.chunks(1 << 20) {
            let mut head = [b'd'; 5];
            head[1..].copy_from_slice(&(piece.len() as u32 + 4).to_be_bytes());
            self.write(&head)?;
            self.write(piece)?;
        }
        Ok(())
    }

    /// Ends the copy and returns how many rows the server took.
    pub fn end_copy(&mut self) -> Result<u64> {
        self.send(b'c', &[])?;
        let (_, done) = self.collect()?;
        let rows = done.strip_prefix("COPY ").and_then(|n| n.parse().ok());
        rows.ok_or_else(|| Error::fatal(format!("COPY ended with {done:?}")))
    }

    /// Takes back everything copied so far.
    pub fn fail_copy(&mut self) -> Result<()> {
        self.send(b'f', b"abandoned\0")?;
        // Failing is what was asked for.
        self.collect().map(drop).or_else(|e| if self.lost { Err(e) } else { Ok(()) })
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        if !self.lost {
            let _ = self.stream.write_all(&[b'X', 0, 0, 0, 4]);
        }
        self.stream.socket().close();
    }
}

fn put(out: &mut Vec<u8>, tag: u8, body: &[u8]) {
    out.push(tag);
    out.extend((body.len() as u32 + 4).to_be_bytes());
    out.extend(body);
}

pub fn garbled() -> Error {
    Error::fatal("the server sent something that is not the Postgres protocol")
}

fn c_string(body: &[u8]) -> String {
    let end = body.iter().position(|b| *b == 0).unwrap_or(body.len());
    String::from_utf8_lossy(&body[..end]).into_owned()
}

fn text_row(body: &[u8]) -> Result<Vec<Option<String>>> {
    let (count, mut rest) = body.split_first_chunk::<2>().ok_or_else(garbled)?;
    let mut row = Vec::with_capacity(u16::from_be_bytes(*count).into());
    for _ in 0..u16::from_be_bytes(*count) {
        let (length, after) = rest.split_first_chunk::<4>().ok_or_else(garbled)?;
        let length = i32::from_be_bytes(*length);
        rest = after;
        row.push(match usize::try_from(length) {
            Ok(length) => {
                let (value, after) = rest.split_at_checked(length).ok_or_else(garbled)?;
                rest = after;
                let text = std::str::from_utf8(value).map_err(|_| {
                    Error::new(ErrorClass::BadData, "the server sent text that is not UTF-8")
                })?;
                Some(text.to_string())
            }
            Err(_) => None,
        });
    }
    Ok(row)
}

/// Turns what the server reports into an error whose class says what to do about it.
pub fn server_error(body: &[u8]) -> Error {
    let (mut code, mut message, mut detail, mut hint) = Default::default();
    for field in body.split(|b| *b == 0).filter(|f| !f.is_empty()) {
        let text = String::from_utf8_lossy(&field[1..]).into_owned();
        match field[0] {
            b'C' => code = text,
            b'M' => message = text,
            b'D' => detail = text,
            b'H' => hint = text,
            _ => {}
        }
    }
    let class = classify(&code);
    let mut why = without_values(&code, message);
    if let Some(detail) = safe_detail(&code, detail) {
        why += &format!(" ({detail})");
    }
    if !hint.is_empty() {
        why += &format!(". Hint: {hint}");
    }
    Error::new(class, format!("Postgres says: {why} [{code}]"))
}

/// Marks both ends of a reason that a statement of this program gives, see [`reason`].
const REASON: char = '\u{1}';

/// Text that explains itself if a statement fails to read it as a number: the error then says only
/// this, instead of something about numbers.
pub fn reason(why: &str) -> String {
    literal(&format!("{REASON}{why}{REASON}"))
}

/// Errors end up in logs, where the user's data has no place. These rules do not depend on the
/// language of the server: what class 22 quotes is the value that was wrong.
fn without_values(code: &str, message: String) -> String {
    if let Some((_, rest)) = message.split_once(REASON) {
        return rest.split(REASON).next().unwrap_or_default().into();
    }
    match code {
        // Names encodings, and then the bytes: `"UTF8": 0xff 0xfe`.
        "22021" | "22P05" => {
            let mut words: Vec<_> = message.split(' ').collect();
            words.iter_mut().filter(|w| w.starts_with("0x")).for_each(|w| *w = "...");
            words.dedup_by(|a, b| *a == "..." && a == b);
            words.join(" ")
        }
        _ if code.starts_with("22") => unquoted(&message),
        _ => message,
    }
}

/// Replaces everything from the first quote to the last, because values may contain quotes.
fn unquoted(text: &str) -> String {
    let quote = |c: char| "\"„“”«»‹›「」『』‘’".contains(c);
    match (text.find(quote), text.char_indices().rfind(|(_, c)| quote(*c))) {
        (Some(from), Some((to, last))) if from < to => {
            format!("{}...{}", &text[..from], &text[to + last.len_utf8()..])
        }
        // Without its pair, nobody knows where the value ends.
        (Some(from), _) => format!("{}...", &text[..from]),
        _ => text.into(),
    }
}

/// `None` if the detail is nothing but data, or empty.
fn safe_detail(code: &str, detail: String) -> Option<String> {
    // `Key (a, b)=(1, x) already exists.`, and with spaces for keys of partitions. Expressions may
    // be keys too, so the names end where the values begin.
    let values = [")=(", ") = ("].iter().filter_map(|m| detail.find(m)).min();
    if let Some(names) = values {
        let after = detail.rfind(')').map_or("", |end| &detail[end + 1..]);
        return Some(format!("{}){after}", &detail[..names]));
    }
    // The other details of a broken NOT NULL, CHECK or view rule show the whole row.
    let row = matches!(code, "23502" | "23514" | "44000");
    if detail.is_empty() || row || detail.starts_with("Failing row contains") {
        return None;
    }
    Some(if code.starts_with("22") { unquoted(&detail) } else { detail })
}

fn classify(code: &str) -> ErrorClass {
    use ErrorClass::*;
    match code {
        // Permissions, and a server that may not be written to.
        "42501" | "25006" => Config,
        "42P01" | "3D000" | "3F000" | "0A000" => Config,
        // Disk full: waiting does not help.
        "53100" => Fatal,
        "57014" | "55006" | "55P03" | "57P05" | "40003" => Transient,
        "P0001" => BadData,
        _ => match code.get(..2).unwrap_or_default() {
            "08" | "40" | "53" | "57" => Transient,
            "22" | "23" | "44" | "54" => BadData,
            "28" => Config,
            "42" => Schema,
            _ => Fatal,
        },
    }
}

/// The five characters that say exactly what went wrong.
pub fn code(e: &Error) -> &str {
    let code = e.message.rsplit_once('[').and_then(|(_, code)| code.strip_suffix(']'));
    code.filter(|c| c.len() == 5).unwrap_or_default()
}

/// An array literal of texts, for parameters like `$1::text[]`.
pub fn array<'a>(values: impl IntoIterator<Item = Option<&'a str>>) -> String {
    let mut out = String::from("{");
    for value in values {
        if out.len() > 1 {
            out.push(',');
        }
        match value {
            None => out += "NULL",
            Some(value) => {
                out.push('"');
                for c in value.chars() {
                    if matches!(c, '"' | '\\') {
                        out.push('\\');
                    }
                    out.push(c);
                }
                out.push('"');
            }
        }
    }
    out.push('}');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn says(code: &str, message: &str, detail: &str) -> String {
        let body = format!("SERROR\0C{code}\0M{message}\0D{detail}\0\0");
        server_error(body.as_bytes()).message
    }

    #[test]
    fn errors_name_columns_but_never_show_values() {
        let unique = "duplicate key value violates unique constraint \"t_pkey\"";
        for (code, message, detail, expected) in [
            (
                "23505",
                unique,
                "Key (id)=(1) already exists.",
                "duplicate key value violates unique constraint \"t_pkey\" (Key (id) already exists.)",
            ),
            (
                "23505",
                "u",
                "Key (lower(a), b)=(x)=(y, z) already exists.",
                "u (Key (lower(a), b) already exists.)",
            ),
            (
                "23503",
                "f",
                "Key (a)=(secret) is not present in table \"o\".",
                "f (Key (a) is not present in table \"o\".)",
            ),
            ("23505", "u", "Schlüssel »(id)=(1)« existiert bereits.", "u (Schlüssel »(id)« existiert bereits.)"),
            (
                "23P01",
                "e",
                "Key (r)=([1,2)) conflicts with existing key (r)=([1,3)).",
                "e (Key (r).)",
            ),
            (
                "23514",
                "no partition of relation \"t\" found for row",
                "Partition key of the failing row contains (a) = (5).",
                "no partition of relation \"t\" found for row (Partition key of the failing row contains (a).)",
            ),
            (
                "23502",
                "null value in column \"v\" violates not-null constraint",
                "Fehlgeschlagene Zeile enthält (1, null).",
                "null value in column \"v\" violates not-null constraint",
            ),
            (
                "22P02",
                "invalid input syntax for type integer: \"a\"b\"",
                "",
                "invalid input syntax for type integer: ...",
            ),
            (
                "22P02",
                "ungültige Eingabesyntax für Typ integer: »abc«",
                "",
                "ungültige Eingabesyntax für Typ integer: ...",
            ),
            (
                "22003",
                "value \"99999\" is out of range for type smallint",
                "",
                "value ... is out of range for type smallint",
            ),
            (
                "22003",
                "numeric field overflow",
                "A field with precision 5, scale 2 must round to an absolute value less than 10^3.",
                "numeric field overflow (A field with precision 5, scale 2 must round to an \
                 absolute value less than 10^3.)",
            ),
            (
                "22021",
                "invalid byte sequence for encoding \"UTF8\": 0xc3 0x28",
                "",
                "invalid byte sequence for encoding \"UTF8\": ...",
            ),
            (
                "22P02",
                "invalid input syntax for type json",
                "Token \"secret\" is invalid.",
                "invalid input syntax for type json (Token ... is invalid.)",
            ),
            ("42703", "column \"v\" does not exist", "", "column \"v\" does not exist"),
        ] {
            assert_eq!(says(code, message, detail), format!("Postgres says: {expected} [{code}]"));
        }
    }

    #[test]
    fn a_reason_of_our_own_is_all_that_is_said() {
        let why = reason("a value of column \"n\" does not fit \"char\"");
        let message =
            format!("invalid input syntax for type integer: \"{}\"", why.trim_matches('\''));
        let e = says("22P02", &message, "");
        assert_eq!(e, "Postgres says: a value of column \"n\" does not fit \"char\" [22P02]");
    }
}
