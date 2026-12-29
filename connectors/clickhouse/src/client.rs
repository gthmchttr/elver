//! The ClickHouse HTTP interface, spoken directly: one POST per query, rows as Arrow IPC
//! for data and TSV for the small answers. The password goes in a header, never in a URL
//! or a message.

use crate::settings::Settings;
use elver_sdk::cancel::HookGuard;
use elver_sdk::protocol::{Error, ErrorClass, Result};
use elver_sdk::server::{Stream, Tls};
use elver_sdk::sql::{random, Table};
use elver_sdk::Cancel;
use std::io::Read;
use std::time::{Duration, Instant};

pub struct Client {
    settings: Settings,
    conn: Option<Conn>,
    /// Starts the id of every query, so that others can find and stop them.
    tag: Option<String>,
}

struct Conn {
    stream: Stream,
    host: String,
    /// Bytes read past the end of the last response, kept for the next one.
    spare: Vec<u8>,
    used: Instant,
}

/// The server closes a connection that waited for longer, which would look like a lost request.
const IDLE: Duration = Duration::from_secs(2);

/// Sent with every query, so that a profile of the user cannot change what it means. A limit that
/// ends a query early must fail it, never make a part of the rows look like all of them.
const SETTINGS: &[(&str, &str)] = &[
    ("session_timezone", "UTC"),
    ("output_format_arrow_string_as_string", "0"),
    ("output_format_arrow_fixed_string_as_fixed_byte_array", "0"),
    ("output_format_arrow_compression_method", "none"),
    ("output_format_json_quote_64bit_integers", "0"),
    ("output_format_json_quote_denormals", "1"),
    ("result_overflow_mode", "throw"),
    ("read_overflow_mode", "throw"),
    ("read_overflow_mode_leaf", "throw"),
    ("timeout_overflow_mode", "throw"),
    ("timeout_overflow_mode_leaf", "throw"),
    ("set_overflow_mode", "throw"),
    ("join_overflow_mode", "throw"),
    ("group_by_overflow_mode", "throw"),
    ("sort_overflow_mode", "throw"),
    ("distinct_overflow_mode", "throw"),
    ("join_use_nulls", "0"),
    ("transform_null_in", "0"),
    // A column that is read as another type is still compared as what it is.
    ("prefer_column_name_to_alias", "1"),
    ("input_format_null_as_default", "0"),
    ("insert_null_as_default", "0"),
    ("async_insert", "0"),
    ("optimize_on_insert", "0"),
    ("alter_sync", "1"),
    ("mutations_sync", "1"),
    // The names of many parts make a long query.
    ("max_query_size", "1000000000"),
    // Dropping the old table is a part of replacing it, however large it is.
    ("max_table_size_to_drop", "0"),
    ("do_not_merge_across_partitions_select_final", "0"),
    // A bare UNION in a user's `where` means what it means in standard SQL.
    ("union_default_mode", "DISTINCT"),
    // Time and Time64 are experimental before 25.12.
    ("enable_time_time64_type", "1"),
];

/// What ends every Arrow stream that is complete.
const ARROW_END: [u8; 8] = [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];

impl Client {
    pub fn new(settings: Settings) -> Self {
        Self { settings, conn: None, tag: None }
    }

    pub fn tagged(settings: Settings, tag: String) -> Self {
        Self { settings, conn: None, tag: Some(tag) }
    }

    /// A statement that answers nothing: DDL, an insert-select. The server is told to finish the
    /// query before answering, so an error is an error status and never text trailing a success.
    pub fn execute(&mut self, cancel: &Cancel, sql: &str) -> Result<()> {
        self.request(cancel, &[], sql.as_bytes()).map(drop)
    }

    /// A small answer as rows of text, `None` for NULL. `sql` is a SELECT with no FORMAT.
    pub fn query(&mut self, cancel: &Cancel, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        let (body, _) = self.request(cancel, &[], format!("{sql} FORMAT TSV").as_bytes())?;
        let text = String::from_utf8(body)
            .map_err(|_| Error::fatal("ClickHouse answered with text that is not UTF-8"))?;
        Ok(text.lines().map(|line| line.split('\t').map(unescape).collect()).collect())
    }

    /// The first column of every row.
    pub fn column(&mut self, cancel: &Cancel, sql: &str) -> Result<Vec<String>> {
        let rows = self.query(cancel, sql)?;
        Ok(rows.into_iter().filter_map(|row| row.into_iter().next().flatten()).collect())
    }

    /// One number, for counts and the like.
    pub fn count(&mut self, cancel: &Cancel, sql: &str) -> Result<u64> {
        let cell = self.column(cancel, sql)?.into_iter().next();
        cell.and_then(|v| v.parse().ok())
            .ok_or_else(|| Error::fatal("ClickHouse did not answer with a count"))
    }

    /// An `INSERT` whose rows are `data`. Returns how many the server says it wrote.
    pub fn insert(&mut self, cancel: &Cancel, sql: &str, data: &[u8]) -> Result<u64> {
        let (_, written) = self.request(cancel, &[("query", sql)], data)?;
        written.ok_or_else(|| Error::fatal("ClickHouse did not say how many rows it wrote"))
    }

    /// A SELECT whose answer is an Arrow IPC stream, read by `read` while it arrives. The query is
    /// not waited for, so a failure part-way cuts the stream, which is an error here.
    pub fn select_arrow<T>(
        &mut self,
        cancel: &Cancel,
        sql: &str,
        read: impl FnOnce(&mut dyn Read) -> Result<T>,
    ) -> Result<T> {
        let mut response =
            self.send(cancel, &[], format!("{sql} FORMAT ArrowStream").as_bytes())?;
        let done = read(&mut response.body);
        // Of an answer that was given up, only as much as what went wrong could take.
        let most = match &done {
            Ok(_) => u64::MAX,
            Err(e) if e.class == ErrorClass::Transient => 1 << 16,
            Err(_) => 0,
        };
        let rest = (&mut response.body).take(most).read_to_end(&mut vec![]);
        let tail = &response.body.tail;
        // The reader takes a stream that stops between two batches for a complete one.
        if !tail.ends_with(&ARROW_END) {
            cancel.check()?;
            let said = String::from_utf8_lossy(tail).into_owned();
            if let Some(at) = said.find("Code: ") {
                return Err(exception(&said[at..], 500));
            }
            done?;
            let why = rest.err().map_or("it is not complete".into(), |e| e.to_string());
            return Err(Error::new(
                ErrorClass::Transient,
                format!("the answer was cut off: {why}"),
            ));
        }
        let value = done?;
        rest.map_err(|e| lost(cancel, e))?;
        self.conn = response.reusable();
        Ok(value)
    }

    /// Whether the server answers at all, and is ClickHouse.
    pub fn check(&mut self, cancel: &Cancel) -> Result<()> {
        let rows = self.query(cancel, "SELECT version()")?;
        match rows.first().and_then(|r| r.first()).cloned().flatten() {
            Some(_) => Ok(()),
            None => Err(Error::fatal("the server did not answer like ClickHouse")),
        }
    }

    /// Sends one request and reads the whole answer, and how many rows were written. Nothing is
    /// ever sent again, because the server may have done it before the connection broke.
    fn request(
        &mut self,
        cancel: &Cancel,
        params: &[(&str, &str)],
        body: &[u8],
    ) -> Result<(Vec<u8>, Option<u64>)> {
        let params = [&[("wait_end_of_query", "1")], params].concat();
        let mut response = self.send(cancel, &params, body)?;
        let mut all = vec![];
        response.body.read_to_end(&mut all).map_err(|e| lost(cancel, e))?;
        let written = response.written;
        self.conn = response.reusable();
        Ok((all, written))
    }

    fn send(&mut self, cancel: &Cancel, params: &[(&str, &str)], body: &[u8]) -> Result<Response> {
        cancel.check()?;
        // Taken, so that it is only used again if everything went well.
        let kept = self.conn.take().filter(|c| c.used.elapsed() < IDLE);
        let mut conn = kept.map_or_else(|| self.connect(cancel), Ok)?;
        let guard = conn.stream.cut_on(cancel).ok();
        let sent = self.write_request(&mut conn, params, body);
        let answer = self.read_head(cancel, conn, guard);
        match (sent, answer) {
            // The server may refuse before it has read everything.
            (_, Err(e)) if e.class != ErrorClass::Transient => Err(e),
            (Err(_), _) if cancel.is_set() => Err(Error::cancelled()),
            (Err(e), _) => Err(e),
            (Ok(()), answer) => answer,
        }
    }

    fn connect(&self, cancel: &Cancel) -> Result<Conn> {
        let server = &self.settings.server;
        server.first(cancel, |host| {
            let plain = || server.connect(host, std::path::Path::new(""));
            let stream = match server.tls {
                Tls::Disable => plain()?,
                Tls::Prefer => match plain()?.encrypt(server, host, None) {
                    Ok(stream) => stream,
                    // The port speaks plain HTTP. Preferring TLS is not requiring it.
                    Err(_) => plain()?,
                },
                _ => plain()?.encrypt(server, host, None)?,
            };
            let seconds = Some(self.settings.timeout).filter(|s| *s > 0);
            let limit = seconds.map(|s| Duration::from_secs(s + 60));
            let limit = self.settings.patience.or(limit);
            let _ = stream.set_read_timeout(limit);
            let host = format!("{}:{}", host.0, host.1);
            Ok(Conn { stream, host, spare: vec![], used: Instant::now() })
        })
    }

    fn write_request(&self, conn: &mut Conn, params: &[(&str, &str)], body: &[u8]) -> Result<()> {
        let server = &self.settings.server;
        let mut path = String::from("/?");
        let mut all: Vec<(&str, String)> =
            SETTINGS.iter().map(|(name, value)| (*name, value.to_string())).collect();
        if let Some(tag) = &self.tag {
            all.push(("query_id", format!("{tag}{:016x}", random())));
        }
        if self.settings.timeout > 0 {
            all.push(("max_execution_time", self.settings.timeout.to_string()));
        }
        all.extend(params.iter().map(|(k, v)| (*k, (*v).to_string())));
        for (i, (name, value)) in all.iter().enumerate() {
            if i > 0 {
                path.push('&');
            }
            path.push_str(&encode(name));
            path.push('=');
            path.push_str(&encode(value));
        }
        let mut head = format!(
            "POST {path} HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\n\
             X-ClickHouse-User: {}\r\nX-ClickHouse-Database: {}\r\n",
            conn.host,
            body.len(),
            header(&server.user)?,
            header(self.settings.database())?,
        );
        if let Some(password) = &server.password {
            head.push_str(&format!("X-ClickHouse-Key: {}\r\n", header(password)?));
        }
        head.push_str("\r\n");
        conn.stream.write_all(head.as_bytes()).map_err(lost_io)?;
        conn.stream.write_all(body).map_err(lost_io)
    }

    fn read_head(
        &self,
        cancel: &Cancel,
        mut conn: Conn,
        cut: Option<HookGuard>,
    ) -> Result<Response> {
        let head = read_until(&mut conn, b"\r\n\r\n").map_err(|e| lost(cancel, e))?;
        let text = String::from_utf8_lossy(&head).into_owned();
        let mut lines = text.lines();
        let status = lines.next().unwrap_or_default();
        let code: u32 =
            status.split_whitespace().nth(1).and_then(|n| n.parse().ok()).ok_or_else(|| {
                Error::new(
                    ErrorClass::Transient,
                    "the server answered something that is not HTTP; \
                     is this the HTTP port (8123, or 8443 with TLS) and not the native one (9000)?",
                )
            })?;
        let mut length = None;
        let mut chunked = false;
        let mut close = false;
        let mut written = None;
        for line in lines {
            let Some((name, value)) = line.split_once(':') else { continue };
            let value = value.trim();
            match name.trim().to_ascii_lowercase().as_str() {
                "content-length" => length = value.parse().ok(),
                "transfer-encoding" => chunked = value.to_ascii_lowercase().contains("chunked"),
                "connection" => close = value.to_ascii_lowercase().contains("close"),
                "x-clickhouse-summary" => {
                    let summary: serde_json::Value =
                        serde_json::from_str(value).unwrap_or_default();
                    written = summary["written_rows"].as_str().and_then(|n| n.parse().ok());
                }
                _ => {}
            }
        }
        let framing = match (chunked, length) {
            (true, _) => Framing::Chunked { left: 0, done: false },
            (false, Some(n)) => Framing::Length(n),
            // Nobody could tell a complete answer from one that was cut off.
            (false, None) => {
                let why = "the server or a proxy before it does not say how long its answer is";
                return Err(Error::fatal(why));
            }
        };
        let mut response =
            Response { body: Body { conn, framing, _cut: cut, tail: vec![] }, close, written };
        if code != 200 {
            let mut all = vec![];
            let _ = response.body.read_to_end(&mut all);
            return Err(exception(&String::from_utf8_lossy(&all), code));
        }
        Ok(response)
    }
}

struct Response {
    body: Body,
    close: bool,
    written: Option<u64>,
}

impl Response {
    /// Its connection, once the whole answer was read.
    fn reusable(self) -> Option<Conn> {
        let mut conn = self.body.conn;
        conn.used = Instant::now();
        (!self.close).then_some(conn)
    }
}

#[derive(Clone, Copy)]
enum Framing {
    Length(u64),
    Chunked { left: u64, done: bool },
}

struct Body {
    conn: Conn,
    framing: Framing,
    _cut: Option<HookGuard>,
    /// The last bytes read: how the answer ended, or what went wrong.
    tail: Vec<u8>,
}

/// How much of the end of an answer is kept.
const TAIL: usize = 4096;

impl Body {
    fn fill(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if !self.conn.spare.is_empty() {
            let n = buf.len().min(self.conn.spare.len());
            buf[..n].copy_from_slice(&self.conn.spare[..n]);
            self.conn.spare.drain(..n);
            return Ok(n);
        }
        self.conn.stream.read(buf)
    }

    fn line(&mut self) -> std::io::Result<Vec<u8>> {
        let mut out = vec![];
        loop {
            let mut byte = [0u8; 1];
            if self.fill(&mut byte)? == 0 {
                return Ok(out);
            }
            if byte[0] == b'\n' {
                if out.last() == Some(&b'\r') {
                    out.pop();
                }
                return Ok(out);
            }
            out.push(byte[0]);
            if out.len() > 8192 {
                return Err(bad("a chunk size line that never ends"));
            }
        }
    }
}

impl Read for Body {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.next(buf)?;
        if n >= TAIL {
            self.tail.clear();
        }
        self.tail.extend_from_slice(&buf[n.saturating_sub(TAIL)..n]);
        let extra = self.tail.len().saturating_sub(TAIL);
        self.tail.drain(..extra);
        Ok(n)
    }
}

impl Body {
    fn next(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        match self.framing {
            Framing::Length(left) => {
                if left == 0 {
                    return Ok(0);
                }
                let want = buf.len().min(left as usize);
                let n = self.fill(&mut buf[..want])?;
                if n == 0 {
                    return Err(bad("the answer ended early"));
                }
                self.framing = Framing::Length(left - n as u64);
                Ok(n)
            }
            Framing::Chunked { mut left, done } => {
                if done {
                    return Ok(0);
                }
                if left == 0 {
                    let line = self.line()?;
                    let size = std::str::from_utf8(&line)
                        .ok()
                        .and_then(|s| u64::from_str_radix(s.split(';').next()?.trim(), 16).ok())
                        .ok_or_else(|| bad("an answer that is not chunked HTTP"))?;
                    if size == 0 {
                        // Trailers, if any, end with an empty line.
                        loop {
                            if self.line()?.is_empty() {
                                break;
                            }
                        }
                        self.framing = Framing::Chunked { left: 0, done: true };
                        return Ok(0);
                    }
                    left = size;
                }
                let want = buf.len().min(left as usize);
                let n = self.fill(&mut buf[..want])?;
                if n == 0 {
                    return Err(bad("the answer ended early"));
                }
                left -= n as u64;
                self.framing = Framing::Chunked { left, done: false };
                if left == 0 {
                    let end = self.line()?;
                    if !end.is_empty() {
                        return Err(bad("an answer that is not chunked HTTP"));
                    }
                }
                Ok(n)
            }
        }
    }
}

fn read_until(conn: &mut Conn, mark: &[u8]) -> std::io::Result<Vec<u8>> {
    let mut out = std::mem::take(&mut conn.spare);
    loop {
        if let Some(at) = out.windows(mark.len()).position(|w| w == mark) {
            conn.spare = out.split_off(at + mark.len());
            return Ok(out);
        }
        if out.len() > 65_536 {
            return Err(bad("an answer with no end to its headers"));
        }
        let mut buf = [0u8; 4096];
        let n = conn.stream.read(&mut buf)?;
        if n == 0 {
            return Err(bad("the server closed the connection"));
        }
        out.extend_from_slice(&buf[..n]);
    }
}

fn bad(why: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, why.to_string())
}

fn lost_io(e: std::io::Error) -> Error {
    Error::new(ErrorClass::Transient, format!("lost the connection to ClickHouse: {e}"))
}

fn lost(cancel: &Cancel, e: std::io::Error) -> Error {
    if cancel.is_set() {
        return Error::cancelled();
    }
    lost_io(e)
}

/// A header value, or a refusal: a newline in one would let it say anything.
fn header(value: &str) -> Result<String> {
    if value.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(Error::config(
            "the user, password and database must not hold control characters",
        ));
    }
    Ok(value.to_string())
}

fn encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// One TSV cell: `\N` is NULL, and the escapes ClickHouse writes are undone.
fn unescape(cell: &str) -> Option<String> {
    if cell == "\\N" {
        return None;
    }
    if !cell.contains('\\') {
        return Some(cell.to_string());
    }
    let mut out = String::with_capacity(cell.len());
    let mut chars = cell.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('0') => out.push('\0'),
            Some('b') => out.push('\u{8}'),
            Some('f') => out.push('\u{c}'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    Some(out)
}

/// A ClickHouse exception as an Elver error: its code decides whether retrying can help,
/// and its message is kept, without the version tail. Messages name tables and columns,
/// never row values or the password, which travels in a header.
fn exception(body: &str, status: u32) -> Error {
    let text = body.trim();
    let code = text
        .strip_prefix("Code: ")
        .and_then(|rest| rest.split('.').next())
        .and_then(|n| n.trim().parse::<u32>().ok());
    let message = match text.split_once("DB::Exception: ") {
        Some((_, rest)) => rest.split(" (version ").next().unwrap_or(rest).trim().to_string(),
        None if text.is_empty() => format!("ClickHouse answered HTTP {status} with no reason"),
        None => text.chars().take(500).collect(),
    };
    let class = match code {
        // A value that the type of its column cannot hold, also as `throwIf` says it.
        Some(6 | 27 | 38 | 41 | 69 | 70 | 72 | 321 | 349 | 376 | 395 | 407 | 675 | 676 | 691) => {
            ErrorClass::BadData
        }
        // Wrong password, no such user, not allowed, read-only user.
        Some(497 | 516 | 164 | 291) => ErrorClass::Config,
        // No such table, database or column; a type that does not fit.
        Some(60 | 81 | 47 | 43 | 53 | 117 | 122 | 124) => ErrorClass::Schema,
        // Syntax, unknown setting or function, an aggregate in WHERE: what was
        // written cannot be run.
        Some(62 | 36 | 46 | 115 | 198 | 184) => ErrorClass::Config,
        // Too slow, too much memory, too many queries, a replica that is not ready.
        Some(159 | 241 | 202 | 252 | 285 | 425) => ErrorClass::Transient,
        Some(394) => ErrorClass::Cancelled,
        // ClickHouse sends an error with a code as HTTP 500 whatever it is, so that status says
        // nothing about trying again. Without a code, it comes from a proxy.
        Some(_) => ErrorClass::Fatal,
        None if status >= 500 => ErrorClass::Transient,
        None => ErrorClass::Fatal,
    };
    let said = match code {
        // The settings above make the answers exact, so doing without them is no way out.
        Some(164) if message.contains("setting") => format!(
            "ClickHouse error 164: {message}. Elver needs to choose settings for its queries; for \
             a user that may only read, use readonly = 2 instead of readonly = 1"
        ),
        Some(code) => format!("ClickHouse error {code}: {message}"),
        None => message,
    };
    Error::new(class, said)
}

/// Whether ClickHouse itself says that a statement failed. After any other error, such as a lost
/// connection, it may still be running.
pub fn refused(e: &Error) -> bool {
    e.message.starts_with("ClickHouse error ")
}

/// A string literal that means exactly `text`. ClickHouse reads backslash escapes in literals and
/// quoted names, so backslashes are doubled too, unlike in the shared SQL code.
pub fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// A name that means exactly `name`.
pub fn quote(name: &str) -> String {
    elver_sdk::sql::quote(&name.replace('\\', "\\\\"))
}

/// Quoted names with commas between them.
pub fn list<S: AsRef<str>>(names: impl IntoIterator<Item = S>) -> String {
    names.into_iter().map(|n| quote(n.as_ref())).collect::<Vec<_>>().join(", ")
}

/// A table for use in a statement.
pub fn sql(table: &Table) -> String {
    let names = table.namespace.iter().chain([&table.name]);
    names.map(|n| quote(n)).collect::<Vec<_>>().join(".")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exceptions_keep_their_code_and_class() {
        let body = "Code: 60. DB::Exception: Table shop.orders does not exist. \
                    (UNKNOWN_TABLE) (version 24.8.1.1 (official build))\n";
        let e = exception(body, 404);
        assert_eq!(e.class, ErrorClass::Schema);
        assert_eq!(
            e.message,
            "ClickHouse error 60: Table shop.orders does not exist. (UNKNOWN_TABLE)"
        );
        let e = exception("Code: 516. DB::Exception: default: Authentication failed", 403);
        assert_eq!(e.class, ErrorClass::Config);
        assert_eq!(exception("", 503).class, ErrorClass::Transient);
        // An aggregate in a `where` setting, which trying again does not cure.
        let body = "Code: 184. DB::Exception: Aggregate function count(*) is found \
                    in WHERE in query. (ILLEGAL_AGGREGATION) (version 26.8.79.8 \
                    (official build))\n";
        assert_eq!(exception(body, 500).class, ErrorClass::Config);
        assert_eq!(exception(body, 400).class, ErrorClass::Config);
        // Any other coded exception at HTTP 500 is likewise not transient
        // merely for its status.
        let body = "Code: 558. DB::Exception: Expected ALL or DISTINCT in \
                    SelectWithUnion query. (EXPECTED_ALL_OR_DISTINCT)";
        assert_eq!(exception(body, 500).class, ErrorClass::Fatal);
    }

    #[test]
    fn tsv_cells_are_unescaped() {
        assert_eq!(unescape("\\N"), None);
        assert_eq!(unescape("a\\tb\\nc\\\\d").unwrap(), "a\tb\nc\\d");
        assert_eq!(unescape("plain").unwrap(), "plain");
        assert_eq!(literal("a'b\\c"), "'a\\'b\\\\c'");
        // Every escape ClickHouse writes in TSV, and a trailing backslash kept.
        assert_eq!(unescape("\\r\\0\\b\\f\\x\\").unwrap(), "\r\0\u{8}\u{c}x\\");
    }

    #[test]
    fn exception_classes_cover_the_codes() {
        let class = |body: &str, status| exception(body, status).class;
        // Too slow / too much memory is worth retrying; a cancelled query is not.
        assert_eq!(class("Code: 159. DB::Exception: Timeout exceeded", 500), ErrorClass::Transient);
        assert_eq!(
            class("Code: 241. DB::Exception: Memory limit exceeded", 500),
            ErrorClass::Transient
        );
        assert_eq!(
            class("Code: 394. DB::Exception: Query was cancelled", 500),
            ErrorClass::Cancelled
        );
        assert_eq!(class("Code: 47. DB::Exception: Unknown identifier", 500), ErrorClass::Schema);
        assert_eq!(class("Code: 62. DB::Exception: Syntax error", 500), ErrorClass::Config);
        // No code at all: a proxy's answer, classed by status alone, message kept short.
        assert_eq!(class("", 400), ErrorClass::Fatal);
        assert_eq!(exception("", 400).message, "ClickHouse answered HTTP 400 with no reason");
        assert_eq!(class("Bad Gateway", 502), ErrorClass::Transient);
        assert_eq!(exception("Bad Gateway", 502).message, "Bad Gateway");
        // A header value may not smuggle in another header.
        assert!(header("a\r\nX-Evil: 1").is_err());
        assert_eq!(header("plain").unwrap(), "plain");
    }

    /// A pretend server: each inner list is the answers to the requests of one
    /// connection, in order. Returns the client and a handle giving the requests.
    fn pretend(
        connections: Vec<Vec<String>>,
        config: impl Fn(u16) -> serde_json::Value,
    ) -> (Client, std::thread::JoinHandle<Vec<String>>) {
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let mut requests = vec![];
            for answers in connections {
                let (mut stream, _) = listener.accept().unwrap();
                for answer in answers {
                    if answer.is_empty() {
                        // Hang up without answering: a kept-alive connection gone
                        // dead, or a plain port refusing a TLS handshake.
                        let mut buf = [0u8; 4096];
                        let _ = stream.read(&mut buf);
                        requests.push(String::new());
                        break;
                    }
                    // Read one request: head, then Content-Length bytes of body.
                    let mut all = vec![];
                    let mut buf = [0u8; 4096];
                    let head_end = loop {
                        let n = stream.read(&mut buf).unwrap();
                        assert!(n > 0, "the client closed mid-request");
                        all.extend_from_slice(&buf[..n]);
                        if let Some(at) = all.windows(4).position(|w| w == b"\r\n\r\n") {
                            break at + 4;
                        }
                    };
                    let head = String::from_utf8_lossy(&all[..head_end]).into_owned();
                    let length: usize = head
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .map(str::to_string)
                        })
                        .and_then(|v| v.trim().parse().ok())
                        .unwrap_or(0);
                    while all.len() < head_end + length {
                        let n = stream.read(&mut buf).unwrap();
                        all.extend_from_slice(&buf[..n]);
                    }
                    requests.push(String::from_utf8_lossy(&all).into_owned());
                    stream.write_all(answer.as_bytes()).unwrap();
                    stream.flush().unwrap();
                }
            }
            requests
        });
        let settings = Settings::new(&config(port)).unwrap();
        (Client::new(settings), server)
    }

    fn http(port: u16) -> serde_json::Value {
        serde_json::json!({ "url": format!("http://127.0.0.1:{port}/shop") })
    }

    #[test]
    fn answers_in_every_framing_are_read() {
        let cancel = Cancel::default();
        // Content-Length, then a second query on the same kept-alive connection,
        // answered chunked with a trailer.
        let (mut client, server) = pretend(
            vec![vec![
                "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n42\n".into(),
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n\
                 2;ext=1\r\n7\n\r\n0\r\nX-Trailer: done\r\n\r\n"
                    .into(),
            ]],
            http,
        );
        assert_eq!(client.count(&cancel, "SELECT 42").unwrap(), 42);
        assert_eq!(client.count(&cancel, "SELECT 7").unwrap(), 7);
        let requests = server.join().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests[0].contains("X-ClickHouse-Database: shop"), "{}", requests[0]);

        // No length and no chunks: nobody could tell whether the answer is complete.
        let (mut client, server) =
            pretend(vec![vec!["HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n9\n".into()]], http);
        let error = client.count(&cancel, "SELECT 9").unwrap_err();
        assert!(error.message.contains("how long its answer is"), "{error}");
        server.join().unwrap();

        // An empty answer is not a count, and not a ClickHouse greeting either.
        let (mut client, server) = pretend(
            vec![vec![
                "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".into(),
                "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".into(),
            ]],
            http,
        );
        assert!(client.count(&cancel, "SELECT 1").is_err());
        assert!(client.check(&cancel).is_err());
        server.join().unwrap();
    }

    #[test]
    fn nothing_is_sent_twice_and_an_old_connection_is_not_used() {
        let cancel = Cancel::default();
        // The server may have done it before it hung up.
        let (mut client, server) = pretend(vec![vec![String::new()]], http);
        let error = client.execute(&cancel, "DROP TABLE t").unwrap_err();
        assert_eq!(error.class, ErrorClass::Transient);
        assert_eq!(server.join().unwrap().len(), 1);

        let answer = || vec!["HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n42\n".to_string()];
        let (mut client, server) = pretend(
            vec![answer(), answer()],
            |port| serde_json::json!({ "url": format!("http://127.0.0.1:{port}/shop"), "timeout": 30 }),
        );
        assert_eq!(client.count(&cancel, "SELECT 42").unwrap(), 42);
        client.conn.as_mut().expect("kept").used -= IDLE;
        assert_eq!(client.count(&cancel, "SELECT 42").unwrap(), 42);
        let requests = server.join().unwrap();
        assert!(requests[1].contains("max_execution_time=30"), "{}", requests[1]);
    }

    #[test]
    fn an_answer_that_was_cut_off_is_not_a_short_one() {
        let cancel = Cancel::default();
        let read = |body: &str| {
            let answer = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}", body.len());
            let (mut client, server) = pretend(vec![vec![answer]], http);
            let done = client.select_arrow(&cancel, "SELECT 1", |body| {
                Ok(body.read_to_end(&mut vec![]).map(drop)?)
            });
            server.join().unwrap();
            done.unwrap_err()
        };
        let error = read("some batches");
        assert_eq!(error.class, ErrorClass::Transient);
        assert!(error.message.contains("cut off"), "{error}");
        let error = read("batches\r\n__exception__\r\nCode: 241. DB::Exception: Too much memory");
        assert_eq!(error.message, "ClickHouse error 241: Too much memory");
    }

    #[test]
    fn broken_answers_are_refused_clearly() {
        let cancel = Cancel::default();
        // Not HTTP at all: probably the native port.
        let (mut client, server) =
            pretend(vec![vec!["hello, this is not http\r\n\r\n".into()]], http);
        let error = client.execute(&cancel, "SELECT 1").unwrap_err();
        assert!(error.message.contains("8123"), "{error}");
        server.join().unwrap();

        // A body that ends before its Content-Length.
        let (mut client, server) =
            pretend(vec![vec!["HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc".into()]], http);
        assert!(client.execute(&cancel, "SELECT 1").is_err());
        server.join().unwrap();

        // A chunk size that is not a number.
        let (mut client, server) = pretend(
            vec![vec!["HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\nabc\r\n".into()]],
            http,
        );
        assert!(client.execute(&cancel, "SELECT 1").is_err());
        server.join().unwrap();

        // An error status with a coded exception keeps its class.
        let body = "Code: 60. DB::Exception: Table shop.t does not exist. (UNKNOWN_TABLE)";
        let (mut client, server) = pretend(
            vec![vec![format!(
                "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )]],
            http,
        );
        let error = client.execute(&cancel, "SELECT * FROM t").unwrap_err();
        assert_eq!(error.class, ErrorClass::Schema);
        server.join().unwrap();
    }

    #[test]
    fn preferring_tls_falls_back_to_plain_http() {
        // clickhouse:// prefers TLS; the pretend server speaks plain HTTP, so the
        // handshake fails and the connector speaks plainly instead of refusing.
        let cancel = Cancel::default();
        let (mut client, server) = pretend(
            vec![
                vec![String::new()],
                vec!["HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n42\n".into()],
            ],
            |port| serde_json::json!({ "url": format!("clickhouse://127.0.0.1:{port}/shop") }),
        );
        assert_eq!(client.count(&cancel, "SELECT 42").unwrap(), 42);
        server.join().unwrap();
    }
}
