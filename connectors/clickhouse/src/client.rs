//! The ClickHouse HTTP interface, spoken directly: one POST per query, rows as Arrow IPC
//! for data and TSV for the small answers. The password goes in a header, never in a URL
//! or a message.

use crate::settings::Settings;
use elver_sdk::protocol::{Error, ErrorClass, Result};
use elver_sdk::server::{Stream, Tls};
use elver_sdk::Cancel;
use std::io::Read;
use std::time::Duration;

pub struct Client {
    settings: Settings,
    conn: Option<Conn>,
}

struct Conn {
    stream: Stream,
    /// Bytes read past the end of the last response, kept for the next one.
    spare: Vec<u8>,
}

impl Client {
    pub fn new(settings: Settings) -> Self {
        Self { settings, conn: None }
    }

    /// A statement that answers nothing: DDL, a delete, an insert-select. The server is
    /// told to finish the query before answering, so an error is an error status and
    /// never text trailing a success.
    pub fn execute(&mut self, cancel: &Cancel, sql: &str) -> Result<()> {
        self.execute_params(cancel, sql, &[])
    }

    pub fn execute_params(
        &mut self,
        cancel: &Cancel,
        sql: &str,
        params: &[(&str, &str)],
    ) -> Result<()> {
        let mut all = vec![("wait_end_of_query", "1")];
        all.extend_from_slice(params);
        let body = self.request(cancel, &all, sql.as_bytes(), false)?;
        drop(body);
        Ok(())
    }

    /// A small answer as rows of text, `None` for NULL. `sql` is a SELECT with no FORMAT.
    pub fn query(&mut self, cancel: &Cancel, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        let sql = format!("{sql} FORMAT TSV");
        let body = self.request(cancel, &[("wait_end_of_query", "1")], sql.as_bytes(), true)?;
        let text = String::from_utf8(body)
            .map_err(|_| Error::fatal("ClickHouse answered with text that is not UTF-8"))?;
        Ok(text
            .lines()
            .filter(|line| !line.is_empty())
            .map(|line| line.split('\t').map(unescape).collect())
            .collect())
    }

    /// One number, for counts and the like.
    pub fn count(&mut self, cancel: &Cancel, sql: &str) -> Result<u64> {
        let rows = self.query(cancel, sql)?;
        let cell = rows.first().and_then(|r| r.first()).cloned().flatten();
        cell.and_then(|v| v.parse().ok())
            .ok_or_else(|| Error::fatal("ClickHouse did not answer with a count"))
    }

    /// `INSERT INTO ... FORMAT ArrowStream` with the IPC stream as the body.
    pub fn insert_arrow(&mut self, cancel: &Cancel, insert: &str, bytes: &[u8]) -> Result<()> {
        let params = [("wait_end_of_query", "1"), ("query", insert)];
        let body = self.request(cancel, &params, bytes, false)?;
        drop(body);
        Ok(())
    }

    /// A SELECT whose answer is an Arrow IPC stream, read by `read` while it arrives.
    /// The query is not waited for, so a failure part-way corrupts the stream instead of
    /// answering with an error status; the caller maps that to a retry.
    pub fn select_arrow<T>(
        &mut self,
        cancel: &Cancel,
        sql: &str,
        read: impl FnOnce(&mut dyn Read) -> Result<T>,
    ) -> Result<T> {
        let sql = format!("{sql} FORMAT ArrowStream");
        let mut response = self.send(cancel, &[], sql.as_bytes())?;
        let done = read(&mut response.body);
        let drained = response.finish();
        match (done, drained) {
            (Ok(value), Ok(())) => {
                self.conn = response.reusable();
                Ok(value)
            }
            (Err(e), _) => {
                self.conn = None;
                Err(e)
            }
            (Ok(_), Err(e)) => {
                self.conn = None;
                Err(lost(cancel, e))
            }
        }
    }

    /// Whether the server answers at all, and is ClickHouse.
    pub fn check(&mut self, cancel: &Cancel) -> Result<()> {
        let rows = self.query(cancel, "SELECT version()")?;
        match rows.first().and_then(|r| r.first()).cloned().flatten() {
            Some(_) => Ok(()),
            None => Err(Error::fatal("the server did not answer like ClickHouse")),
        }
    }

    /// Sends one request and reads the whole answer. A SELECT may be sent again on a
    /// fresh connection if a kept-alive one turned out to be dead; nothing else is,
    /// because the server may have done it before the connection broke.
    fn request(
        &mut self,
        cancel: &Cancel,
        params: &[(&str, &str)],
        body: &[u8],
        again: bool,
    ) -> Result<Vec<u8>> {
        match self.send(cancel, params, body) {
            Ok(mut response) => {
                let mut all = vec![];
                let read = response.body.read_to_end(&mut all);
                let drained = response.finish();
                match (read, drained) {
                    (Ok(_), Ok(())) => {
                        self.conn = response.reusable();
                        Ok(all)
                    }
                    (Err(e), _) | (Ok(_), Err(e)) => {
                        self.conn = None;
                        Err(lost(cancel, e))
                    }
                }
            }
            Err(e) if again && e.class == ErrorClass::Transient && !cancel.is_set() => {
                self.conn = None;
                let mut response = self.send(cancel, params, body)?;
                let mut all = vec![];
                response.body.read_to_end(&mut all).map_err(|e| lost(cancel, e))?;
                response.finish().map_err(|e| lost(cancel, e))?;
                self.conn = response.reusable();
                Ok(all)
            }
            Err(e) => Err(e),
        }
    }

    fn send(&mut self, cancel: &Cancel, params: &[(&str, &str)], body: &[u8]) -> Result<Response> {
        cancel.check()?;
        if self.conn.is_none() {
            self.conn = Some(self.connect(cancel)?);
        }
        let mut conn = self.conn.take().expect("connected above");
        let guard = conn.stream.cut_on(cancel).ok();
        let sent = self.write_request(&mut conn, params, body);
        let response = sent.and_then(|()| self.read_head(cancel, conn));
        drop(guard);
        match response {
            Ok(response) => Ok(response),
            Err(e) => {
                self.conn = None;
                Err(e)
            }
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
            let limit = match self.settings.timeout {
                0 => None,
                seconds => Some(Duration::from_secs(seconds + 60)),
            };
            let _ = stream.set_read_timeout(limit);
            Ok(Conn { stream, spare: vec![] })
        })
    }

    fn write_request(&self, conn: &mut Conn, params: &[(&str, &str)], body: &[u8]) -> Result<()> {
        let server = &self.settings.server;
        let mut path = String::from("/?");
        let mut all: Vec<(&str, String)> = vec![
            ("session_timezone", "UTC".into()),
            ("output_format_arrow_string_as_string", "0".into()),
            ("output_format_arrow_fixed_string_as_fixed_byte_array", "0".into()),
            ("output_format_arrow_compression_method", "none".into()),
            ("allow_experimental_lightweight_delete", "1".into()),
            // A bare UNION in a user's `where` means what it means in standard SQL.
            ("union_default_mode", "DISTINCT".into()),
            // Time and Time64 are experimental before 25.12.
            ("enable_time_time64_type", "1".into()),
        ];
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
        let host =
            server.hosts.first().map(|(host, port)| format!("{host}:{port}")).unwrap_or_default();
        let mut head = format!(
            "POST {path} HTTP/1.1\r\nHost: {host}\r\nContent-Length: {}\r\n\
             X-ClickHouse-User: {}\r\nX-ClickHouse-Database: {}\r\n",
            body.len(),
            header(&server.user)?,
            header(self.settings.database())?,
        );
        if let Some(password) = &server.password {
            head.push_str(&format!("X-ClickHouse-Key: {}\r\n", header(password)?));
        }
        head.push_str("\r\n");
        let failed = |e| lost_io(e);
        conn.stream.write_all(head.as_bytes()).map_err(failed)?;
        conn.stream.write_all(body).map_err(failed)
    }

    fn read_head(&self, cancel: &Cancel, mut conn: Conn) -> Result<Response> {
        let guard = conn.stream.cut_on(cancel).ok();
        let head = read_until(&mut conn, b"\r\n\r\n");
        drop(guard);
        let head = head.map_err(|e| lost(cancel, e))?;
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
        for line in lines {
            let Some((name, value)) = line.split_once(':') else { continue };
            let value = value.trim();
            match name.trim().to_ascii_lowercase().as_str() {
                "content-length" => length = value.parse().ok(),
                "transfer-encoding" => chunked = value.to_ascii_lowercase().contains("chunked"),
                "connection" => close = value.to_ascii_lowercase().contains("close"),
                _ => {}
            }
        }
        let framing = match (chunked, length) {
            (true, _) => Framing::Chunked { left: 0, done: false },
            (false, Some(n)) => Framing::Length(n),
            (false, None) => Framing::Close,
        };
        let mut response = Response { body: Body { conn, framing }, close };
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
}

impl Response {
    /// Reads whatever the reader left, so the connection can be used again.
    fn finish(&mut self) -> std::io::Result<()> {
        let mut sink = vec![];
        self.body.read_to_end(&mut sink).map(|_| ())
    }

    fn reusable(self) -> Option<Conn> {
        (!self.close && !matches!(self.body.framing, Framing::Close)).then_some(self.body.conn)
    }
}

#[derive(Clone, Copy)]
enum Framing {
    Length(u64),
    Chunked { left: u64, done: bool },
    Close,
}

struct Body {
    conn: Conn,
    framing: Framing,
}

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
            Framing::Close => self.fill(buf),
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
        // Wrong password, no such user, not allowed, read-only user.
        Some(497 | 516 | 164 | 291) => ErrorClass::Config,
        // No such table, database or column; a type that does not fit.
        Some(60 | 81 | 47 | 43 | 53 | 70 | 117 | 124) => ErrorClass::Schema,
        // Syntax, unknown setting or function, an aggregate in WHERE: what was
        // written cannot be run.
        Some(62 | 36 | 46 | 115 | 198 | 184) => ErrorClass::Config,
        // Too slow, too much memory, too many queries, a replica that is not ready.
        Some(159 | 241 | 202 | 252 | 285 | 425) => ErrorClass::Transient,
        Some(394) => ErrorClass::Cancelled,
        // A coded exception is the server's considered answer, and ClickHouse
        // before 27.1 sends it as HTTP 500 whatever it is, so the status says
        // nothing about retrying. Only an answer with no code at all — a proxy
        // or gateway failing, say — is transient on status alone.
        Some(_) => ErrorClass::Fatal,
        None if status >= 500 => ErrorClass::Transient,
        None => ErrorClass::Fatal,
    };
    let said = match code {
        Some(code) => format!("ClickHouse error {code}: {message}"),
        None => message,
    };
    Error::new(class, said)
}

/// A string literal that means exactly `text`. ClickHouse reads backslash escapes in
/// literals, so both characters are escaped; the shared SQL literal only doubles quotes.
pub fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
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
        // An aggregate in a `where` filter: 26.8 sends this as HTTP 500 and
        // 27.1 as 400, and it is a config error either way, never transient —
        // a transient class would escape the filter check as a raw failure
        // instead of the filter being refused.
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

        // No length and no chunks: the body is whatever arrives before the close.
        let (mut client, server) =
            pretend(vec![vec!["HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n9\n".into()]], http);
        assert_eq!(client.count(&cancel, "SELECT 9").unwrap(), 9);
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
    fn a_dead_connection_is_retried_for_a_query_but_not_a_statement() {
        let cancel = Cancel::default();
        // First connection hangs up; the query is sent again on a fresh one, with
        // the timeout setting told to the server.
        let (mut client, server) = pretend(
            vec![
                vec![String::new()],
                vec!["HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n42\n".into()],
            ],
            |port| serde_json::json!({ "url": format!("http://127.0.0.1:{port}/shop"), "timeout": 30 }),
        );
        assert_eq!(client.count(&cancel, "SELECT 42").unwrap(), 42);
        let requests = server.join().unwrap();
        assert!(requests[1].contains("max_execution_time=30"), "{}", requests[1]);

        // A statement is never sent again: the server may have done it.
        let (mut client, server) = pretend(vec![vec![String::new()]], http);
        let error = client.execute(&cancel, "DROP TABLE t").unwrap_err();
        assert_eq!(error.class, ErrorClass::Transient);
        assert_eq!(server.join().unwrap().len(), 1);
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
