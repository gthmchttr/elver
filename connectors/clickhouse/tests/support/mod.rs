//! ClickHouse through a plain HTTP client of the tests' own, so that no test lets
//! the connector grade itself.
//!
//! `ELVER_TEST_CLICKHOUSE` must name a server that tests may do anything to, as its
//! administrator: `clickhouse://default:secret@127.0.0.1:8123`. See the README.
#![allow(dead_code)] // each test program uses its own part

use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};

pub const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-clickhouse");

pub fn server() -> String {
    std::env::var("ELVER_TEST_CLICKHOUSE")
        .expect("set ELVER_TEST_CLICKHOUSE to the URL of a server for tests, see README")
        .trim_end_matches('/')
        .to_string()
}

/// Host, port, user and password of the test server.
fn address() -> (String, u16, String, String) {
    let url = server();
    let rest = url.split_once("://").map(|(_, rest)| rest).unwrap_or(&url);
    let (login, host) = match rest.rsplit_once('@') {
        Some((login, host)) => (login, host),
        None => ("default", rest),
    };
    let (user, password) = login.split_once(':').unwrap_or((login, ""));
    let host = host.split('/').next().unwrap_or(host);
    let (host, port) = host.split_once(':').unwrap_or((host, "8123"));
    (host.into(), port.parse().unwrap(), user.into(), password.into())
}

/// One query, answered as TSV rows of text. Panics with the server's words on error.
pub fn query(database: &str, sql: &str) -> Vec<Vec<Option<String>>> {
    let (host, port, user, password) = address();
    let mut stream = TcpStream::connect((host.as_str(), port)).expect("the test server");
    let upper = sql.trim_start().to_ascii_uppercase();
    let body = if upper.starts_with("SELECT") || upper.starts_with("EXPLAIN") {
        format!("{sql} FORMAT TSV")
    } else {
        sql.to_string()
    };
    let request = format!(
        "POST /?wait_end_of_query=1&session_timezone=UTC&allow_experimental_lightweight_delete=1&enable_time_time64_type=1 \
         HTTP/1.1\r\nHost: {host}:{port}\r\nContent-Length: {}\r\n\
         X-ClickHouse-User: {user}\r\nX-ClickHouse-Key: {password}\r\n\
         X-ClickHouse-Database: {database}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = vec![];
    stream.read_to_end(&mut answer).unwrap();
    let split = answer.windows(4).position(|w| w == b"\r\n\r\n").expect("an HTTP answer");
    let head = String::from_utf8_lossy(&answer[..split]).into_owned();
    let body = &answer[split + 4..];
    let status: u32 = head.split_whitespace().nth(1).and_then(|n| n.parse().ok()).unwrap_or(0);
    assert_eq!(status, 200, "{sql}\n{}", String::from_utf8_lossy(body));
    // The body may be chunked; the test server answers small queries in one piece,
    // but decode chunks anyway so a big answer cannot garble a test.
    let body = if head.to_ascii_lowercase().contains("transfer-encoding: chunked") {
        unchunk(body)
    } else {
        body.to_vec()
    };
    let body = String::from_utf8(body).expect("TSV is UTF-8");
    body.lines().map(|line| line.split('\t').map(unescape).collect()).collect()
}

#[allow(clippy::while_let_loop)]
fn unchunk(body: &[u8]) -> Vec<u8> {
    let mut out = vec![];
    let mut rest = body;
    loop {
        let Some(at) = rest.windows(2).position(|w| w == b"\r\n") else { break };
        let size = std::str::from_utf8(&rest[..at])
            .ok()
            .and_then(|s| usize::from_str_radix(s.trim(), 16).ok());
        let Some(size) = size else { break };
        if size == 0 {
            break;
        }
        let after = &rest[at + 2..];
        out.extend_from_slice(&after[..size.min(after.len())]);
        rest = &after[size.min(after.len())..];
        rest = rest.strip_prefix(b"\r\n").unwrap_or(rest);
    }
    out
}

fn unescape(cell: &str) -> Option<String> {
    if cell == "\\N" {
        return None;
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
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    Some(out)
}

/// A string literal that means exactly `text`.
pub fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

pub fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('\\', "\\\\").replace('"', "\"\""))
}

/// A database that nothing else uses, and that disappears with this value.
pub struct Database {
    pub name: String,
}

impl Database {
    pub fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let name = format!("elver_test_{}_{}", std::process::id(), NEXT.fetch_add(1, Relaxed));
        query("default", &format!("CREATE DATABASE {name}"));
        Self { name }
    }
    pub fn url(&self) -> String {
        format!("{}/{}", server(), self.name)
    }
    pub fn settings(&self) -> Value {
        json!({ "url": self.url() })
    }
    pub fn run(&self, sql: &str) {
        query(&self.name, sql);
    }
    pub fn rows(&self, sql: &str) -> Vec<Vec<Option<String>>> {
        query(&self.name, sql)
    }
    pub fn value(&self, sql: &str) -> Option<String> {
        self.rows(sql).into_iter().next().and_then(|r| r.into_iter().next()).flatten()
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        let _ = std::panic::catch_unwind(|| {
            query("default", &format!("DROP DATABASE IF EXISTS {}", self.name));
        });
    }
}
