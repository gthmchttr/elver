//! MySQL or MariaDB through another client, so that no test lets the connector grade itself.
//!
//! `ELVER_TEST_MYSQL` or `ELVER_TEST_MARIADB` must name a server that tests may do anything to, as
//! its administrator: `mysql://root:secret@127.0.0.1:3306`. See the README for what it needs.
#![allow(dead_code)] // each test program uses its own part

use elver_sdk::protocol::{client::Client, *};
use elver_testkit::driver;
#[allow(unused_imports)] // each test program uses its own part
pub use elver_testkit::driver::{finish, plan, read, spec, Lanes};
use mysql::prelude::Queryable;
use mysql::{Conn, OptsBuilder};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::sync::OnceLock;

pub const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-mysql");

pub fn server() -> String {
    let url = std::env::var("ELVER_TEST_MYSQL").or(std::env::var("ELVER_TEST_MARIADB"));
    let url = url.expect("set ELVER_TEST_MYSQL to the URL of a server for tests, see README");
    url.trim_end_matches('/').to_string()
}

/// Host, port, user and password of the test server.
pub fn address() -> (String, u16, String, String) {
    let url = server();
    let (login, host) = url.split_once("://").unwrap().1.rsplit_once('@').expect("a user");
    let (user, password) = login.split_once(':').unwrap_or((login, ""));
    let (host, port) = host.split_once(':').unwrap_or((host, "3306"));
    (host.into(), port.parse().unwrap(), user.into(), password.into())
}

pub fn connect(database: Option<&str>) -> Conn {
    let (host, port, user, password) = address();
    let set = "SET SESSION sql_mode = 'ANSI_QUOTES,STRICT_ALL_TABLES,NO_BACKSLASH_ESCAPES', \
               time_zone = '+00:00', lock_wait_timeout = 30, wait_timeout = 3600";
    let options = OptsBuilder::new()
        .ip_or_hostname(Some(host))
        .tcp_port(port)
        .user(Some(user))
        .pass(Some(password))
        .db_name(database)
        .prefer_socket(false)
        .init(vec!["SET NAMES utf8mb4", set]);
    Conn::new(options).expect("the test server")
}

/// What the server is, and since which version it does something.
pub fn version() -> &'static (bool, (u32, u32)) {
    static VERSION: OnceLock<(bool, (u32, u32))> = OnceLock::new();
    VERSION.get_or_init(|| {
        let text: String = connect(None).query_first("SELECT @@version").unwrap().unwrap();
        let mut parts = text.split('.').map(|p| p.parse().unwrap_or(0));
        let number = (parts.next().unwrap(), parts.next().unwrap());
        (text.contains("MariaDB"), number)
    })
}

pub fn is_maria() -> bool {
    version().0
}

/// The collation that tells all texts apart.
pub fn exact() -> &'static str {
    if is_maria() {
        "utf8mb4_nopad_bin"
    } else {
        "utf8mb4_0900_bin"
    }
}

/// A database that nothing else uses, and that disappears with this value.
pub struct Database {
    pub name: String,
}

impl Database {
    pub fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let name = format!("elver_test_{}_{}", std::process::id(), NEXT.fetch_add(1, Relaxed));
        connect(None).query_drop(format!("CREATE DATABASE {name}")).expect("create a database");
        Self { name }
    }
    pub fn url(&self) -> String {
        format!("{}/{}", server(), self.name)
    }
    pub fn settings(&self) -> Value {
        json!({ "url": self.url() })
    }
    pub fn client(&self) -> Conn {
        connect(Some(&self.name))
    }
    /// Statements with `;` and a new line between them.
    pub fn run(&self, sql: &str) {
        let mut client = self.client();
        for sql in sql.split(";\n").filter(|s| !s.trim().is_empty()) {
            client.query_drop(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    }
    /// All rows as text.
    pub fn rows(&self, sql: &str) -> Vec<Vec<Option<String>>> {
        rows(&mut self.client(), sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
    }
    /// The first column of every row, as text.
    pub fn column(&self, sql: &str) -> Vec<Option<String>> {
        self.rows(sql).into_iter().map(|r| r.into_iter().next().unwrap()).collect()
    }
    /// The first value, as text.
    pub fn value(&self, sql: &str) -> Option<String> {
        self.column(sql).into_iter().next().flatten()
    }
}

/// All rows as text, whatever their types are.
pub fn rows(client: &mut Conn, sql: &str) -> mysql::Result<Vec<Vec<Option<String>>>> {
    let text = |value: mysql::Value| match value {
        mysql::Value::NULL => None,
        mysql::Value::Bytes(b) => Some(match String::from_utf8(b) {
            Ok(text) => text,
            Err(e) => elver_testkit::text::hex(e.as_bytes()),
        }),
        other => Some(other.as_sql(true)),
    };
    let rows: Vec<mysql::Row> = client.query(sql)?;
    Ok(rows.into_iter().map(|r| r.unwrap().into_iter().map(text).collect()).collect())
}

impl Drop for Database {
    fn drop(&mut self) {
        let name = &self.name;
        let mut admin = connect(None);
        let using = format!("SELECT id FROM information_schema.processlist WHERE db = '{name}'");
        let _ = admin.query_drop("SET lock_wait_timeout = 2");
        for _ in 0..20 {
            for id in admin.query::<u64, _>(&using).unwrap_or_default() {
                let _ = admin.query_drop(format!("KILL {id}"));
            }
            if admin.query_drop(format!("DROP DATABASE IF EXISTS {name}")).is_ok() {
                return;
            }
        }
    }
}

pub fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

// Driving the connector.

pub fn connector(role: Role, config: &Value) -> Client {
    try_connector(role, config).unwrap()
}

pub fn try_connector(role: Role, config: &Value) -> Result<Client> {
    connector_for(role, config, &[])
}

/// With settings of single streams.
pub fn connector_for(role: Role, config: &Value, own: &[(&str, Value)]) -> Result<Client> {
    driver::start(PROGRAM, role, config, own)
}

/// `name` or `database.name`.
pub fn stream(name: &str) -> StreamId {
    match name.split_once('.') {
        Some((database, name)) => StreamId { namespace: Some(database.into()), name: name.into() },
        None => StreamId { namespace: None, name: name.into() },
    }
}

pub fn open(
    source: &Client,
    names: &[&str],
    cursor: Option<&str>,
    mode: ReadMode,
) -> Result<Vec<Option<CursorBounds>>> {
    let streams: Vec<_> = names.iter().map(|n| stream(n)).collect();
    driver::open(source, &streams, cursor, mode)
}
