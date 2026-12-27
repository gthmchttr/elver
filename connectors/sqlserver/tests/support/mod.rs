//! SQL Server through a plain client, so that no test lets the connector grade itself: values go in
//! as literals and come out as texts that the server made.
//!
//! `ELVER_TEST_SQLSERVER` must name a server that tests may do anything to, as its administrator:
//! `sqlserver://sa:Secret!123@127.0.0.1:1433`. See the README for what it needs.
#![allow(dead_code)] // each test program uses its own part

use elver_sdk::protocol::{client::Client, *};
use elver_testkit::driver;
#[allow(unused_imports)] // each test program uses its own part
pub use elver_testkit::driver::{finish, plan, read, spec, Lanes};
use futures_util::io::AllowStdIo;
use serde_json::{json, Value};
use std::future::Future;
use std::net::TcpStream;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::Relaxed};
use std::sync::OnceLock;
use std::task::{Context, Poll, Waker};
use tiberius::{AuthMethod, ColumnData, Config, EncryptionLevel};

pub const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-sqlserver");

/// Tells all texts apart, except by spaces at the end.
pub const EXACT: &str = "Latin1_General_100_BIN2";

pub type Rows = Vec<Vec<Option<String>>>;

pub fn server() -> String {
    let url = std::env::var("ELVER_TEST_SQLSERVER");
    let url = url.expect("set ELVER_TEST_SQLSERVER to the URL of a server for tests, see README");
    url.trim_end_matches('/').to_string()
}

/// Host, port, user and password of the test server.
pub fn address() -> (String, u16, String, String) {
    let url = server();
    let (login, host) = url.split_once("://").unwrap().1.rsplit_once('@').expect("a user");
    let (user, password) = login.split_once(':').unwrap_or((login, ""));
    let (host, port) = host.split_once(':').unwrap_or((host, "1433"));
    (host.into(), port.parse().unwrap(), user.into(), password.into())
}

/// The sockets of the tests wait by themselves, so nothing is ever pending.
fn wait<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("a socket that waits said that it does not"),
    }
}

/// A connection that runs one statement after the other.
pub struct Db(tiberius::Client<AllowStdIo<TcpStream>>);

pub fn connect(database: &str) -> Db {
    try_connect(database).expect("the test server")
}

pub fn try_connect(database: &str) -> std::result::Result<Db, String> {
    let (host, port, user, password) = address();
    let mut config = Config::new();
    config.host(&host);
    config.database(database);
    config.authentication(AuthMethod::sql_server(user, password));
    config.encryption(EncryptionLevel::NotSupported);
    let socket = TcpStream::connect((host, port)).map_err(|e| e.to_string())?;
    socket.set_nodelay(true).map_err(|e| e.to_string())?;
    let client = tiberius::Client::connect(config, AllowStdIo::new(socket));
    let mut db = Db(wait(client).map_err(|e| e.to_string())?);
    db.try_run("SET LOCK_TIMEOUT 30000; SET QUOTED_IDENTIFIER, ANSI_NULLS, ANSI_WARNINGS ON")?;
    Ok(db)
}

impl Db {
    /// All rows as text, whatever their types are.
    pub fn try_rows(&mut self, sql: &str) -> std::result::Result<Rows, String> {
        let sets = wait(async { self.0.simple_query(sql).await?.into_results().await });
        let sets = sets.map_err(|e| e.to_string())?;
        let row = |row: tiberius::Row| row.into_iter().map(text).collect();
        Ok(sets.into_iter().flatten().map(row).collect())
    }
    pub fn try_run(&mut self, sql: &str) -> std::result::Result<(), String> {
        self.try_rows(sql).map(drop)
    }
    pub fn run(&mut self, sql: &str) {
        self.try_run(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    pub fn rows(&mut self, sql: &str) -> Rows {
        self.try_rows(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
    }
    pub fn value(&mut self, sql: &str) -> Option<String> {
        self.rows(sql).into_iter().flatten().next().flatten()
    }
}

fn text(value: ColumnData) -> Option<String> {
    match value {
        ColumnData::U8(v) => v.map(|v| v.to_string()),
        ColumnData::I16(v) => v.map(|v| v.to_string()),
        ColumnData::I32(v) => v.map(|v| v.to_string()),
        ColumnData::I64(v) => v.map(|v| v.to_string()),
        ColumnData::F32(v) => v.map(|v| v.to_string()),
        ColumnData::F64(v) => v.map(|v| v.to_string()),
        ColumnData::Bit(v) => v.map(|v| u8::from(v).to_string()),
        ColumnData::String(v) => v.map(|v| v.into_owned()),
        ColumnData::Guid(v) => v.map(|v| v.to_string()),
        ColumnData::Binary(v) => v.map(|v| elver_testkit::text::hex(&v)),
        ColumnData::Numeric(v) => v.map(|v| v.to_string()),
        other => panic!("have the server print {other:?}"),
    }
}

/// The version of the server, such as 16.
pub fn version() -> u32 {
    static VERSION: OnceLock<u32> = OnceLock::new();
    *VERSION.get_or_init(|| {
        let sql = "SELECT CAST(SERVERPROPERTY('ProductMajorVersion') AS nvarchar(9))";
        connect("master").value(sql).unwrap().parse().unwrap()
    })
}

/// Tells the threads of a test to end, also if it fails.
pub struct Stop<'a>(pub &'a AtomicBool);

impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Relaxed);
    }
}

/// A database that nothing else uses, and that disappears with this value.
pub struct Database {
    pub name: String,
}

impl Database {
    /// One that can do what the connector needs for everything.
    pub fn new() -> Self {
        let db = Self::plain();
        connect("master").run(&format!(
            "ALTER DATABASE {0} SET ALLOW_SNAPSHOT_ISOLATION ON; \
             ALTER DATABASE {0} SET READ_COMMITTED_SNAPSHOT ON; \
             ALTER DATABASE {0} SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 2 DAYS)",
            db.name
        ));
        db
    }
    /// As the server makes them.
    pub fn plain() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let name = format!("elver_test_{}_{}", std::process::id(), NEXT.fetch_add(1, Relaxed));
        connect("master")
            .run(&format!("CREATE DATABASE {name}; ALTER DATABASE {name} SET RECOVERY SIMPLE"));
        Self { name }
    }
    pub fn url(&self) -> String {
        format!("{}/{}", server(), self.name)
    }
    pub fn settings(&self) -> Value {
        json!({ "url": self.url() })
    }
    pub fn client(&self) -> Db {
        connect(&self.name)
    }
    /// Batches with `;` and a new line between them.
    pub fn run(&self, sql: &str) {
        let mut client = self.client();
        for sql in sql.split(";\n").filter(|s| !s.trim().is_empty()) {
            client.run(sql);
        }
    }
    pub fn rows(&self, sql: &str) -> Rows {
        self.client().rows(sql)
    }
    /// The first column of every row.
    pub fn column(&self, sql: &str) -> Vec<Option<String>> {
        self.rows(sql).into_iter().map(|r| r.into_iter().next().unwrap()).collect()
    }
    pub fn value(&self, sql: &str) -> Option<String> {
        self.client().value(sql)
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        let Ok(mut admin) = try_connect("master") else { return };
        let name = &self.name;
        for _ in 0..5 {
            let alone = format!("ALTER DATABASE {name} SET SINGLE_USER WITH ROLLBACK IMMEDIATE");
            let _ = admin.try_run(&alone);
            if admin.try_run(&format!("DROP DATABASE IF EXISTS {name}")).is_ok() {
                return;
            }
        }
    }
}

pub fn quote(name: &str) -> String {
    format!("[{}]", name.replace(']', "]]"))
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

/// `name` or `schema.name`.
pub fn stream(name: &str) -> StreamId {
    match name.split_once('.') {
        Some((schema, name)) => StreamId { namespace: Some(schema.into()), name: name.into() },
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
