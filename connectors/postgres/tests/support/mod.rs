//! Postgres through another client, so that no test lets the connector grade itself.
//!
//! `ELVER_TEST_POSTGRES` must name a server that tests may do anything to, as a superuser:
//! `postgres://postgres:secret@127.0.0.1:5432`. See the README for what it needs.
#![allow(dead_code)] // each test program uses its own part

use elver_sdk::protocol::{client::Client, *};
use elver_testkit::driver;
#[allow(unused_imports)] // each test program uses its own part
pub use elver_testkit::driver::{finish, plan, read, spec, Lanes};
use postgres::NoTls;
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::time::Duration;

pub fn server() -> String {
    let url = std::env::var("ELVER_TEST_POSTGRES");
    let url = url.expect("set ELVER_TEST_POSTGRES to the URL of a server for tests, see README");
    url.trim_end_matches('/').to_string()
}

fn connect(url: &str) -> postgres::Client {
    let mut config: postgres::Config = url.parse().expect("a URL");
    // Some tests give their database one that is too short for anything.
    config.options("-c statement_timeout=0").connect(NoTls).expect("the test server")
}

/// A database that nothing else uses, and that disappears with this value.
pub struct Database {
    pub name: String,
}

impl Database {
    pub fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let name = format!("elver_test_{}_{}", std::process::id(), NEXT.fetch_add(1, Relaxed));
        let mut admin = connect(&format!("{}/postgres", server()));
        admin
            .batch_execute(&format!("CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8'"))
            .expect("create a database");
        Self { name }
    }
    pub fn url(&self) -> String {
        format!("{}/{}", server(), self.name)
    }
    pub fn settings(&self) -> Value {
        json!({ "url": self.url() })
    }
    pub fn client(&self) -> postgres::Client {
        let mut client = connect(&self.url());
        client.batch_execute("SET timezone = 'UTC'; SET lock_timeout = '30s'").unwrap();
        client
    }
    pub fn run(&self, sql: &str) {
        self.client().batch_execute(sql).unwrap_or_else(|e| panic!("{sql}: {}", explain(&e)));
    }
    /// The first column of every row, as text.
    pub fn column(&self, sql: &str) -> Vec<Option<String>> {
        let rows =
            self.client().query(sql, &[]).unwrap_or_else(|e| panic!("{sql}: {}", explain(&e)));
        rows.iter().map(|r| r.get(0)).collect()
    }
    /// The first value, as text.
    pub fn value(&self, sql: &str) -> Option<String> {
        self.column(sql).into_iter().next().flatten()
    }
}

pub fn explain(e: &postgres::Error) -> String {
    e.as_db_error()
        .map_or_else(|| e.to_string(), |d| format!("{} [{}]", d.message(), d.code().code()))
}

impl Drop for Database {
    fn drop(&mut self) {
        let mut admin = connect(&format!("{}/postgres", server()));
        let name = &self.name;
        // A slot keeps its database, and a connection its slot.
        for _ in 0..100 {
            let _ = admin.batch_execute(&format!(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{name}'; \
                 SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots \
                 WHERE database = '{name}' AND NOT active"
            ));
            if admin.batch_execute(&format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)")).is_ok()
            {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

// Driving the connector.

pub const LIMIT: Duration = Duration::from_secs(60);

pub fn connector(role: Role, config: &Value) -> Client {
    try_connector(role, config).unwrap()
}

pub fn try_connector(role: Role, config: &Value) -> Result<Client> {
    connector_for(role, config, &[])
}

/// With settings of single streams.
pub fn connector_for(role: Role, config: &Value, own: &[(&str, Value)]) -> Result<Client> {
    let command = Command::new(env!("CARGO_BIN_EXE_elver-connector-postgres"));
    let client = Client::spawn(command, LIMIT)?;
    let own = own.iter().map(|(s, v)| StreamSettings { stream: stream(s), settings: v.clone() });
    client.call(Request::Configure { role, config: config.clone(), streams: own.collect() })?;
    Ok(client)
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

/// Host and port of the test server.
pub fn address() -> String {
    let url = server();
    let rest = url.rsplit('@').next().unwrap();
    rest.split("//").last().unwrap().split(['/', '?']).next().unwrap().to_string()
}

// Playing the server, for what the test server never says.

/// One message, as either side sends it.
pub fn message(tag: u8, body: &[u8]) -> Vec<u8> {
    [&[tag][..], &(body.len() as u32 + 4).to_be_bytes(), body].concat()
}

/// Asks for a proof of some kind, or accepts what was sent.
pub fn authentication(kind: u32, more: &[u8]) -> Vec<u8> {
    message(b'R', &[&kind.to_be_bytes()[..], more].concat())
}

pub fn read_message(from: &mut impl Read) -> (u8, Vec<u8>) {
    let mut tag = [0];
    from.read_exact(&mut tag).unwrap();
    (tag[0], read_untagged(from))
}

/// The first message of a connection has no tag.
pub fn read_untagged(from: &mut impl Read) -> Vec<u8> {
    let mut length = [0; 4];
    from.read_exact(&mut length).unwrap();
    let mut body = vec![0; u32::from_be_bytes(length) as usize - 4];
    from.read_exact(&mut body).unwrap();
    body
}

/// Passes on everything between two connections, both ways.
pub fn connect_both(
    (client, answers): (impl Read + Send + 'static, impl Write + Send + 'static),
    server: TcpStream,
) {
    let pass = |mut from: Box<dyn Read + Send>, mut to: Box<dyn Write + Send>, end: TcpStream| {
        std::thread::spawn(move || {
            let _ = std::io::copy(&mut from, &mut to);
            let _ = end.shutdown(Shutdown::Both);
        })
    };
    let (from, to, end) =
        (server.try_clone().unwrap(), server.try_clone().unwrap(), server.try_clone().unwrap());
    pass(Box::new(client), Box::new(to), end);
    pass(Box::new(from), Box::new(answers), server);
}
