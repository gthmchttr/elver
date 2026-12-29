//! Finding a server and logging in, and servers that answer with nonsense.

mod support;

use elver_sdk::protocol::*;
use elver_testkit::driver;
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, Instant};
use support::*;

fn check(config: &Value) -> Result<()> {
    try_connector(Role::Source, config)?.call(Request::Check).map(drop)
}

fn refused(config: Value) -> Error {
    check(&config).expect_err(&config.to_string())
}

#[test]
fn settings_that_mean_nothing_are_named() {
    let url = |parameters: &str| json!({"url": format!("sqlserver://u:hunter2@h/d?{parameters}")});
    for (config, words) in [
        (json!({"url": "sqlserver://h/%4"}), "url"),
        (json!({"url": "postgres://u:hunter2@h"}), "sqlserver:// or mssql://"),
        (url("sslmode=maybe"), "sslmode must be one of disable"),
        (url("sslmod=require"), "\"sslmod\", which is not known"),
        (json!({"host": "h", "port": 70000}), "from 1 to 65535"),
        (json!({"host": "h", "consistency": "maybe"}), "consistency"),
        (json!({"host": "h", "access_token": "hunter2", "sslmode": "disable"}), "encrypted"),
    ] {
        let e = refused(config);
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(e.message.contains(words) && !e.message.contains("hunter2"), "{e}");
    }
}

#[test]
fn the_first_host_that_answers_is_used() {
    let db = Database::new();
    let (host, port, user, password) = address();
    let url = |hosts: &str| format!("sqlserver://{user}:{password}@{hosts}/{}", db.name);
    // Nothing listens on the first one.
    check(&json!({"url": url(&format!("127.0.0.1:1,{host}:{port}"))})).unwrap();
    let e = refused(json!({"url": url("127.0.0.1:1")}));
    assert_eq!(e.class, ErrorClass::Transient, "{e}");
    assert!(e.message.contains("127.0.0.1 port 1"), "{e}");
    // Nobody there knows the ports of instances.
    let e = refused(json!({"url": url(&host), "instance": "SALES", "connect_timeout": 1}));
    assert_eq!(e.class, ErrorClass::Transient, "{e}");
    assert!(e.message.contains("SALES"), "{e}");
}

/// With right and wrong passwords, and with rights that are missing.
#[test]
fn what_the_server_does_not_allow_is_said() {
    let db = Database::new();
    let e = refused(json!({"url": format!("{}/nothing_here", server())}));
    assert_eq!(e.class, ErrorClass::Config, "{e}");
    assert!(e.message.contains("\"nothing_here\""), "{e}");

    let login = format!("{}_u", db.name);
    let mut admin = connect("master");
    for password in ["Corréct:h%orse 'p]w' 日本", &"Long1!".repeat(21)] {
        let quoted = password.replace('\'', "''");
        admin.run(&format!("CREATE LOGIN {login} WITH PASSWORD = N'{quoted}'"));
        let with = |password: &str| json!({"url": db.url(), "user": login, "password": password, "sslmode": "disable"});
        // It has no user in this database.
        let e = refused(with(password));
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        db.run(&format!("CREATE USER {login} FOR LOGIN {login}"));
        check(&with(password)).unwrap();
        for wrong in ["hunter2", ""] {
            let e = refused(with(wrong));
            assert_eq!(e.class, ErrorClass::Config, "{e}");
            assert!(e.message.contains("Login failed for user"), "{e}");
            assert!(!e.message.contains("hunter2"), "{e}");
        }
        db.run(&format!("DROP USER {login}"));
        admin.run(&format!("DROP LOGIN {login}"));
    }
}

/// Whoever listens may be anything.
#[test]
fn other_servers_are_told_apart() {
    let answers: [&[u8]; 6] = [
        b"",
        b"HTTP/1.1 400 Bad Request\r\n\r\n",
        b"\x04\x01\x00\x08\0\0\0\0",
        b"\x04\x01\x00\x03\0\0\0\0",
        // Its list points behind the end, or has no end.
        b"\x04\x01\x00\x0e\0\0\0\0\x01\xff\xff\0\x01\xff",
        b"\x04\x01\x00\x0d\0\0\0\0\x00\0\x06\0\x01",
    ];
    for answer in answers {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let mut client = listener.accept().unwrap().0;
            let _ = client.read(&mut [0; 4096]);
            let _ = client.write_all(answer);
            let _ = client.shutdown(Shutdown::Write);
            let _ = client.read(&mut [0; 4096]);
        });
        let e = refused(json!({"host": "127.0.0.1", "port": port, "connect_timeout": 3}));
        let expected = if answer.is_empty() { ErrorClass::Transient } else { ErrorClass::Config };
        assert_eq!(e.class, expected, "{answer:?}: {e}");
    }
}

/// Passes everything on, but one byte of what the server says after the login is another.
struct Liar {
    port: u16,
    /// Bytes until then, over all connections.
    left: Arc<AtomicU64>,
}

impl Liar {
    fn start() -> Self {
        let left = Arc::new(AtomicU64::new(u64::MAX));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let counted = left.clone();
        std::thread::spawn(move || {
            for client in listener.incoming() {
                let client = client.unwrap();
                let (host, port, ..) = address();
                let server = TcpStream::connect((host, port)).unwrap();
                let (mut from, mut to) = (client.try_clone().unwrap(), server.try_clone().unwrap());
                std::thread::spawn(move || {
                    let _ = std::io::copy(&mut from, &mut to);
                    let _ = to.shutdown(Shutdown::Both);
                });
                let left = counted.clone();
                std::thread::spawn(move || lie(server, client, &left));
            }
        });
        Self { port, left }
    }
}

fn lie(mut server: TcpStream, mut client: TcpStream, left: &AtomicU64) {
    let mut buffer = vec![0; 1 << 16];
    let mut has_lied = false;
    while let Ok(some @ 1..) = server.read(&mut buffer) {
        // The keys are made in packets of the first kind, and what follows is in none.
        if !(0x12..=0x17).contains(&buffer[0]) {
            let before = left.fetch_sub(some as u64, SeqCst);
            if before < some as u64 {
                let at = before as usize;
                buffer[at] ^= 1 << (before % 8);
                left.store(u64::MAX, SeqCst);
                has_lied = true;
            }
        }
        if client.write_all(&buffer[..some]).is_err() {
            break;
        }
        if has_lied {
            // Whoever now waits for more must not wait forever.
            let _ = server.set_read_timeout(Some(Duration::from_millis(100)));
        }
    }
    let _ = client.shutdown(Shutdown::Both);
    let _ = server.shutdown(Shutdown::Both);
}

/// One changed bit may be a changed value, which nobody can notice without encryption. But
/// nothing may crash, hang, or take all memory.
#[test]
fn damaged_answers_are_survived() {
    let db = Database::new();
    db.run(
        "CREATE TABLE t (id int PRIMARY KEY, a nvarchar(max), b varchar(20), c decimal(38, 9), \
         d datetime2(3), e varbinary(max), f float, g uniqueidentifier, h datetimeoffset, \
         i time, j date, k money, l bit, m xml)",
    );
    db.run(
        "INSERT INTO t SELECT TOP 20 ROW_NUMBER() OVER (ORDER BY (SELECT 1)), REPLICATE(N'é', 99), \
         'abc', 1.5, SYSDATETIME(), 0x0102, 0.5, NEWID(), SYSDATETIMEOFFSET(), SYSDATETIME(), \
         SYSDATETIME(), 7, 1, '<a/>' FROM sys.all_columns",
    );
    let liar = Liar::start();
    let read_all = || -> Result<usize> {
        let mut config = db.settings();
        config["port"] = json!(liar.port);
        config["host"] = json!("127.0.0.1");
        config["sslmode"] = json!("disable");
        let source = try_connector(Role::Source, &config)?;
        open(&source, &["t"], None, ReadMode::Table)?;
        let plan = driver::plan(&source, 0, driver::spec(1))?;
        driver::read(&source, 0, &plan).map(|(rows, _)| rows.len())
    };
    liar.left.store(u64::MAX / 2, SeqCst);
    assert_eq!(read_all().unwrap(), 20);
    let all = u64::MAX / 2 - liar.left.load(SeqCst);
    let rounds: u64 = std::env::var("ELVER_DAMAGE_ROUNDS").map_or(150, |n| n.parse().unwrap());
    let mut noticed = 0;
    for round in 0..rounds {
        let at = round * all / rounds + round % 7;
        liar.left.store(at, SeqCst);
        let start = Instant::now();
        if let Err(e) = read_all() {
            noticed += 1;
            let crashed = ["panicked", "exited", "signal"].iter().any(|w| e.message.contains(w));
            assert!(!crashed, "bit in byte {at} of {all}: {e}");
        }
        assert!(start.elapsed() < Duration::from_secs(20), "bit in byte {at} of {all}");
    }
    println!("{noticed} of {rounds} damaged answers of {all} bytes were noticed");
    assert!(noticed > rounds / 10);
}
