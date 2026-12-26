//! Finding a server and logging in: settings, sockets, several hosts, and what servers ask for.

mod support;

use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::Cell;
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::unix::net::UnixListener;
use std::process::Command;
use support::*;

fn check(config: &Value) -> Result<()> {
    try_connector(Role::Source, config)?.call(Request::Check).map(drop)
}

fn refused(config: Value) -> Error {
    check(&config).expect_err(&config.to_string())
}

#[test]
fn settings_that_mean_nothing_are_named() {
    let url = |parameters: &str| json!({"url": format!("postgres://u:hunter2@h/d?{parameters}")});
    for (config, words) in [
        (json!({"url": "postgres://h/%4"}), "url"),
        (url("sslmode=maybe"), "sslmode must be one of disable"),
        (url("port=70000"), "port must be one of 1 to 65535"),
        (url("connect_timeout=soon"), "connect_timeout must be one of 0 to 3600"),
        (url("channel_binding=maybe"), "channel_binding must be one of disable, prefer, require"),
        (url("target_session_attrs=best"), "target_session_attrs must be one of any, read-write"),
        (url("sslmod=require"), "\"sslmod\", which is not known"),
        (url("sslcert=/a.pem"), "sslcert and sslkey must be given together"),
        (json!({"host": "h", "sslkey": "/a.key"}), "sslcert and sslkey must be given together"),
        (json!({"host": "h", "port": 70000}), "from 1 to 65535"),
        (json!({"host": "h", "connect_timeout": 0}), "from 1 to 3600"),
    ] {
        let e = refused(config);
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(e.message.contains(words) && !e.message.contains("hunter2"), "{e}");
    }
}

/// Settings of other clients that change nothing here are fine in a URL.
#[test]
fn a_url_made_for_other_clients_works() {
    let db = Database::new();
    let (host, port) =
        address().rsplit_once(':').map(|(h, p)| (h.to_string(), p.to_string())).unwrap();
    // The login is the one of the test server.
    let mut config = json!({
        "url": db.url().replace(&address(), "") + "?keepalives=1&client_encoding=latin1&\
            application_name=my%20loader&connect_timeout=30&sslmode=allow&channel_binding=disable&\
            port=" + &port,
        "host": host,
    });
    db.run("CREATE TABLE t AS SELECT 1 AS id, 'é' AS v");
    let source = connector(Role::Source, &config);
    open(&source, &["t"], None, ReadMode::Table).unwrap();
    let sql = "SELECT application_name FROM pg_stat_activity WHERE datname = current_database() \
               AND application_name = 'my loader' LIMIT 1";
    assert_eq!(db.value(sql).as_deref(), Some("my loader"));
    let plan = plan(&source, 0, spec(1)).unwrap();
    assert_eq!(read(&source, 0, &plan).unwrap().0, [[Cell::Int(1), Cell::text("é")]]);
    config["port"] = json!(1);
    assert!(refused(config).message.contains("port 1"));
}

#[test]
fn a_directory_as_the_host_means_its_socket() {
    let db = Database::new();
    db.run("CREATE TABLE t AS SELECT generate_series(1, 5000) AS id");
    let dir = Lanes::new();
    let listener = UnixListener::bind(dir.path().join(".s.PGSQL.6543")).unwrap();
    std::thread::spawn(move || {
        for client in listener.incoming() {
            let client = client.unwrap();
            let answers = client.try_clone().unwrap();
            connect_both((client, answers), TcpStream::connect(address()).unwrap());
        }
    });
    // Nothing leaves the machine, so there is nothing to encrypt.
    let config =
        json!({"url": db.url(), "host": dir.path(), "port": 6543, "sslmode": "verify-full"});
    let source = connector(Role::Source, &config);
    open(&source, &["t"], None, ReadMode::Table).unwrap();
    let plan = plan(&source, 0, spec(2)).unwrap();
    assert_eq!(read(&source, 0, &plan).unwrap().0.len(), 5000);

    let e = refused(json!({"host": dir.path(), "port": 6544}));
    assert_eq!(e.class, ErrorClass::Transient, "{e}");
    assert!(e.message.contains(&*dir.path().to_string_lossy()), "{e}");
}

#[test]
fn the_first_host_that_fits_is_used() {
    let db = Database::new();
    // Nothing listens on the first one.
    let hosts = format!("127.0.0.1:1,{}", address());
    let config = |wanted: &str| {
        let url = db.url().replace(&address(), &hosts);
        json!({"url": format!("{url}?target_session_attrs={wanted}")})
    };
    for wanted in ["any", "read-write", "primary"] {
        check(&config(wanted)).unwrap_or_else(|e| panic!("{wanted}: {e}"));
    }
    for wanted in ["standby", "read-only"] {
        let e = refused(config(wanted));
        assert_eq!(e.class, ErrorClass::Transient, "{e}");
        // Each host has its own reason.
        assert!(e.message.contains("at 127.0.0.1 port 1:"), "{e}");
        assert!(e.message.contains("not what target_session_attrs asks for"), "{e}");
    }
    db.run(&format!("ALTER DATABASE {} SET default_transaction_read_only = on", db.name));
    check(&config("read-only")).unwrap();
    assert_eq!(refused(config("read-write")).class, ErrorClass::Transient);
}

/// A server that sends `asks` after the first message of a client. If the answer is `expected`, it
/// lets the client in, but turns out to be too old.
fn pretend(asks: Vec<u8>, expected: &'static [u8]) -> Value {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let (mut client, _) = listener.accept().unwrap();
        read_untagged(&mut client);
        client.write_all(&asks).unwrap();
        // One that gives up sends nothing.
        let mut first = [0];
        if client.read(&mut first).unwrap_or(0) == 0 {
            return;
        }
        let answer = read_untagged(&mut client);
        let reply = if (first[0], &answer[..]) == (b'p', expected) {
            let version = message(b'S', b"server_version\x009.6.24\0");
            [authentication(0, b""), version, message(b'Z', b"I")].concat()
        } else {
            message(b'E', b"SFATAL\0VFATAL\0C28P01\0Mthat was wrong\0\0")
        };
        client.write_all(&reply).unwrap();
        let _ = client.read(&mut first);
    });
    json!({"host": "127.0.0.1", "port": port, "user": "ann", "sslmode": "disable"})
}

#[test]
fn passwords_are_sent_as_the_server_asks() {
    let clear = || pretend(authentication(3, b""), b"secret\0");
    let hashed =
        || pretend(authentication(5, &[1, 2, 3, 4]), b"md59009ce60b9ca97f1e752376843d1309e\0");
    for ask in [&clear as &dyn Fn() -> Value, &hashed] {
        let mut config = ask();
        config["password"] = json!("secret");
        // It got as far as the version, so it was let in.
        let e = refused(config);
        assert!(e.message.contains("speaks as Postgres 9; 15 or newer is needed"), "{e}");
        let mut config = ask();
        config["password"] = json!("hunter2");
        let e = refused(config);
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(e.message.contains("that was wrong") && !e.message.contains("hunter2"), "{e}");
        let e = refused(ask());
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(e.message.contains("password of user \"ann\"; set `password`"), "{e}");
    }
}

#[test]
fn ways_to_log_in_that_are_not_supported() {
    for (asks, words) in [
        (authentication(7, b""), "Kerberos or SSPI"),
        (authentication(99, b""), "a method Elver does not know"),
        (authentication(10, b"OAUTHBEARER\0\0"), "no way to log in that Elver knows"),
    ] {
        let mut config = pretend(asks, b"");
        config["password"] = json!("secret");
        let e = refused(config);
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(e.message.contains(words), "{e}");
    }
}

/// Something else listens there, or breaks off.
#[test]
fn servers_that_make_no_sense() {
    let sent = [
        // Read as a message, this is one of 1.4 GB. Nobody has sent that much yet.
        b"HTTP/1.1 400 Bad Request\r\n\r\n".to_vec(),
        message(b'R', b"\0"),
        // The end of a login that never began.
        authentication(12, b"v=x"),
        authentication(5, b"\x01"),
        vec![b'R', 0, 0, 0, 1],
    ];
    for asks in sent {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let (mut client, _) = listener.accept().unwrap();
            read_untagged(&mut client);
            client.write_all(&asks).unwrap();
            client.shutdown(Shutdown::Write).unwrap();
            let _ = client.read(&mut [0]);
        });
        let mut command = Command::new("sh");
        let program = env!("CARGO_BIN_EXE_elver-connector-postgres");
        // Where there is such a limit, taking 2 GB for the message ends the process.
        command.args(["-c", "ulimit -v 1500000 2>/dev/null; exec \"$0\"", program]);
        let source = Client::spawn(command, LIMIT).unwrap();
        let config = json!({
            "host": "127.0.0.1", "port": port, "password": "secret", "sslmode": "disable",
        });
        source.call(Request::Configure { role: Role::Source, config, streams: vec![] }).unwrap();
        let e = source.call(Request::Check).unwrap_err();
        assert!(e.message.contains("Postgres") || e.message.contains("server"), "{e}");
        // It is still there to say so.
        source.call(Request::Check).unwrap_err();
        source.call(Request::Hello { protocol: PROTOCOL }).unwrap();
    }
}
