//! Finding a server and logging in: settings, sockets, several hosts, and every way to log in.

mod support;

use elver_sdk::protocol::*;
use mysql::prelude::Queryable;
use serde_json::{json, Value};
use std::net::{Shutdown, TcpStream};
use std::os::unix::net::UnixListener;
use support::*;

fn check(config: &Value) -> Result<()> {
    try_connector(Role::Source, config)?.call(Request::Check).map(drop)
}

fn refused(config: Value) -> Error {
    check(&config).expect_err(&config.to_string())
}

#[test]
fn settings_that_mean_nothing_are_named() {
    let url = |parameters: &str| json!({"url": format!("mysql://u:hunter2@h/d?{parameters}")});
    for (config, words) in [
        (json!({"url": "mysql://h/%4"}), "url"),
        (json!({"url": "postgres://u:hunter2@h"}), "mysql:// or mariadb://"),
        (url("sslmode=maybe"), "sslmode must be one of disable"),
        (url("sslmod=require"), "\"sslmod\", which is not known"),
        (url("allowPublicKeyRetrieval=1"), "allowPublicKeyRetrieval must be true or false"),
        (json!({"host": "h", "port": 70000}), "from 1 to 65535"),
        (json!({"host": "h", "zero_dates": "keep"}), "zero_dates"),
        (json!({"host": "h", "types": {"a": "number"}}), "types"),
    ] {
        let e = refused(config);
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(e.message.contains(words) && !e.message.contains("hunter2"), "{e}");
    }
}

#[test]
fn a_path_as_the_host_means_a_socket() {
    let db = Database::new();
    let dir = Lanes::new();
    let path = dir.path().join("mysqld.sock");
    let listener = UnixListener::bind(&path).unwrap();
    std::thread::spawn(move || {
        for client in listener.incoming() {
            let mut client = client.unwrap();
            let (host, port, ..) = address();
            let mut server = TcpStream::connect((host, port)).unwrap();
            let (mut from, mut to) = (client.try_clone().unwrap(), server.try_clone().unwrap());
            std::thread::spawn(move || {
                let _ = std::io::copy(&mut from, &mut to);
                let _ = to.shutdown(Shutdown::Both);
            });
            std::thread::spawn(move || {
                let _ = std::io::copy(&mut server, &mut client);
                let _ = client.shutdown(Shutdown::Both);
            });
        }
    });
    // Nothing leaves the machine, so there is nothing to encrypt.
    check(&json!({"url": db.url(), "host": path, "sslmode": "verify-full"})).unwrap();
    let e = refused(json!({"host": dir.path().join("none.sock")}));
    assert_eq!(e.class, ErrorClass::Transient, "{e}");
    assert!(e.message.contains("none.sock"), "{e}");
}

#[test]
fn the_first_host_that_answers_is_used() {
    let db = Database::new();
    let (host, port, user, password) = address();
    let url = |hosts: &str| format!("mysql://{user}:{password}@{hosts}/{}", db.name);
    // Nothing listens on the first one.
    check(&json!({"url": url(&format!("127.0.0.1:1,{host}:{port}"))})).unwrap();
    let e = refused(json!({"url": url("127.0.0.1:1")}));
    assert_eq!(e.class, ErrorClass::Transient, "{e}");
    assert!(e.message.contains("127.0.0.1 port 1"), "{e}");
}

#[test]
fn what_the_server_does_not_allow_is_said() {
    let db = Database::new();
    let e = refused(json!({"url": format!("{}/nothing_here", server())}));
    assert_eq!(e.class, ErrorClass::Config, "{e}");
    assert!(e.message.contains("Unknown database 'nothing_here'"), "{e}");
    let user = format!("{}_u", db.name);
    db.run(&format!("CREATE USER {user} IDENTIFIED BY 'x'"));
    let e = refused(json!({"url": db.url(), "user": user, "password": "x"}));
    assert_eq!(e.class, ErrorClass::Config, "{e}");
    db.run(&format!("DROP USER {user}"));
}

/// How users log in: what to ask the server for, and what makes such a user.
fn plugins() -> Vec<(&'static str, &'static str, &'static str)> {
    if !is_maria() {
        return vec![
            ("caching_sha2_password", "", "IDENTIFIED WITH caching_sha2_password BY"),
            ("mysql_native_password", "", "IDENTIFIED WITH mysql_native_password BY"),
        ];
    }
    vec![
        ("mysql_native_password", "", "IDENTIFIED VIA mysql_native_password USING PASSWORD"),
        ("ed25519", "auth_ed25519", "IDENTIFIED VIA ed25519 USING PASSWORD"),
        ("parsec", "auth_parsec", "IDENTIFIED VIA parsec USING PASSWORD"),
    ]
}

/// With right, wrong and empty passwords, with TLS and without, and for a server that has seen the
/// user before or not.
#[test]
fn every_way_to_log_in_works() {
    let db = Database::new();
    let mut admin = db.client();
    let has_tls = check(&json!({"url": db.url(), "sslmode": "require"})).is_ok();
    let mut done = vec![];
    for (plugin, library, identified) in plugins() {
        if !library.is_empty() {
            let _ = admin.query_drop(format!("INSTALL SONAME '{library}'"));
        }
        let user = format!("{}_u", db.name);
        for (n, password) in ["corréct:h%orse 'p w'", &"long".repeat(20), ""].iter().enumerate() {
            let quoted = password.replace('\'', "''");
            let close = if is_maria() { ("(", ")") } else { ("", "") };
            let sql = format!("CREATE USER {user} {identified} {}'{quoted}'{}", close.0, close.1);
            if let Err(e) = admin.query_drop(sql) {
                println!("skipped: {plugin}: {e}");
                break;
            }
            admin.query_drop(format!("GRANT ALL ON {}.* TO {user}", db.name)).unwrap();
            let log_in = |password: &str, mode: &str, key: bool| {
                let mut config = json!({"url": db.url(), "user": user, "password": password});
                config["sslmode"] = json!(mode);
                config["allow_public_key_retrieval"] = json!(key);
                check(&config)
            };
            let what = format!("{plugin}, password {n}");
            // Before 11.8, the server lets nobody in like that, not even its own client.
            if plugin == "ed25519" && password.is_empty() && version().1 < (11, 8) {
                assert_eq!(log_in("", "disable", false).unwrap_err().class, ErrorClass::Config);
                admin.query_drop(format!("DROP USER {user}")).unwrap();
                continue;
            }
            let modes = if has_tls { &["disable", "prefer", "require"][..] } else { &["disable"] };
            // Forgets whom it has seen.
            let forget = |admin: &mut mysql::Conn| admin.query_drop("FLUSH PRIVILEGES").unwrap();
            let caches = plugin == "caching_sha2_password" && !password.is_empty();
            for mode in modes {
                forget(&mut admin);
                if caches && *mode == "disable" {
                    let e = log_in(password, mode, false).unwrap_err();
                    assert_eq!(e.class, ErrorClass::Config, "{what}: {e}");
                    assert!(e.message.contains("does not send without TLS"), "{what}: {e}");
                    log_in(password, mode, true).unwrap_or_else(|e| panic!("{what}, key: {e}"));
                }
                // The second time, the server remembers.
                for _ in 0..2 {
                    log_in(password, mode, false).unwrap_or_else(|e| panic!("{what} {mode}: {e}"));
                }
                for seen in [true, false] {
                    if !seen {
                        forget(&mut admin);
                    }
                    for wrong in ["hunter2", ""].iter().filter(|w| *w != password) {
                        let e = log_in(wrong, mode, true).expect_err(&what);
                        assert_eq!(e.class, ErrorClass::Config, "{what}: {e}");
                        assert!(e.message.contains("Access denied"), "{what}: {e}");
                        assert!(!e.message.contains("hunter2"), "{what}: {e}");
                    }
                }
                done.push((plugin, n, *mode));
            }
            admin.query_drop(format!("DROP USER {user}")).unwrap();
        }
    }
    println!("logged in: {done:?}");
    assert!(!done.is_empty());
}
