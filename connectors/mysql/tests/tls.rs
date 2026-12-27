//! Encryption: which certificates are trusted in which mode, and what is sent to whom. A small
//! server in front of the test server speaks TLS, so this needs nothing from that itself.

mod support;

use elver_sdk::protocol::*;
use mysql::prelude::Queryable;
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig, ServerConnection, StreamOwned};
use serde_json::{json, Value};
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{mpsc, Arc};
use std::time::Duration;
use support::*;

type Authority = CertifiedIssuer<'static, KeyPair>;
type Tls = StreamOwned<ServerConnection, TcpStream>;

/// The flag of a client that wants TLS, in the second byte of what it can do.
const TLS: u8 = 0x08;

fn authority() -> Authority {
    let mut params = CertificateParams::new(vec![]).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    CertifiedIssuer::self_signed(params, KeyPair::generate().unwrap()).unwrap()
}

fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// A server that shows a certificate for this name.
fn config(name: &str, by: &Authority) -> ServerConfig {
    let (certificate, key) = signed(name, by);
    ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![certificate], key)
        .unwrap()
}

fn signed(name: &str, by: &Authority) -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
    let key = KeyPair::generate().unwrap();
    let certificate = CertificateParams::new(vec![name.into()]).unwrap().signed_by(&key, &**by);
    (certificate.unwrap().der().clone(), PrivateKeyDer::Pkcs8(key.serialize_der().into()))
}

/// One packet with its head, or nothing if the other side is gone.
fn packet(from: &mut impl Read) -> Vec<u8> {
    let mut packet = vec![0; 4];
    if from.read_exact(&mut packet).is_err() {
        return vec![];
    }
    let length = u32::from_le_bytes([packet[0], packet[1], packet[2], 0]) as usize;
    packet.resize(4 + length, 0);
    from.read_exact(&mut packet[4..]).map_or(vec![], |()| packet)
}

/// Takes the login over TLS and hands it on without. The server does not see the request to
/// encrypt, so it counts one packet less.
fn serve(config: ServerConfig) -> u16 {
    let config = Arc::new(config);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for client in listener.incoming() {
            let config = config.clone();
            std::thread::spawn(move || {
                let mut client = client.unwrap();
                let (host, port, ..) = address();
                let mut server = TcpStream::connect((host, port)).unwrap();
                let mut greeting = packet(&mut server);
                // The server may have no TLS of its own. What it can do comes after its version,
                // the number of the connection and 9 bytes more.
                let version = greeting[5..].iter().position(|b| *b == 0).unwrap();
                greeting[5 + version + 1 + 4 + 9 + 1] |= TLS;
                client.write_all(&greeting).unwrap();
                assert_eq!(packet(&mut client).len(), 4 + 32);
                let mut tls = StreamOwned::new(ServerConnection::new(config).unwrap(), client);
                let mut login = packet(&mut tls);
                if login.is_empty() {
                    return;
                }
                login[5] &= !TLS;
                while !login.is_empty() {
                    login[3] -= 1;
                    server.write_all(&login).unwrap();
                    loop {
                        let mut answer = packet(&mut server);
                        answer[3] += 1;
                        tls.write_all(&answer).and_then(|()| tls.flush()).unwrap();
                        match answer[4..] {
                            [0 | 0xff, ..] => return forward(tls, server),
                            // It remembers the password, and lets the client in.
                            [1, 3] => {}
                            _ => break,
                        }
                    }
                    login = packet(&mut tls);
                }
            });
        }
    });
    port
}

fn forward(mut tls: Tls, mut server: TcpStream) {
    let mut buffer = [0; 16 << 10];
    let soon = Some(Duration::from_millis(1));
    tls.sock.set_read_timeout(soon).unwrap();
    server.set_read_timeout(soon).unwrap();
    let wait = |e: &std::io::Error| matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut);
    loop {
        match tls.read(&mut buffer) {
            Err(e) if wait(&e) => {}
            Ok(0) | Err(_) => return,
            Ok(n) => server.write_all(&buffer[..n]).unwrap(),
        }
        match server.read(&mut buffer) {
            Err(e) if wait(&e) => {}
            Ok(0) | Err(_) => return,
            Ok(n) => tls.write_all(&buffer[..n]).and_then(|()| tls.flush()).unwrap(),
        }
    }
}

struct Files(Lanes);

impl Files {
    fn write(&self, name: &str, pem: &str) -> PathBuf {
        let path = self.0.path().join(name);
        std::fs::write(&path, pem).unwrap();
        path
    }
}

#[test]
fn certificates_are_checked_as_far_as_the_mode_says() {
    // This also makes the server remember the password, so that it does not want it once more.
    let db = Database::new();
    let files = Files(Lanes::new());
    let (good, evil) = (authority(), authority());
    let good_pem = files.write("good.pem", &good.pem());
    let right = serve(config("localhost", &good));
    let wrong_name = serve(config("elsewhere.example", &good));
    let forged = serve(config("localhost", &evil));

    let none = PathBuf::new();
    for (port, mode, root, works) in [
        (right, "prefer", &none, true),
        (right, "require", &none, true),
        (forged, "require", &none, true),
        // Naming an authority turns `require` into `verify-ca`.
        (forged, "require", &good_pem, false),
        (right, "verify-ca", &good_pem, true),
        (right, "verify-full", &good_pem, true),
        (wrong_name, "verify-ca", &good_pem, true),
        (wrong_name, "verify-full", &good_pem, false),
        (forged, "verify-ca", &good_pem, false),
        (forged, "verify-full", &good_pem, false),
        // Not signed by anyone this machine trusts.
        (right, "verify-ca", &none, false),
        (right, "verify-full", &none, false),
    ] {
        let mut config = json!({
            "url": db.url(), "host": "localhost", "port": port, "sslmode": mode,
        });
        if root != &none {
            config["sslrootcert"] = json!(root);
        }
        match connector(Role::Source, &config).call(Request::Check) {
            Ok(_) => assert!(works, "{mode} with {root:?} trusted a server it should not"),
            Err(e) => {
                assert!(!works, "{mode} with {root:?}: {e}");
                assert_eq!(e.class, ErrorClass::Config, "{e}");
                assert!(e.message.contains("sslrootcert"), "{e}");
            }
        }
    }
}

/// Servers may ask who the client is, and may be older than TLS 1.3.
#[test]
fn a_client_certificate_is_shown_if_it_is_set() {
    let db = Database::new();
    let files = Files(Lanes::new());
    let (servers, clients) = (authority(), authority());
    let mut roots = RootCertStore::empty();
    roots.add(clients.der().clone()).unwrap();
    let verifier =
        WebPkiClientVerifier::builder_with_provider(roots.into(), provider()).build().unwrap();
    let (certificate, key) = signed("localhost", &servers);
    let old = ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS12])
        .unwrap()
        .with_client_cert_verifier(verifier)
        .with_single_cert(vec![certificate], key);
    let port = serve(old.unwrap());
    let key = KeyPair::generate().unwrap();
    let mine = CertificateParams::new(vec!["someone".into()]).unwrap().signed_by(&key, &*clients);
    let mut config = json!({
        "url": db.url(), "host": "localhost", "port": port, "sslmode": "verify-full",
        "sslrootcert": files.write("root.pem", &servers.pem()),
    });
    connector(Role::Source, &config).call(Request::Check).unwrap_err();
    config["sslcert"] = json!(files.write("mine.pem", &mine.unwrap().pem()));
    config["sslkey"] = json!(files.write("mine.key", &key.serialize_pem()));
    connector(Role::Source, &config).call(Request::Check).unwrap();
}

/// A server that asks for the password itself. Tells what the client answers inside of TLS, which is
/// 1 if it leaves.
fn curious(config: ServerConfig, ask: &'static [u8]) -> (u16, mpsc::Receiver<Vec<u8>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (send, heard) = mpsc::channel();
    std::thread::spawn(move || {
        let mut client = listener.accept().unwrap().0;
        let greeting = [
            b"\x0a8.4.0\0\x01\0\0\0abcdefgh\0\xff\xff\x2d\x02\0\xff\xff\x15",
            &[0; 10][..],
            b"ijklmnopqrst\0caching_sha2_password\0",
        ]
        .concat();
        client.write_all(&[&[greeting.len() as u8, 0, 0, 0], &greeting[..]].concat()).unwrap();
        packet(&mut client);
        let mut tls = StreamOwned::new(ServerConnection::new(config.into()).unwrap(), client);
        if packet(&mut tls).is_empty() {
            return;
        }
        let message = [&[ask.len() as u8, 0, 0, 3], ask].concat();
        tls.write_all(&message).and_then(|()| tls.flush()).unwrap();
        let _ = send.send(packet(&mut tls).get(4..).unwrap_or_default().to_vec());
        let _ = tls.sock.shutdown(Shutdown::Both);
    });
    (port, heard)
}

#[test]
fn a_readable_password_goes_only_to_a_server_whose_certificate_was_checked() {
    let files = Files(Lanes::new());
    let good = authority();
    let root = files.write("good.pem", &good.pem());
    let clear = b"\xfemysql_clear_password\0";
    for (ask, mode, sent) in [
        (&clear[..], "prefer", false),
        (clear, "require", false),
        (clear, "verify-ca", true),
        (clear, "verify-full", true),
        // As every client of MySQL does it: whoever wants more sets verify-full.
        (b"\x01\x04", "require", true),
        (b"\x01\x04", "verify-full", true),
    ] {
        let (port, heard) = curious(config("localhost", &good), ask);
        let mut config = json!({
            "host": "localhost", "port": port, "user": "u", "password": "hunter2", "sslmode": mode,
        });
        if mode.starts_with("verify") {
            config["sslrootcert"] = json!(root);
        }
        let e = connector(Role::Source, &config).call(Request::Check).unwrap_err();
        assert!(!e.message.contains("hunter2"), "{e}");
        let heard = heard.recv().unwrap();
        assert_eq!(heard, if sent { &b"hunter2\0"[..] } else { &[1] }, "{ask:?} {mode}: {e}");
        assert!(sent || e.message.contains("set sslmode to verify-full"), "{e}");
    }
}

/// The server's own TLS, if it has any.
#[test]
fn the_test_server_itself() {
    let db = Database::new();
    let check = |mode: &str| -> Result<Value> {
        let mut config = db.settings();
        config["sslmode"] = json!(mode);
        connector(Role::Source, &config).call(Request::Check).map(|_| json!(null))
    };
    let sql = "SHOW VARIABLES LIKE 'have_ssl'";
    let mut client = db.client();
    let old = client.query_first::<(String, String), _>(sql).unwrap();
    // MySQL dropped the variable when it began to encrypt always.
    if old.is_some_and(|(_, value)| value != "YES") {
        assert!(check("require").unwrap_err().message.contains("does not offer TLS"));
        check("prefer").unwrap();
        return;
    }
    check("require").unwrap();
    // Its certificate is its own.
    assert_eq!(check("verify-full").unwrap_err().class, ErrorClass::Config);
}
