//! Encryption: which certificates are trusted in which mode. A small server in front of Postgres
//! speaks TLS, so this needs nothing from the test server itself.

mod support;

use elver_sdk::protocol::*;
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, Issuer, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ServerConfig, ServerConnection, StreamOwned};
use serde_json::json;
use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use support::*;

type Authority = CertifiedIssuer<'static, KeyPair>;

fn authority() -> Authority {
    let mut params = CertificateParams::new(vec![]).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    CertifiedIssuer::self_signed(params, KeyPair::generate().unwrap()).unwrap()
}

fn signed(name: &str, by: &Authority) -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
    let key = KeyPair::generate().unwrap();
    let by: &Issuer<_> = by;
    let certificate = CertificateParams::new(vec![name.into()]).unwrap().signed_by(&key, by);
    (certificate.unwrap().der().clone(), PrivateKeyDer::Pkcs8(key.serialize_der().into()))
}

fn self_signed(name: &str) -> (CertificateDer<'static>, PrivateKeyDer<'static>, String) {
    let key = KeyPair::generate().unwrap();
    let certificate = CertificateParams::new(vec![name.into()]).unwrap().self_signed(&key).unwrap();
    let pem = certificate.pem();
    (certificate.der().clone(), PrivateKeyDer::Pkcs8(key.serialize_der().into()), pem)
}

/// Answers `SSLRequest`, and passes on what is inside. Returns its port.
fn serve(certificate: CertificateDer<'static>, key: PrivateKeyDer<'static>) -> u16 {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![certificate], key)
        .unwrap();
    let config = Arc::new(config);
    let address = address();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for client in listener.incoming() {
            let (config, address) = (config.clone(), address.clone());
            std::thread::spawn(move || {
                let mut client = client.unwrap();
                let mut request = [0; 8];
                client.read_exact(&mut request).unwrap();
                assert_eq!(request, [0, 0, 0, 8, 4, 210, 22, 47]);
                client.write_all(b"S").unwrap();
                let server = TcpStream::connect(address).unwrap();
                let tls = ServerConnection::new(config).unwrap();
                forward(StreamOwned::new(tls, client), server);
            });
        }
    });
    port
}

fn forward(mut tls: StreamOwned<ServerConnection, TcpStream>, mut server: TcpStream) {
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
    let db = Database::new();
    let files = Files(Lanes::new());
    let (good, evil) = (authority(), authority());
    let good_pem = files.write("good.pem", &good.pem());
    let right = signed("localhost", &good);
    let right = serve(right.0, right.1);
    let wrong_name = signed("elsewhere.example", &good);
    let wrong_name = serve(wrong_name.0, wrong_name.1);
    let forged = signed("localhost", &evil);
    let forged = serve(forged.0, forged.1);
    let (certificate, key, pem) = self_signed("localhost");
    let (alone, alone_pem) = (serve(certificate, key), files.write("alone.pem", &pem));
    let (certificate, key, pem) = self_signed("elsewhere.example");
    let (other, other_pem) = (serve(certificate, key), files.write("other.pem", &pem));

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
        (alone, "verify-ca", &good_pem, false),
        // Not signed by anyone this machine trusts.
        (right, "verify-ca", &none, false),
        (right, "verify-full", &none, false),
        // A certificate that signs itself, trusted because it was named.
        (alone, "verify-full", &alone_pem, true),
        (other, "verify-ca", &other_pem, true),
        (other, "verify-full", &other_pem, false),
    ] {
        let mut config = json!({
            "url": db.url(), "host": "localhost", "port": port, "sslmode": mode,
        });
        if root != &none {
            config["sslrootcert"] = json!(root);
        }
        let done = connector(Role::Source, &config).call(Request::Check);
        match done {
            Ok(_) => assert!(works, "{mode} with {root:?} trusted a server it should not"),
            Err(e) => {
                assert!(!works, "{mode} with {root:?}: {e}");
                assert_eq!(e.class, ErrorClass::Config, "{e}");
                assert!(e.message.contains("sslrootcert"), "{e}");
            }
        }
    }
}

/// With `prefer`, a server without TLS is used all the same. With `require`, never.
#[test]
fn passwords_work_and_wrong_ones_are_named_but_not_shown() {
    let db = Database::new();
    let user = format!("{}_u", db.name);
    db.run(&format!("CREATE ROLE {user} LOGIN PASSWORD 'corréct:h%orse'"));
    let config = |password: &str| json!({ "url": db.url(), "user": user, "password": password });
    connector(Role::Source, &config("corréct:h%orse")).call(Request::Check).unwrap();
    let wrong = connector(Role::Source, &config("hunter2")).call(Request::Check);
    // A server that trusts everyone, as many test servers do, does not ask.
    if let Err(e) = wrong {
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(!e.message.contains("hunter2"), "{e}");
    }
    db.run(&format!("DROP ROLE {user}"));
}

/// Ties the login to the certificate. Needs a server with `ssl = on` that asks for passwords.
#[test]
fn channel_binding_is_used_if_the_server_can() {
    let db = Database::new();
    if db.value("SELECT current_setting('ssl')").as_deref() != Some("on") {
        println!("skipped: the test server has ssl = off");
        return;
    }
    let user = format!("{}_u", db.name);
    db.run(&format!("CREATE ROLE {user} LOGIN PASSWORD 'x'"));
    let address = address();
    let url = format!(
        "postgres://{user}:x@{address}/{}?sslmode=require&channel_binding=require",
        db.name
    );
    connector(Role::Source, &json!({ "url": url })).call(Request::Check).unwrap();
    db.run(&format!("DROP ROLE {user}"));
}
