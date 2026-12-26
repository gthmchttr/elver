//! Encryption: which certificates are trusted in which mode. A small server in front of Postgres
//! speaks TLS, so this needs nothing from the test server itself.

mod support;

use elver_sdk::protocol::*;
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, Issuer, KeyPair};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{
    ConfigBuilder, RootCertStore, ServerConfig, ServerConnection, StreamOwned, WantsVerifier,
};
use serde_json::json;
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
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
    serve_as(builder().with_no_client_auth().with_single_cert(vec![certificate], key).unwrap())
}

fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

fn builder() -> ConfigBuilder<ServerConfig, WantsVerifier> {
    ServerConfig::builder_with_provider(provider()).with_safe_default_protocol_versions().unwrap()
}

fn serve_as(config: ServerConfig) -> u16 {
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
    let port = serve_as(
        ServerConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&rustls::version::TLS12])
            .unwrap()
            .with_client_cert_verifier(verifier)
            .with_single_cert(vec![certificate], key)
            .unwrap(),
    );
    let root = files.write("root.pem", &servers.pem());
    let person = |name: &str, by: &Authority| {
        let key = KeyPair::generate().unwrap();
        let params = CertificateParams::new(vec!["someone".into()]).unwrap();
        let certificate = params.signed_by(&key, &**by).unwrap();
        let certificate = files.write(&format!("{name}.pem"), &certificate.pem());
        (certificate, files.write(&format!("{name}.key"), &key.serialize_pem()))
    };
    let (mine, my_key) = person("mine", &clients);
    let (stranger, stranger_key) = person("stranger", &servers);
    let nothing = files.write("empty.pem", "");
    let missing = files.0.path().join("missing");
    let check = |more: serde_json::Value| {
        let mut config = json!({
            "url": db.url(), "host": "localhost", "port": port, "sslmode": "verify-full",
            "sslrootcert": root,
        });
        config.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        connector(Role::Source, &config).call(Request::Check)
    };
    check(json!({"sslcert": mine, "sslkey": my_key})).unwrap();
    check(json!({})).unwrap_err();
    check(json!({"sslcert": stranger, "sslkey": stranger_key})).unwrap_err();
    for (more, words) in [
        (json!({"sslcert": mine, "sslkey": missing}), "cannot read sslkey"),
        (json!({"sslcert": missing, "sslkey": my_key}), "cannot read sslcert"),
        (json!({"sslcert": nothing, "sslkey": my_key}), "it holds no certificate"),
        // The key of another certificate.
        (json!({"sslcert": mine, "sslkey": stranger_key}), "TLS cannot be set up"),
        (json!({"sslrootcert": nothing}), "cannot read sslrootcert"),
    ] {
        let e = check(more).unwrap_err();
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(e.message.contains(words), "{e}");
    }
}

fn base64(bytes: &[u8]) -> String {
    const DIGITS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for three in bytes.chunks(3) {
        let bits =
            three.iter().fold(0u32, |n, b| n << 8 | u32::from(*b)) << (8 * (3 - three.len()));
        for i in 0..4 {
            let digit = DIGITS[(bits >> (18 - 6 * i)) as usize & 63];
            out.push(if i <= three.len() { digit.into() } else { '=' });
        }
    }
    out
}

/// What a server that offers `PLUS` does once the client has said hello.
#[derive(Clone, Copy, PartialEq)]
enum Then {
    /// Goes on, and claims to know the password without a proof.
    Lie,
    /// Lets the client in without going on.
    Skip,
}

/// A server that does not know the password. Gives its port, and later the name of the method that
/// the client chose, and what it tied the login to.
fn impostor(params: &'static rcgen::SignatureAlgorithm, then: Then) -> (u16, Login) {
    let key = KeyPair::generate_for(params).unwrap();
    let certificate = CertificateParams::new(vec!["localhost".into()]).unwrap();
    let certificate = certificate.self_signed(&key).unwrap().der().clone();
    let shown = certificate.clone();
    let key = PrivateKeyDer::Pkcs8(key.serialize_der().into());
    let config = builder().with_no_client_auth().with_single_cert(vec![certificate], key).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let running = std::thread::spawn(move || {
        let (mut client, _) = listener.accept().unwrap();
        client.read_exact(&mut [0; 8]).unwrap();
        client.write_all(b"S").unwrap();
        let mut tls = StreamOwned::new(ServerConnection::new(config.into()).unwrap(), client);
        read_untagged(&mut tls);
        let offer = authentication(10, b"SCRAM-SHA-256-PLUS\0SCRAM-SHA-256\0\0");
        tls.write_all(&offer).unwrap();
        let (_, hello) = read_message(&mut tls);
        let end = hello.iter().position(|b| *b == 0).unwrap();
        let method = String::from_utf8(hello[..end].to_vec()).unwrap();
        let hello = String::from_utf8(hello[end + 5..].to_vec()).unwrap();
        let mut tied = String::new();
        if then == Then::Lie {
            // The nonce may end in the same letters.
            let nonce = hello.split_once("r=").unwrap().1;
            let challenge = format!("r={nonce}abc,s=c2FsdA==,i=4096");
            tls.write_all(&authentication(11, challenge.as_bytes())).unwrap();
            let (_, proof) = read_message(&mut tls);
            let proof = String::from_utf8(proof).unwrap();
            tied = proof.split(',').next().unwrap()["c=".len()..].to_string();
            let claim = format!("v={}", base64(&[7; 32]));
            tls.write_all(&authentication(12, claim.as_bytes())).unwrap();
        }
        let version = message(b'S', b"server_version\x0017.0\0");
        let welcome = [authentication(0, b""), version, message(b'Z', b"I")].concat();
        let _ = tls.write_all(&welcome).and_then(|()| tls.flush());
        // Whatever it asks next is never answered.
        let mut next = [0];
        let trusted = tls.read(&mut next).unwrap_or(0) > 0 && next[0] != b'X';
        let _ = tls.sock.shutdown(Shutdown::Both);
        (method, tied, trusted)
    });
    (port, Login { running, certificate: shown })
}

struct Login {
    /// The method, what the login was tied to, and whether the client went on after it.
    running: std::thread::JoinHandle<(String, String, bool)>,
    certificate: CertificateDer<'static>,
}

fn log_in(port: u16, binding: &str) -> Error {
    let url =
        format!("postgres://u:secret@localhost:{port}/d?sslmode=require&channel_binding={binding}");
    connector(Role::Source, &json!({ "url": url })).call(Request::Check).unwrap_err()
}

/// The login is tied to the certificate by a hash that depends on how that was signed (RFC 5929),
/// and a server has to prove that it knows the password as well.
#[test]
fn an_impostor_is_not_believed() {
    use aws_lc_rs::digest::{digest, SHA256, SHA384, SHA512};
    for (params, hash) in [
        (&rcgen::PKCS_ECDSA_P256_SHA256, &SHA256),
        (&rcgen::PKCS_ECDSA_P384_SHA384, &SHA384),
        (&rcgen::PKCS_ECDSA_P521_SHA512, &SHA512),
        (&rcgen::PKCS_RSA_SHA256, &SHA256),
        (&rcgen::PKCS_RSA_SHA384, &SHA384),
        (&rcgen::PKCS_RSA_SHA512, &SHA512),
    ] {
        let (port, login) = impostor(params, Then::Lie);
        let e = log_in(port, "require");
        assert_eq!(e.class, ErrorClass::Config, "{e}");
        assert!(e.message.contains("could not log in"), "{e}");
        let (method, tied, trusted) = login.running.join().unwrap();
        let hash = digest(hash, &login.certificate);
        let expected = [&b"p=tls-server-end-point,,"[..], hash.as_ref()].concat();
        assert_eq!((&*method, tied), ("SCRAM-SHA-256-PLUS", base64(&expected)), "{params:?}");
        assert!(!trusted);
    }
    // This signature names no hash, so there is nothing to tie the login to.
    let (port, login) = impostor(&rcgen::PKCS_ED25519, Then::Lie);
    log_in(port, "prefer");
    let (method, tied, trusted) = login.running.join().unwrap();
    assert_eq!((&*method, tied, trusted), ("SCRAM-SHA-256", base64(b"n,,"), false));
}

/// A login that never ended was not tied to anything.
#[test]
fn a_login_that_is_cut_short_does_not_count_as_bound() {
    let (port, login) = impostor(&rcgen::PKCS_ECDSA_P256_SHA256, Then::Skip);
    let e = log_in(port, "require");
    let (method, _, trusted) = login.running.join().unwrap();
    assert_eq!(method, "SCRAM-SHA-256-PLUS");
    assert!(!trusted && e.message.contains("channel_binding=require"), "{e}");
}
