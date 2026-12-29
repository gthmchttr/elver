//! Encryption: which certificates are trusted in which mode, and what is sent to whom. A small
//! server in front of the test server speaks TLS with certificates that the test makes.

mod support;

use elver_sdk::protocol::*;
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig, ServerConnection, StreamOwned};
use serde_json::{json, Value};
use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{mpsc, Arc};
use std::time::Duration;
use support::*;

type Authority = CertifiedIssuer<'static, KeyPair>;

/// What a first message says about encryption.
const ONLY_LOGIN: u8 = 0;
const ON: u8 = 1;
const NONE: u8 = 2;
const REQUIRED: u8 = 3;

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
/// One message in one packet, or nothing.
fn packet(from: &mut impl Read) -> Vec<u8> {
    let mut packet = vec![0; 8];
    if from.read_exact(&mut packet).is_err() {
        return vec![];
    }
    let length = u16::from_be_bytes([packet[2], packet[3]]) as usize;
    packet.resize(length, 0);
    from.read_exact(&mut packet[8..]).map_or(vec![], |()| packet)
}

/// The byte about encryption, which the second entry of the list in front says how to find.
fn encryption(message: &mut [u8]) -> &mut u8 {
    let entry = (8..).step_by(5).find(|at| message[*at] == 1).unwrap();
    let at = u16::from_be_bytes([message[entry + 1], message[entry + 2]]) as usize;
    &mut message[8 + at]
}

/// While both sides make a key, what they say is in packets.
struct Socket {
    tcp: TcpStream,
    in_packets: bool,
    left: usize,
}

impl Read for Socket {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if !self.in_packets {
            return self.tcp.read(buf);
        }
        if self.left == 0 {
            let mut header = [0; 8];
            self.tcp.read_exact(&mut header)?;
            self.left = u16::from_be_bytes([header[2], header[3]]) as usize - 8;
        }
        let some = buf.len().min(self.left);
        let read = self.tcp.read(&mut buf[..some])?;
        self.left -= read;
        Ok(read)
    }
}

impl Write for Socket {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if !self.in_packets {
            return self.tcp.write(bytes);
        }
        for (i, part) in bytes.chunks(1000).enumerate() {
            let [a, b] = ((part.len() + 8) as u16).to_be_bytes();
            let last = u8::from((i + 1) * 1000 >= bytes.len());
            self.tcp.write_all(&[&[0x12, last, a, b, 0, 0, 0, 0], part].concat())?;
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.tcp.flush()
    }
}

type Tls = StreamOwned<ServerConnection, Socket>;

fn encrypt(client: TcpStream, config: Arc<ServerConfig>) -> Option<Tls> {
    let socket = Socket { tcp: client, in_packets: true, left: 0 };
    let mut tls = StreamOwned::new(ServerConnection::new(config).unwrap(), socket);
    while tls.conn.is_handshaking() {
        tls.conn.complete_io(&mut tls.sock).ok()?;
    }
    tls.sock.in_packets = false;
    Some(tls)
}

/// Takes everything over TLS and hands it on without.
fn serve(mut config: ServerConfig) -> u16 {
    // Those would come after both have a key, when nothing is in packets any more.
    config.send_tls13_tickets = 0;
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
                let mut hello = packet(&mut client);
                *encryption(&mut hello) = NONE;
                server.write_all(&hello).unwrap();
                let mut answer = packet(&mut server);
                *encryption(&mut answer) = REQUIRED;
                client.write_all(&answer).unwrap();
                if let Some(tls) = encrypt(client, config) {
                    forward(tls, server);
                }
            });
        }
    });
    port
}

fn forward(mut tls: Tls, mut server: TcpStream) {
    let mut buffer = [0; 16 << 10];
    let soon = Some(Duration::from_millis(1));
    tls.sock.tcp.set_read_timeout(soon).unwrap();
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

/// Says this about encryption, and tells everything that the client says after that.
fn curious(answer: u8) -> (u16, mpsc::Receiver<Vec<u8>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (send, heard) = mpsc::channel();
    std::thread::spawn(move || {
        let mut client = listener.accept().unwrap().0;
        packet(&mut client);
        // A version, and what was asked for.
        let list = [0, 0, 11, 0, 6, 1, 0, 17, 0, 1, 0xff];
        let content = [&list[..], &[16, 0, 0x10, 0xef, 0, 0, answer]].concat();
        let header = [4, 1, 0, 8 + content.len() as u8, 0, 0, 1, 0];
        client.write_all(&[&header[..], &content].concat()).unwrap();
        client.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        let mut said = vec![];
        let _ = client.read_to_end(&mut said);
        let _ = send.send(said);
    });
    (port, heard)
}

/// Whatever a server claims, or somebody in between: the password, which this protocol only
/// disguises, is never sent in a way that others could read.
#[test]
fn nobody_can_talk_the_client_out_of_encryption() {
    let password = "hunter2hunter2";
    // Each byte with its halves swapped, and 0xa5.
    let disguised: Vec<u8> = password
        .encode_utf16()
        .flat_map(u16::to_le_bytes)
        .map(|b| b.rotate_left(4) ^ 0xa5)
        .collect();
    for mode in ["disable", "prefer", "require", "verify-ca", "verify-full"] {
        for answer in [ONLY_LOGIN, ON, NONE, REQUIRED, 77] {
            let (port, heard) = curious(answer);
            let config = json!({
                "host": "127.0.0.1", "port": port, "user": "u", "password": password,
                "sslmode": mode, "connect_timeout": 3,
            });
            let e = connector(Role::Source, &config).call(Request::Check).unwrap_err();
            assert!(!e.message.contains(password), "{e}");
            let said = heard.recv().unwrap();
            assert!(!said.windows(8).any(|w| w == &disguised[..8]), "{mode} {answer}: {e}");
            let is_refused = answer == 77
                || answer == NONE
                || (answer, mode) != (0, "disable") && answer == ONLY_LOGIN;
            assert_eq!(said.is_empty(), is_refused, "{mode} {answer}: {e}");
            if answer == NONE {
                assert_eq!(e.class, ErrorClass::Config, "{e}");
                assert!(e.message.contains("does not offer TLS"), "{e}");
            }
        }
    }
}

/// The server's own TLS, with a certificate that it made itself.
#[test]
fn the_test_server_itself() {
    let db = Database::new();
    let check = |mode: &str| -> Result<Value> {
        let mut config = db.settings();
        config["sslmode"] = json!(mode);
        connector(Role::Source, &config).call(Request::Check).map(|_| json!(null))
    };
    for mode in ["disable", "prefer", "require"] {
        check(mode).unwrap_or_else(|e| panic!("{mode}: {e}"));
    }
    for mode in ["verify-ca", "verify-full"] {
        assert_eq!(check(mode).unwrap_err().class, ErrorClass::Config, "{mode}");
    }
}
