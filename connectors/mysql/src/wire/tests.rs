use super::*;
use serde_json::json;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread::JoinHandle;

#[test]
fn versions() {
    let read = |text| Version::read(text).unwrap();
    let maria = |a, b, c| Version { flavour: Flavour::MariaDb, number: (a, b, c) };
    assert_eq!(read("8.4.13"), Version { flavour: Flavour::MySql, number: (8, 4, 13) });
    assert_eq!(read("9.7.0-commercial").number, (9, 7, 0));
    assert_eq!(read("11.4.14-MariaDB-ubu2404"), maria(11, 4, 14));
    assert_eq!(read("5.5.5-10.11.9-MariaDB"), maria(10, 11, 9));
    assert_eq!(Version::read("new"), None);
    read("8.0.40").check().unwrap();
    maria(10, 11, 0).check().unwrap();
    let e = maria(10, 6, 9).check().unwrap_err();
    assert_eq!(e.message, "this server is MariaDB 10.6; 10.11 or newer is needed");
    read("5.7.44").check().unwrap_err();
}

#[test]
fn errors_name_columns_but_never_show_values() {
    for (code, message, expected) in [
        (
            1062,
            "Duplicate entry 'it' for key '1' for key 't.a'",
            "Duplicate entry '...' for key 't.a'",
        ),
        (
            1366,
            "Incorrect integer value: 'a' for b' for column 'c' at row 1",
            "Incorrect integer value: '...' for column 'c' at row 1",
        ),
        (1292, "Truncated incorrect DOUBLE value: 'x'", "Truncated incorrect DOUBLE value: '...'"),
        (1366, "Incorrect value: 'cut", "Incorrect value: '..."),
        (
            1690,
            "BIGINT value is out of range in '(5 + 1)'",
            "BIGINT value is out of range in '...'",
        ),
        (1406, "Data too long for column 'c' at row 1", "Data too long for column 'c' at row 1"),
    ] {
        assert_eq!(without_values(code, message), expected);
    }
}

#[test]
fn errors_have_a_class_and_a_number() {
    let packet = |code: u16, state: &str| {
        [&[0xff][..], &code.to_le_bytes(), b"#", state.as_bytes(), b"why"].concat()
    };
    for (number, state, class) in [
        (1045, "28000", ErrorClass::Config),
        (1213, "40001", ErrorClass::Transient),
        (1064, "42000", ErrorClass::Schema),
        (1406, "22001", ErrorClass::BadData),
        (9999, "08S01", ErrorClass::Transient),
        (9999, "HY000", ErrorClass::Fatal),
    ] {
        let e = server_error(&packet(number, state), "MySQL");
        assert_eq!((e.class, code(&e)), (class, number), "{e}");
    }
    assert_eq!(
        server_error(b"\xff\x10\x04Too many", "MySQL").message,
        "MySQL says: Too many [1040]"
    );
    assert_eq!(code(&Error::fatal("no number")), 0);
}

#[test]
fn what_is_no_answer_is_an_error_and_not_a_panic() {
    assert!(Greeting::read(b"").is_none());
    assert!(Greeting::read(b"\x0a8.4\0abc").is_none());
    assert!(Values(b"\xfc\x01").bytes().is_err());
    assert!(Values(b"\x05ab").bytes().is_err());
    assert_eq!(Values(b"\xfd\x01\x00\x00z").bytes().unwrap(), Some(&b"z"[..]));
    assert_eq!(Values(b"\xfb").bytes().unwrap(), None);
    assert!(done(b"\0").is_err());
}

// A server that does what no real one should.

const PASSWORD: &str = "hunter2-hunter2";
const OK: &[u8] = &[0, 0, 0, 2, 0, 0, 0];
const END: &[u8] = &[0xfe, 0, 0, 2, 0, 0, 0];
/// Everything but TLS.
const PLAIN: u32 = !can::TLS;

struct Fake {
    stream: TcpStream,
    sequence: u8,
    /// All that the client sent, and all that it was sent.
    heard: Vec<u8>,
    said: Vec<u8>,
}

impl Fake {
    fn raw(&mut self, bytes: &[u8]) {
        self.said.extend(bytes);
        // The client may have gone already.
        let _ = self.stream.write_all(bytes);
    }

    fn send(&mut self, message: &[u8]) {
        let mut rest = message;
        loop {
            let (now, after) = rest.split_at(rest.len().min(PACKET));
            let [a, b, c, _] = (now.len() as u32).to_le_bytes();
            self.raw(&[&[a, b, c, self.sequence], now].concat());
            self.sequence = self.sequence.wrapping_add(1);
            rest = after;
            if now.len() < PACKET {
                return;
            }
        }
    }

    /// One packet, or nothing if the client is gone.
    fn receive(&mut self) -> Vec<u8> {
        let mut head = [0; 4];
        if self.stream.read_exact(&mut head).is_err() {
            return vec![];
        }
        let mut body = vec![0; u32::from_le_bytes([head[0], head[1], head[2], 0]) as usize];
        if self.stream.read_exact(&mut body).is_err() {
            return vec![];
        }
        self.sequence = head[3].wrapping_add(1);
        self.heard.extend(&body);
        body
    }

    fn greet(&mut self, capabilities: u32, plugin: &str) {
        let [low, high] = [capabilities as u16, (capabilities >> 16) as u16];
        let greeting = [
            b"\x0a8.4.0\0\x01\0\0\0abcdefgh\0",
            &low.to_le_bytes()[..],
            &[45, 2, 0],
            &high.to_le_bytes(),
            &[21],
            &[0; 10],
            b"ijklmnopqrst\0",
            plugin.as_bytes(),
            &[0],
        ];
        self.send(&greeting.concat());
    }

    /// Answers a query with one row of texts.
    fn row(&mut self, values: &[&str]) {
        self.send(&[values.len() as u8]);
        for _ in values {
            self.send(&COLUMN);
        }
        let with_length = |v: &&str| [&[v.len() as u8], v.as_bytes()].concat();
        self.send(&values.iter().flat_map(with_length).collect::<Vec<_>>());
        self.send(END);
    }

    fn log_in(&mut self) {
        self.greet(PLAIN, "mysql_native_password");
        self.receive();
        self.send(OK);
        self.set_session();
    }

    fn set_session(&mut self) {
        self.receive();
        self.row(&["8.4.0", "1"]);
        self.receive();
        self.send(OK);
    }
}

/// Six empty names, and a column of type VAR_STRING.
const COLUMN: [u8; 19] = [0, 0, 0, 0, 0, 0, 12, 45, 0, 0, 0, 0, 0, 0xfd, 0, 0, 0, 0, 0];

/// Runs a server for one client.
fn fake<T: Send + 'static>(
    serve: impl FnOnce(&mut Fake) -> T + Send + 'static,
) -> (Settings, JoinHandle<(Fake, T)>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let url = format!("mysql://u:{PASSWORD}@127.0.0.1:{port}/?connect_timeout=5");
    let settings = Settings::new(&json!({ "url": url })).unwrap();
    let server = std::thread::spawn(move || {
        let stream = listener.accept().unwrap().0;
        stream.set_nodelay(true).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        let mut fake = Fake { stream, sequence: 0, heard: vec![], said: vec![] };
        let done = serve(&mut fake);
        let _ = fake.stream.shutdown(std::net::Shutdown::Both);
        (fake, done)
    });
    (settings, server)
}

fn open(settings: &Settings) -> Result<Connection> {
    Connection::open(settings, &Cancel::default())
}

fn heard(server: JoinHandle<(Fake, ())>) -> Vec<u8> {
    let heard = server.join().unwrap().0.heard;
    let has = |what: &[u8]| memchr::memmem::find(&heard, what).is_some();
    assert!(!has(PASSWORD.as_bytes()), "the password was sent");
    heard
}

#[test]
fn the_password_never_goes_over_a_connection_without_tls() {
    // The server wants all of the password. Elver would ask for the key with 2, and says 1 to leave.
    let whole = |fake: &mut Fake| {
        fake.greet(PLAIN, "caching_sha2_password");
        fake.receive();
        fake.send(&[1, 4]);
        fake.receive();
        fake.send(b"\x01not a key");
        fake.receive();
    };
    let (settings, server) = fake(whole);
    let e = open(&settings).err().unwrap();
    assert_eq!(e.class, ErrorClass::Config);
    assert!(e.message.contains("does not send without TLS"), "{e}");
    assert!(!heard(server).ends_with(&[2, 1]), "it asked for a key");

    let (mut settings, server) = fake(whole);
    settings.trust_public_key = true;
    let e = open(&settings).err().unwrap();
    assert!(e.message.contains("public key is unreadable"), "{e}");
    assert!(heard(server).ends_with(&[2, 1]));

    // The server wants it as it is, from the start or later.
    for first in ["mysql_clear_password", "mysql_native_password"] {
        let (settings, server) = fake(move |fake| {
            fake.greet(PLAIN, first);
            fake.receive();
            fake.send(b"\xfemysql_clear_password\0");
            fake.receive();
        });
        let e = open(&settings).err().unwrap();
        assert!(e.message.contains("in readable form"), "{e}");
        heard(server);
    }
    // Hashes that have been broken for decades.
    for switch in [&b"\xfe"[..], b"\xfemysql_old_password\0abcdefgh\0"] {
        let (settings, server) = fake(move |fake| {
            fake.greet(PLAIN, "mysql_native_password");
            fake.receive();
            fake.send(switch);
            fake.receive();
        });
        assert_eq!(open(&settings).err().unwrap().class, ErrorClass::Config);
        heard(server);
    }
}

#[test]
fn nobody_talks_elver_out_of_tls() {
    for mode in [Tls::Require, Tls::VerifyCa, Tls::VerifyFull] {
        let (mut settings, server) = fake(|fake| {
            fake.greet(PLAIN, "mysql_native_password");
            fake.receive();
        });
        settings.server.tls = mode;
        let e = open(&settings).err().unwrap();
        assert!(e.message.contains("does not offer TLS"), "{e}");
        assert_eq!(heard(server), b"", "it said something");
    }
    // It offers TLS, and then goes on without.
    for mode in [Tls::Prefer, Tls::Require] {
        let (mut settings, server) = fake(|fake| {
            fake.greet(!0, "mysql_native_password");
            assert_eq!(fake.receive().len(), 32);
            fake.send(OK);
            fake.set_session();
        });
        settings.server.tls = mode;
        assert!(open(&settings).is_err());
        heard(server);
    }
}

#[test]
fn no_file_of_the_machine_is_ever_sent() {
    const WANTED: &[u8] = b"\xfb/etc/passwd";
    let refused = |e: Error| assert!(e.message.contains("which it does not get"), "{e}");

    let (settings, server) = fake(|fake| {
        fake.greet(PLAIN, "mysql_native_password");
        fake.receive();
        fake.send(WANTED);
        assert_eq!(fake.receive(), b"");
    });
    refused(open(&settings).err().unwrap());
    heard(server);

    // As the answer to a query, to a prepared one, and after the end of a load.
    for step in 0..3 {
        let (settings, server) = fake(move |fake| {
            fake.log_in();
            if step == 1 {
                fake.receive();
                fake.send(&[0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
            }
            if step == 2 {
                fake.receive();
                fake.send(WANTED);
                assert_eq!(fake.receive(), b"mine");
            }
            fake.receive();
            fake.send(WANTED);
            assert_eq!(fake.receive(), b"", "it answered");
        });
        let mut db = open(&settings).unwrap();
        refused(match step {
            0 => db.query("SELECT 1", &[]).unwrap_err(),
            1 => db.start("SELECT 1").unwrap_err(),
            _ => {
                db.start_load("LOAD DATA LOCAL INFILE 'x' INTO TABLE t").unwrap();
                db.load(b"mine").unwrap();
                db.end_load().unwrap_err()
            }
        });
        assert!(db.is_lost());
        heard(server);
    }
}

#[test]
fn a_server_cannot_keep_elver_busy_forever() {
    let (settings, server) = fake(|fake| {
        fake.greet(PLAIN, "mysql_native_password");
        while !fake.receive().is_empty() {
            fake.send(b"\xfemysql_native_password\0abcdefghijklmnopqrst\0");
        }
    });
    open(&settings).err().unwrap();
    heard(server);

    // More columns than there can be, a packet that never comes, and a message without end.
    let (settings, server) = fake(|fake| {
        fake.log_in();
        fake.receive();
        fake.send(&[0xfe, 0, 0, 0, 0, 0, 0, 0, 1]);
    });
    let mut db = open(&settings).unwrap();
    assert_eq!(db.query("SELECT 1", &[]).unwrap_err().class, ErrorClass::Fatal);
    drop(db);
    heard(server);

    let (settings, server) = fake(|fake| {
        fake.log_in();
        fake.receive();
        fake.raw(&[0xff, 0xff, 0xff, 1, 1]);
    });
    let mut db = open(&settings).unwrap();
    let e = db.query("SELECT 1", &[]).unwrap_err();
    assert_eq!(e.class, ErrorClass::Transient, "{e}");
    assert!(db.input.len() < 20 << 20);
    drop(db);
    heard(server);

    let (settings, server) = fake(|fake| {
        fake.log_in();
        fake.receive();
        fake.send(&[1]);
        fake.send(&COLUMN);
        fake.send(&vec![1; LONGEST + PACKET]);
    });
    let mut db = open(&settings).unwrap();
    assert_eq!(db.query("SELECT 1", &[]).unwrap_err().class, ErrorClass::Fatal);
    assert!(db.is_lost());
    drop(db);
    heard(server);
}

#[test]
fn messages_may_need_several_packets() {
    // The second ends exactly with a packet, so that an empty one has to follow.
    for length in [(17 << 20) - 4, PACKET - 4, 2 * PACKET - 4] {
        let (settings, server) = fake(move |fake| {
            fake.log_in();
            let mut sent = 0;
            loop {
                let part = fake.receive().len();
                sent += part;
                if part < PACKET {
                    break;
                }
            }
            fake.heard.clear();
            fake.send(&[1]);
            fake.send(&COLUMN);
            let [a, b, c, _] = (length as u32).to_le_bytes();
            // Longer lengths do not fit into three bytes.
            let mut row = match length < PACKET {
                true => vec![0xfd, a, b, c],
                false => [&[0xfe][..], &(length as u64).to_le_bytes()].concat(),
            };
            row.resize(row.len() + length, b'x');
            fake.send(&row);
            fake.send(END);
            assert_eq!(sent, length + 1);
        });
        let mut db = open(&settings).unwrap();
        let rows = db.query(&"y".repeat(length), &[]).unwrap();
        assert_eq!(rows[0][0].as_ref().unwrap().len(), length);
        drop(db);
        heard(server);
    }
}

/// What a client does with a server that answers a few statements.
fn talk(settings: &Settings) -> Result<()> {
    let mut db = open(settings)?;
    db.query("SELECT 'a', 'b'", &[])?;
    let sent = db.start("SELECT 1")?;
    while let Some(row) = db.next()? {
        crate::raw::each(row, &sent, |_| Ok(true))?;
    }
    db.start_load("LOAD DATA")?;
    db.load(b"1\n")?;
    db.end_load().map(drop)
}

#[test]
fn whatever_the_server_sends_elver_ends_with_an_error_at_worst() {
    let (settings, server) = fake(|fake| {
        fake.log_in();
        fake.receive();
        fake.row(&["a", "b"]);
        fake.receive();
        fake.send(&[0, 1, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0]);
        fake.send(&COLUMN);
        fake.send(&COLUMN);
        fake.receive();
        fake.send(&[2]);
        fake.send(&COLUMN);
        let mut moment = COLUMN;
        moment[13] = 12;
        fake.send(&moment);
        fake.send(&[0, 0, 1, b'x', 11, 0xe8, 7, 2, 3, 1, 2, 3, 5, 0, 0, 0]);
        fake.send(&[0, 8, 1, b'x']);
        fake.send(END);
        fake.receive();
        fake.send(b"\xfbx");
        while !fake.receive().is_empty() {}
        fake.send(OK);
    });
    talk(&settings).unwrap();
    let said = server.join().unwrap().0.said;

    let replay = |bytes: Vec<u8>| {
        let (settings, server) = fake(move |fake| {
            fake.raw(&bytes);
            let _ = fake.stream.shutdown(std::net::Shutdown::Write);
            // Closing with something unread would throw away what is on its way.
            let _ = std::io::copy(&mut fake.stream, &mut std::io::sink());
        });
        let done = std::panic::catch_unwind(|| talk(&settings));
        server.join().unwrap();
        done
    };
    for length in 0..said.len() {
        let done = replay(said[..length].to_vec());
        assert!(done.expect("a panic").is_err(), "cut after {length} bytes");
    }
    // The same mistakes in every run.
    let mut random = 42u64;
    let mut next = |below: usize| {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        (random % below as u64) as usize
    };
    for _ in 0..1000 {
        let mut bytes = said.clone();
        for _ in 0..=next(3) {
            let at = next(bytes.len());
            bytes[at] = [0, 1, 0x7f, 0xfb, 0xfc, 0xfe, 0xff, next(256) as u8][next(8)];
        }
        assert!(replay(bytes.clone()).is_ok(), "a panic for {bytes:?}");
    }
}

/// The nonces of `ed25519` and `parsec` are 32 random bytes, so one in 256 ends in a zero.
#[test]
fn only_the_zero_after_a_nonce_is_taken_off() {
    for (length, left) in [(21, 20), (20, 20), (32, 32)] {
        let mut nonce = vec![7; length];
        nonce[length - 1] = 0;
        unterminated(&mut nonce);
        assert_eq!(nonce.len(), left);
    }
}

// The binary log.

/// A file of the log, event by event.
fn events() -> Vec<Vec<u8>> {
    let file = include_bytes!("../../tests/logs/mysql.binlog");
    let (mut at, mut events) = (4, vec![]);
    while at < file.len() {
        let size = u32::from_le_bytes(file[at + 9..at + 13].try_into().unwrap()) as usize;
        events.push(file[at..at + size].to_vec());
        at += size;
    }
    events
}

/// Reads a log that a server sends as these messages. Says how many events came, and where the
/// log ends.
fn dump(messages: Vec<Vec<u8>>) -> Result<(usize, crate::binlog::Place)> {
    use crate::binlog::{Dump, From, Place};
    let (settings, server) = fake(move |fake| {
        fake.log_in();
        fake.receive();
        fake.send(OK);
        fake.receive();
        messages.iter().for_each(|m| fake.send(m));
    });
    let place = Place { file: "log.000001".into(), offset: 4 };
    let count = std::panic::catch_unwind(|| {
        let mut dump = Dump::open(&settings, From::Place(&place), &Cancel::default())?;
        let mut count = 0;
        while dump.next(&mut |_, _| {
            count += 1;
            Ok(())
        })? {}
        Ok((count, dump.place.clone()))
    });
    server.join().unwrap();
    count.expect("a panic")
}

#[test]
fn a_log_is_read_whole_or_not_at_all() {
    const DONE: &[u8] = &[0xfe, 0, 0, 0, 0];
    let messages = |events: &[Vec<u8>]| -> Vec<Vec<u8>> {
        let sent = events.iter().map(|e| [&[0][..], e].concat());
        sent.chain([DONE.to_vec()]).collect()
    };
    let events = events();
    let (count, place) = dump(messages(&events)).unwrap();
    assert!(count > events.len(), "{count} with those that were compressed");
    // The last event names the next file.
    assert_ne!(place.file, "log.000001");

    let without_last = messages(&events[..events.len() - 1]);
    let end = dump(without_last).unwrap().1.offset;
    assert_eq!(end, 4 + events[..events.len() - 1].iter().map(|e| e.len() as u64).sum::<u64>());

    // Any changed byte behind the first event is noticed by its checksum.
    for (i, event) in events.iter().enumerate().skip(1) {
        for at in [0, 4, 5, 9, 13, 17, 19, event.len() / 2, event.len() - 1] {
            let mut events = events.clone();
            events[i][at] ^= 0x41;
            assert!(dump(messages(&events)).is_err(), "event {i}, byte {at}");
        }
        let mut events = events.clone();
        events[i].truncate(event.len() - 1);
        assert!(dump(messages(&events)).is_err(), "event {i} is cut");
    }

    // The server goes away, says why it cannot go on, or lost changes itself.
    let cut = messages(&events)[..5].to_vec();
    assert_eq!(dump(cut).unwrap_err().class, ErrorClass::Transient);
    let gone = [vec![0xff], 1236u16.to_le_bytes().to_vec(), b"#HY000gone".to_vec()].concat();
    assert_eq!(dump(vec![gone]).unwrap_err().class, ErrorClass::PositionLost);
    let mut incident = [&[0; 4][..], &[26, 1, 0, 0, 0], &26u32.to_le_bytes(), &[0; 6]].concat();
    incident.extend([1, 0, 0]);
    let sum = crc32fast::hash(&incident);
    incident.extend(sum.to_le_bytes());
    let e = dump(messages(&[events[0].clone(), incident])).unwrap_err();
    assert_eq!(e.class, ErrorClass::PositionLost, "{e}");
}
