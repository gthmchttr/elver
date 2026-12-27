//! What tiberius reads from and writes to. It has encryption of its own, but only for some of the
//! modes that `sslmode` has. So it is told that there is none, and what it says before the login
//! is changed on its way: the servers agree on encryption here, as with every other system.
//!
//! In this protocol the first message of each side says what it wants, both then make a key inside
//! packets of the same kind, and everything after that is encrypted, or only the login.

use elver_sdk::protocol::{Error, Result};
use elver_sdk::server::{Duplex, Server, Stream, Tls};
use futures_util::io::{AsyncRead, AsyncWrite};
use std::future::Future;
use std::io::{ErrorKind, Read, Write};
use std::pin::{pin, Pin};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

/// Bytes before the contents of a packet.
const HEADER: usize = 8;
/// The kind of packet that both sides start with.
const PRELOGIN: u8 = 0x12;
/// The answer to it.
const RESPONSE: u8 = 0x04;
/// How much a packet can hold before both agree on more.
const FIRST_PACKET: usize = 4096 - HEADER;
const BUFFER: usize = 64 << 10;

/// What the byte about encryption says.
const ONLY_LOGIN: u8 = 0;
const ON: u8 = 1;
const NONE: u8 = 2;
const REQUIRED: u8 = 3;

enum Stage {
    /// Nothing was sent yet.
    New,
    Login {
        only_login: bool,
    },
    Ready,
}

pub struct Wire {
    /// `None` after it failed to become encrypted.
    stream: Option<Stream>,
    server: Server,
    host: (String, u16),
    stage: Stage,
    /// What tiberius said since it last waited, until the login has gone.
    said: Vec<u8>,
    heard: Vec<u8>,
    /// How much of `heard` was read.
    at: usize,
    /// Why it failed, in more words than an I/O error has.
    problem: Option<Error>,
}

/// One end for tiberius, and one for whoever has to cut the connection.
#[derive(Clone)]
pub struct Shared(Arc<Mutex<Wire>>);

impl Shared {
    pub fn new(stream: Stream, server: &Server, host: &(String, u16)) -> Self {
        Self(Arc::new(Mutex::new(Wire {
            stream: Some(stream),
            server: server.clone(),
            host: host.clone(),
            stage: Stage::New,
            said: vec![],
            heard: vec![],
            at: 0,
            problem: None,
        })))
    }

    pub fn lock(&self) -> Result<MutexGuard<'_, Wire>> {
        self.0.lock().map_err(|_| Error::fatal("an earlier use of the connection failed badly"))
    }

    fn with<T>(&self, f: impl FnOnce(&mut Wire) -> std::io::Result<T>) -> Poll<std::io::Result<T>> {
        let broken = |_| std::io::Error::other("the connection failed badly");
        Poll::Ready(self.0.lock().map_err(broken).and_then(|mut wire| f(&mut wire)))
    }
}

impl Wire {
    pub fn stream(&mut self) -> std::io::Result<&mut Stream> {
        self.stream.as_mut().ok_or_else(|| ErrorKind::NotConnected.into())
    }

    pub fn take_problem(&mut self) -> Option<Error> {
        self.problem.take()
    }

    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.at == self.heard.len() {
            self.heard.resize(BUFFER, 0);
            self.at = 0;
            let mut heard = std::mem::take(&mut self.heard);
            let read = self.stream().and_then(|s| s.read(&mut heard));
            heard.truncate(*read.as_ref().unwrap_or(&0));
            self.heard = heard;
            read?;
        }
        let some = buf.len().min(self.heard.len() - self.at);
        buf[..some].copy_from_slice(&self.heard[self.at..self.at + some]);
        self.at += some;
        Ok(some)
    }

    fn write(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        match self.stage {
            Stage::Ready => self.stream()?.write_all(bytes),
            _ => {
                self.said.extend_from_slice(bytes);
                Ok(())
            }
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if self.said.is_empty() {
            return Ok(());
        }
        let said = std::mem::take(&mut self.said);
        match self.stage {
            Stage::New => {
                let done = self.agree(said);
                done.map_err(|e| {
                    let message = e.message.clone();
                    self.problem = Some(e);
                    std::io::Error::other(message)
                })
            }
            Stage::Login { only_login } => {
                self.stream()?.write_all(&said)?;
                if only_login {
                    self.stream = self.stream.take().map(Stream::decrypt);
                }
                self.stage = Stage::Ready;
                Ok(())
            }
            Stage::Ready => self.stream()?.write_all(&said),
        }
    }

    /// Sends the first message with what `sslmode` asks for, encrypts, and leaves an answer that
    /// says that there is no encryption.
    fn agree(&mut self, mut hello: Vec<u8>) -> Result<()> {
        let mut stream = self.stream.take().ok_or_else(|| Error::fatal("no connection"))?;
        let odd = || Error::config("the server does not answer as SQL Server does");
        let asked = if self.server.tls == Tls::Disable { ONLY_LOGIN } else { ON };
        *encryption(&mut hello).ok_or_else(|| Error::fatal("unknown first message"))? = asked;
        let failed = |e: std::io::Error| match e.kind() {
            ErrorKind::InvalidData => odd(),
            _ => self.server.unreachable(&self.host, e),
        };
        stream.write_all(&hello).map_err(failed)?;
        let mut answer = first_answer(&mut stream).map_err(failed)?;
        let level = encryption(&mut answer).ok_or_else(odd)?;
        let only_login = match std::mem::replace(level, NONE) {
            ONLY_LOGIN if asked == ONLY_LOGIN => true,
            ON | REQUIRED => false,
            NONE | ONLY_LOGIN => {
                self.server.without_tls(&self.host)?;
                return Err(Error::config(format!(
                    "the server at {} does not offer TLS, and without it anyone could read the \
                     password",
                    self.host.0
                )));
            }
            _ => return Err(odd()),
        };
        let stream = stream.encrypt_within(&self.server, &self.host, in_packets)?;
        (self.stream, self.heard, self.at) = (Some(stream), answer, 0);
        self.stage = Stage::Login { only_login };
        Ok(())
    }
}

/// The byte about encryption in a first message, which begins with a list of where to find what.
fn encryption(message: &mut [u8]) -> Option<&mut u8> {
    let content = message.get_mut(HEADER..)?;
    let mut at = 0;
    loop {
        let [kind, a, b, _, _] = *content.get(at..at + 5)?.first_chunk()?;
        match kind {
            1 => return content.get_mut(usize::from(u16::from_be_bytes([a, b]))),
            0xff => return None,
            _ => at += 5,
        }
    }
}

/// All packets of a message, as one.
fn first_answer(stream: &mut Stream) -> std::io::Result<Vec<u8>> {
    let mut answer = vec![];
    loop {
        let mut header = [0; HEADER];
        read_exact(stream, &mut header)?;
        let [kind, status, a, b, ..] = header;
        let length = usize::from(u16::from_be_bytes([a, b]));
        if kind != RESPONSE || length < HEADER || answer.len() > FIRST_PACKET {
            return Err(ErrorKind::InvalidData.into());
        }
        if answer.is_empty() {
            answer.extend_from_slice(&header);
        }
        let from = answer.len();
        answer.resize(from + length - HEADER, 0);
        read_exact(stream, &mut answer[from..])?;
        if status & 1 == 1 {
            let length = u16::try_from(answer.len()).map_err(|_| ErrorKind::InvalidData)?;
            answer[1] = 1;
            answer[2..4].copy_from_slice(&length.to_be_bytes());
            return Ok(answer);
        }
    }
}

fn read_exact(stream: &mut Stream, mut buf: &mut [u8]) -> std::io::Result<()> {
    while !buf.is_empty() {
        match stream.read(buf)? {
            0 => return Err(ErrorKind::UnexpectedEof.into()),
            some => buf = &mut buf[some..],
        }
    }
    Ok(())
}

/// Puts what TLS says into packets, and takes it out of them.
struct Packets<'a> {
    socket: &'a mut (dyn Duplex + 'a),
    said: Vec<u8>,
    /// What is left of the packet that is being read.
    left: usize,
}

fn in_packets<'a>(socket: &'a mut (dyn Duplex + 'a)) -> Box<dyn Duplex + 'a> {
    Box::new(Packets { socket, said: vec![], left: 0 })
}

impl Write for Packets<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.said.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        let said = std::mem::take(&mut self.said);
        let mut parts = said.chunks(FIRST_PACKET).peekable();
        while let Some(part) = parts.next() {
            let [a, b] = ((part.len() + HEADER) as u16).to_be_bytes();
            let last = u8::from(parts.peek().is_none());
            let packet = [&[PRELOGIN, last, a, b, 0, 0, 0, 0], part].concat();
            self.socket.write_all(&packet)?;
        }
        self.socket.flush()
    }
}

impl Read for Packets<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.flush()?;
        while self.left == 0 {
            let mut header = [0; HEADER];
            self.socket.read_exact(&mut header)?;
            let length = usize::from(u16::from_be_bytes([header[2], header[3]]));
            if header[0] != PRELOGIN || length < HEADER {
                return Err(ErrorKind::InvalidData.into());
            }
            self.left = length - HEADER;
        }
        let some = buf.len().min(self.left);
        let read = self.socket.read(&mut buf[..some])?;
        self.left -= read;
        Ok(read)
    }
}

impl AsyncRead for Shared {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<std::io::Result<usize>> {
        self.with(|wire| wire.read(buf))
    }
}

impl AsyncWrite for Shared {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.with(|wire| wire.write(bytes).map(|()| bytes.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        self.with(Wire::flush)
    }

    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        self.with(|wire| {
            wire.stream()?.close();
            Ok(())
        })
    }
}

/// Runs what tiberius does to its end. All its reading and writing blocks, so it never has to be
/// asked twice.
pub fn wait<T>(work: impl Future<Output = tiberius::Result<T>>) -> tiberius::Result<T> {
    match pin!(work).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(done) => done,
        Poll::Pending => Err(tiberius::error::Error::Protocol("it waits for nothing".into())),
    }
}
