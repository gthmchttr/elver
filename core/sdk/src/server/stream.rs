//! A blocking connection to a server, plain or encrypted.

use super::{tls, Server, System, Tls};
use crate::protocol::{Error, ErrorClass, Result};
use crate::{cancel::HookGuard, Cancel};
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{ClientConnection, StreamOwned};
use socket2::{SockRef, TcpKeepalive};
use std::io::{ErrorKind, Read, Write};
use std::mem::MaybeUninit;
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

enum Socket {
    Tcp(TcpStream),
    Unix(UnixStream),
}

impl Socket {
    fn reference(&self) -> SockRef<'_> {
        match self {
            Self::Tcp(s) => SockRef::from(s),
            Self::Unix(s) => SockRef::from(s),
        }
    }
    fn try_clone(&self) -> std::io::Result<Self> {
        Ok(match self {
            Self::Tcp(s) => Self::Tcp(s.try_clone()?),
            Self::Unix(s) => Self::Unix(s.try_clone()?),
        })
    }
    fn close(&self) {
        let _ = self.reference().shutdown(Shutdown::Both);
    }
    /// Something has arrived that was not read yet, or the connection has ended.
    fn ready(&self) -> bool {
        let mut byte = [MaybeUninit::uninit()];
        match self.reference().recv_with_flags(&mut byte, peek_flags()) {
            Ok(_) => true,
            Err(e) => !matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted),
        }
    }
}

/// Look, but neither take nor wait. The numbers are the same on Linux and macOS for `MSG_PEEK`, and
/// differ for `MSG_DONTWAIT`.
fn peek_flags() -> i32 {
    const PEEK: i32 = 2;
    const DONTWAIT: i32 = if cfg!(target_os = "linux") { 0x40 } else { 0x80 };
    PEEK | DONTWAIT
}

impl Read for Socket {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Tcp(s) => s.read(buf),
            Self::Unix(s) => s.read(buf),
        }
    }
}

impl Write for Socket {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Tcp(s) => s.write(buf),
            Self::Unix(s) => s.write(buf),
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

enum Kind {
    Plain(Socket),
    Tls(Box<StreamOwned<ClientConnection, Socket>>),
}

pub struct Stream(Kind);

/// Whatever can be read and written.
pub trait Duplex: Read + Write {}
impl<T: Read + Write> Duplex for T {}

/// Puts what is said until both sides have a key into packets of the system's own.
pub type Wrap = for<'a> fn(&'a mut dyn Duplex) -> Box<dyn Duplex + 'a>;

impl Server {
    /// Opens a socket. A host that starts with `/` is one of this machine, at `local`. Reading
    /// fails after `connect_timeout` until [`Stream::set_read_timeout`] says otherwise.
    pub fn connect(&self, host: &(String, u16), local: &Path) -> Result<Stream> {
        let failed = |e| self.unreachable(host, e);
        let socket = if host.0.starts_with('/') {
            Socket::Unix(UnixStream::connect(local).map_err(failed)?)
        } else {
            let mut last = std::io::Error::new(ErrorKind::NotFound, "the name has no address");
            let mut found = None;
            for address in (host.0.as_str(), host.1).to_socket_addrs().map_err(failed)? {
                match TcpStream::connect_timeout(&address, self.connect_timeout) {
                    Ok(socket) => {
                        found = Some(socket);
                        break;
                    }
                    Err(e) => last = e,
                }
            }
            let socket = found.ok_or_else(|| failed(last))?;
            socket.set_nodelay(true).map_err(failed)?;
            let socket = Socket::Tcp(socket);
            // Notices a server or a network that has gone without saying so.
            let keepalive = TcpKeepalive::new()
                .with_time(Duration::from_secs(30))
                .with_interval(Duration::from_secs(10))
                .with_retries(3);
            socket.reference().set_tcp_keepalive(&keepalive).map_err(failed)?;
            #[cfg(target_os = "linux")]
            let timeout = Some(Duration::from_secs(60));
            #[cfg(target_os = "linux")]
            socket.reference().set_tcp_user_timeout(timeout).map_err(failed)?;
            socket
        };
        socket.reference().set_read_timeout(Some(self.connect_timeout)).map_err(failed)?;
        Ok(Stream(Kind::Plain(socket)))
    }

    /// Tries each host until `login` succeeds with one.
    pub fn first<T>(
        &self,
        cancel: &Cancel,
        mut login: impl FnMut(&(String, u16)) -> Result<T>,
    ) -> Result<T> {
        let mut problems: Vec<Error> = vec![];
        for host in &self.hosts {
            cancel.check()?;
            match login(host) {
                Ok(done) => return Ok(done),
                Err(e) => problems.push(e),
            }
        }
        // One that may pass says more than one that will not, if another host could still work.
        let transient = problems.iter().position(|e| e.class == ErrorClass::Transient);
        let class = transient.map_or(ErrorClass::Config, |_| ErrorClass::Transient);
        if problems.len() == 1 {
            return Err(problems.remove(0));
        }
        let all: Vec<_> = problems.into_iter().map(|e| e.message).collect();
        Err(Error::new(class, all.join("; ")))
    }

    /// For whatever goes wrong before a host has answered.
    pub fn unreachable(&self, (host, port): &(String, u16), e: std::io::Error) -> Error {
        let why = format!("cannot connect to {} at {host} port {port}: {e}", self.system);
        Error::new(ErrorClass::Transient, why)
    }

    /// Whether `sslmode` accepts a server that offers no encryption.
    pub fn without_tls(&self, host: &(String, u16)) -> Result<()> {
        if matches!(self.tls, Tls::Disable | Tls::Prefer) {
            return Ok(());
        }
        let why = format!("the server at {} does not offer TLS, which sslmode asks for", host.0);
        Err(Error::config(why))
    }
}

impl System {
    /// The error for a connection that broke while it was in use.
    pub fn lost(&self, e: std::io::Error) -> Error {
        let why = match e.kind() {
            ErrorKind::UnexpectedEof => "the server closed the connection".to_string(),
            ErrorKind::WouldBlock | ErrorKind::TimedOut => "the server does not answer".to_string(),
            _ => e.to_string(),
        };
        let why = format!("lost the connection to {}: {why}", self.name);
        Error::new(ErrorClass::Transient, why)
    }
}

impl Stream {
    /// Encrypts from here on, once both sides have agreed to. `protocol` is a name that some
    /// systems want to hear first.
    pub fn encrypt(
        self,
        server: &Server,
        host: &(String, u16),
        protocol: Option<&[u8]>,
    ) -> Result<Self> {
        let config = tls::config(server, protocol, false)?;
        self.shake_hands(server, host, config, |socket| Box::new(socket))
    }

    /// Like [`encrypt`](Self::encrypt), for systems whose protocol goes on until both have a key.
    ///
    /// Where `sslmode` has nobody check the certificate, it may be of the first version, which no
    /// signature can be checked with. SQL Server makes such a one for itself. So
    /// [`certificate`](Self::certificate) proves nothing here: do not bind a login to it.
    pub fn encrypt_within(self, server: &Server, host: &(String, u16), wrap: Wrap) -> Result<Self> {
        self.shake_hands(server, host, tls::config(server, None, true)?, wrap)
    }

    fn shake_hands(
        self,
        server: &Server,
        host: &(String, u16),
        config: rustls::ClientConfig,
        wrap: Wrap,
    ) -> Result<Self> {
        let Kind::Plain(socket) = self.0 else { return Err(Error::fatal("encrypted twice")) };
        let name = ServerName::try_from(host.0.trim_end_matches('.').to_string())
            .map_err(|_| Error::config(format!("{:?} is not a name that TLS can check", host.0)))?;
        let connection = ClientConnection::new(Arc::new(config), name)
            .map_err(|e| Error::config(format!("TLS cannot be set up: {e}")))?;
        let mut stream = StreamOwned::new(connection, socket);
        let mut wrapped = wrap(&mut stream.sock);
        while stream.conn.is_handshaking() {
            stream.conn.complete_io(&mut wrapped).map_err(|e| {
                let certificate = e.get_ref().and_then(|e| e.downcast_ref::<rustls::Error>());
                match certificate {
                    Some(e) => Error::config(format!(
                        "no trusted connection to {}: {e}. Set sslrootcert to the authority that \
                         signed the server's certificate, or choose another sslmode",
                        host.0
                    )),
                    None => server.unreachable(host, e),
                }
            })?;
        }
        drop(wrapped);
        Ok(Self(Kind::Tls(Box::new(stream))))
    }

    /// Goes on without encryption, if both sides have agreed that only the login needs it.
    pub fn decrypt(self) -> Self {
        match self.0 {
            Kind::Tls(s) => Self(Kind::Plain(s.sock)),
            plain => Self(plain),
        }
    }

    fn socket(&self) -> &Socket {
        match &self.0 {
            Kind::Plain(s) => s,
            Kind::Tls(s) => &s.sock,
        }
    }

    /// Not a socket of this machine.
    pub fn is_tcp(&self) -> bool {
        matches!(self.socket(), Socket::Tcp(_))
    }

    pub fn is_encrypted(&self) -> bool {
        matches!(self.0, Kind::Tls(_))
    }

    /// The server's own certificate.
    pub fn certificate(&self) -> Option<&CertificateDer<'static>> {
        match &self.0 {
            Kind::Plain(_) => None,
            Kind::Tls(s) => s.conn.peer_certificates()?.first(),
        }
    }

    pub fn set_read_timeout(&self, limit: Option<Duration>) -> std::io::Result<()> {
        self.socket().reference().set_read_timeout(limit)
    }

    pub fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match &mut self.0 {
            Kind::Plain(s) => s.read(buf),
            Kind::Tls(s) => s.read(buf),
        }
    }

    pub fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        match &mut self.0 {
            Kind::Plain(s) => s.write_all(buf),
            Kind::Tls(s) => {
                s.write_all(buf)?;
                s.flush()
            }
        }
    }

    /// Reading would give something at once.
    pub fn ready(&mut self) -> bool {
        match &mut self.0 {
            Kind::Plain(s) => s.ready(),
            // What arrived may be part of the TLS conversation only.
            Kind::Tls(s) => {
                let pending = |c: &mut ClientConnection| {
                    c.process_new_packets()
                        .map_or(true, |state| state.plaintext_bytes_to_read() > 0)
                };
                pending(&mut s.conn)
                    || (s.sock.ready()
                        && (s.conn.read_tls(&mut s.sock).is_err() || pending(&mut s.conn)))
            }
        }
    }

    /// Ends every blocked call on this connection, in any thread.
    pub fn close(&self) {
        self.socket().close();
    }

    /// Cuts the connection when cancelled, which ends whatever it is waiting for.
    pub fn cut_on(&self, cancel: &Cancel) -> std::io::Result<HookGuard> {
        let socket = self.socket().try_clone()?;
        Ok(cancel.on_cancel(move || socket.close()))
    }
}
