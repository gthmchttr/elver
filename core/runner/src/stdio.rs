//! The user's stdin and stdout, passed to connectors that ask for them.
//!
//! A connector's own stdin and stdout carry the protocol, so the user's streams go on
//! extra inherited descriptors, named in environment variables (see
//! `elver_protocol::STDIN_FD_ENV`). Only a connector that declares the capability, and
//! only in the matching role, receives one; every other connector has the variables
//! removed from its environment.
//!
//! Stdin is spooled to an anonymous temporary file before the source starts. A pipe
//! cannot be read twice, but discovery, planning, previews and retries with fresh
//! connector processes all need the same bytes again. The spool is made once per
//! [`Stdio`] and shared by every attempt. In check mode nothing is spooled or read:
//! the source gets a descriptor it may only inspect, so `elver check` does not eat
//! the data.

use crate::process::Cancel;
use elver_protocol::*;
use std::fs::File;
use std::io::{IsTerminal, Read, Seek, SeekFrom, Write};
use std::os::unix::io::{AsFd, AsRawFd};
use std::process::Command;
use std::sync::{Arc, Mutex, PoisonError};

/// Whether a connector may use the user's stream, or only look at it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StdioUse {
    /// `elver check`: inspect, never read or write.
    Check,
    /// Plan, preview and run: stdin is spooled and may be read; stdout may be written
    /// at commit time.
    Data,
}

/// The user's streams, as one invocation of elver has them. Clones share the spool.
#[derive(Clone)]
pub struct Stdio {
    inner: Arc<Inner>,
}

struct Inner {
    stdin: std::result::Result<File, Error>,
    stdout: std::result::Result<File, Error>,
    spool: Mutex<Option<std::result::Result<Arc<File>, Error>>>,
}

impl Default for Stdio {
    fn default() -> Self {
        Self::real()
    }
}

impl Stdio {
    /// This process's stdin and stdout.
    pub fn real() -> Self {
        let dup = |fd: &dyn AsFd| {
            rustix::io::dup(fd.as_fd())
                .map(File::from)
                .map_err(|e| Error::fatal(format!("cannot duplicate a standard stream: {e}")))
        };
        Self::from_files(dup(&std::io::stdin()), dup(&std::io::stdout()))
    }

    /// Streams supplied by the caller, for embedding and tests. The files are used as
    /// they stand: stdin is read from its current offset, stdout written at its own.
    pub fn from_files(
        stdin: std::result::Result<File, Error>,
        stdout: std::result::Result<File, Error>,
    ) -> Self {
        Self { inner: Arc::new(Inner { stdin, stdout, spool: Mutex::default() }) }
    }

    /// Whether this role of a connector with these capabilities needs a descriptor.
    pub(crate) fn needed(caps: &Capabilities, role: Role) -> bool {
        match role {
            Role::Source => caps.stdin,
            Role::Sink => caps.stdout,
            // Bad rows must not be mixed into the data stream, and stdout cannot be
            // read back, so neither of these roles is given a descriptor. The
            // connector refuses with the reason.
            Role::Errors | Role::Saved => false,
        }
    }

    /// Removes the stdio variables, so nothing inherited from the user's environment
    /// can point a connector at a descriptor of its own choosing.
    pub(crate) fn clear(command: &mut Command) {
        for name in [
            STDIN_FD_ENV,
            STDOUT_FD_ENV,
            STDIO_MODE_ENV,
            STDIN_OFFSET_ENV,
            STDOUT_OFFSET_ENV,
            STDOUT_APPEND_ENV,
        ] {
            command.env_remove(name);
        }
    }

    /// Puts the descriptor this role asked for into `command`. The file behind it is
    /// kept in the returned guard until the connector has started; after that the
    /// child holds its own copy.
    pub(crate) fn prepare(
        &self,
        command: &mut Command,
        caps: &Capabilities,
        role: Role,
        mode: StdioUse,
        settings: Option<&serde_json::Value>,
        cancel: &Cancel,
    ) -> Result<Option<File>> {
        Self::clear(command);
        if !Self::needed(caps, role) {
            return Ok(None);
        }
        command.env(STDIO_MODE_ENV, if mode == StdioUse::Check { "check" } else { "data" });
        if settings.is_some_and(|s| caps.replaces_user_stream(s)) {
            // The settings name a replacement, such as a named pipe: no descriptor,
            // and stdin is not spooled or even looked at. The mode above still tells
            // the connector whether it may use the replacement.
            return Ok(None);
        }
        let (file, name, offset_name) = match role {
            Role::Source => {
                let file = match mode {
                    StdioUse::Check => self.stdin_file()?,
                    StdioUse::Data => (*self.spooled(cancel)?).try_clone()?,
                };
                (file, STDIN_FD_ENV, STDIN_OFFSET_ENV)
            }
            Role::Sink => (self.stdout_file()?, STDOUT_FD_ENV, STDOUT_OFFSET_ENV),
            Role::Errors | Role::Saved => unreachable!("needed() said no"),
        };
        // A fresh open of /dev/fd/<n> in the child starts at offset 0 for a regular
        // file, so say where the user's stream stood. Appending is a property of the
        // open file description the child will not share, so say that too.
        let mut offset = None;
        if let Ok(mut probe) = file.try_clone() {
            offset = probe.stream_position().ok();
        }
        if let Some(offset) = offset {
            command.env(offset_name, offset.to_string());
        }
        if role == Role::Sink {
            let flags = rustix::fs::fcntl_getfl(&file).unwrap_or(rustix::fs::OFlags::empty());
            if flags.contains(rustix::fs::OFlags::APPEND) {
                command.env(STDOUT_APPEND_ENV, "1");
            }
        }
        inherit(&file)?;
        command.env(name, file.as_raw_fd().to_string());
        Ok(Some(file))
    }

    fn stdin_file(&self) -> Result<File> {
        let file = self.inner.stdin.as_ref().map_err(Error::clone)?;
        Ok(file.try_clone()?)
    }

    fn stdout_file(&self) -> Result<File> {
        let file = self.inner.stdout.as_ref().map_err(Error::clone)?;
        Ok(file.try_clone()?)
    }

    /// Stdin, read to the end into an anonymous temporary file, once. Later calls
    /// return the same file, so a retry reads exactly what the first attempt read.
    fn spooled(&self, cancel: &Cancel) -> Result<Arc<File>> {
        let mut spool = self.inner.spool.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(done) = &*spool {
            return done.clone();
        }
        let made = self.spool_now(cancel);
        // A cancellation is not the input's fault: a later attempt may still read it,
        // though by then some of it may be gone, which the error already says.
        if made.as_ref().err().is_none_or(|e| e.class != ErrorClass::Cancelled) {
            *spool = Some(made.clone());
        }
        made
    }

    fn spool_now(&self, cancel: &Cancel) -> Result<Arc<File>> {
        let mut input = self.stdin_file()?;
        if input.is_terminal() {
            return Err(Error::config(
                "stdin is a terminal, so there is no data to load. Pipe or redirect it, \
                 as in `cat orders.csv | elver run import.yaml`",
            ));
        }
        let mut out = tempfile::tempfile()
            .map_err(|e| Error::fatal(format!("cannot make a temporary file for stdin: {e}")))?;
        let mut buffer = vec![0u8; 64 * 1024];
        loop {
            cancel.check()?;
            // Poll, so cancelling does not wait for a producer that may never write.
            let mut poll = [rustix::event::PollFd::new(&input, rustix::event::PollFlags::IN)];
            let timeout = rustix::event::Timespec { tv_sec: 0, tv_nsec: 20_000_000 };
            match rustix::event::poll(&mut poll, Some(&timeout)) {
                Ok(0) => continue,
                Ok(_) => {}
                Err(rustix::io::Errno::INTR) => continue,
                Err(e) => {
                    return Err(Error::fatal(format!("cannot wait for stdin: {e}")));
                }
            }
            match input.read(&mut buffer) {
                Ok(0) => break,
                Ok(n) => out.write_all(&buffer[..n]).map_err(|e| {
                    Error::fatal(format!(
                        "cannot spool stdin to a temporary file ({e}). The input is kept \
                         whole on disk so it can be read again; free some space and run again"
                    ))
                })?,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(Error::fatal(format!("cannot read stdin: {e}"))),
            }
        }
        out.seek(SeekFrom::Start(0))?;
        Ok(Arc::new(out))
    }
}

/// Lets the child inherit this descriptor. Duplicated descriptors are close-on-exec
/// by default in Rust, which is right for every other connector.
fn inherit(file: &File) -> Result<()> {
    let failed = |e| Error::fatal(format!("cannot pass a standard stream to a connector: {e}"));
    let flags = rustix::io::fcntl_getfd(file).map_err(failed)?;
    rustix::io::fcntl_setfd(file, flags - rustix::io::FdFlags::CLOEXEC).map_err(failed)?;
    Ok(())
}
