//! The user's stdin and stdout, for a connector that declared
//! [`Capabilities::stdin`](crate::protocol::Capabilities::stdin) or
//! [`Capabilities::stdout`](crate::protocol::Capabilities::stdout).
//!
//! The connector's own stdin and stdout carry the protocol, so the runner passes the
//! user's streams on extra inherited descriptors and names them in environment
//! variables. Opening `/dev/fd/<n>` gives this process its own descriptor for the same
//! pipe or file without any `unsafe` fd borrowing. For a regular file that is a fresh
//! open, so the offset the user's stream stood at is passed too and restored here;
//! appending is preserved the same way.
//!
//! In `check` mode the descriptor may be inspected (is it a terminal?) but must not be
//! read or written: `elver check` must not consume the data a later run needs.

use crate::protocol::{
    Error, Result, STDIN_FD_ENV, STDIN_OFFSET_ENV, STDIO_MODE_ENV, STDOUT_APPEND_ENV,
    STDOUT_FD_ENV, STDOUT_OFFSET_ENV,
};
use std::fs::{File, OpenOptions};
use std::io::{IsTerminal, Seek, SeekFrom};

/// Whether the user's stream may be used, or only looked at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Check,
    Data,
}

/// One of the user's streams, opened for this process.
#[derive(Debug)]
pub struct UserStream {
    pub file: File,
    pub mode: Mode,
}

impl UserStream {
    pub fn is_terminal(&self) -> bool {
        self.file.is_terminal()
    }
    /// Refuses in `check` mode, where reading or writing would take the user's data.
    pub fn data(&self, what: &str) -> Result<()> {
        match self.mode {
            Mode::Data => Ok(()),
            Mode::Check => Err(Error::config(format!(
                "{what} is only being checked, so it cannot be used yet; run the pipeline to use it"
            ))),
        }
    }
}

/// The mode the runner started this process in. Also set when the settings
/// replace the user's stream (see `Capabilities::user_stream_setting`), where no
/// descriptor is passed but `check` must still not touch the replacement.
pub fn mode() -> Mode {
    match std::env::var(STDIO_MODE_ENV).as_deref() {
        Ok("check") => Mode::Check,
        _ => Mode::Data,
    }
}

fn open(env: &str, offset_env: &str, write: bool, what: &str) -> Result<UserStream> {
    let missing = || {
        Error::config(format!(
            "no {what} was passed to this connector. It needs a runner that passes the \
             user's {what} on an extra descriptor; an older elver cannot do that"
        ))
    };
    let fd: u32 = std::env::var(env).ok().and_then(|v| v.parse().ok()).ok_or_else(missing)?;
    if fd <= 2 {
        return Err(missing());
    }
    let append = write && std::env::var(STDOUT_APPEND_ENV).as_deref() == Ok("1");
    let mut options = OpenOptions::new();
    options.read(!write).write(write).append(append);
    let mut file = options
        .open(format!("/dev/fd/{fd}"))
        .map_err(|e| Error::config(format!("cannot open the user's {what}: {e}")))?;
    // A pipe or terminal has no offset to restore, and seeking it would fail.
    if !append {
        if let Some(offset) = std::env::var(offset_env).ok().and_then(|v| v.parse::<u64>().ok()) {
            let _ = file.seek(SeekFrom::Start(offset));
        }
    }
    Ok(UserStream { file, mode: mode() })
}

/// The user's stdin. In data mode the runner has spooled it to a temporary file, so it
/// can be read again from the start and its length is known.
pub fn stdin() -> Result<UserStream> {
    open(STDIN_FD_ENV, STDIN_OFFSET_ENV, false, "stdin")
}

/// The user's stdout. Writing to it is the commit: see the connector's own rules for
/// staging first, because bytes once written cannot be taken back.
pub fn stdout() -> Result<UserStream> {
    open(STDOUT_FD_ENV, STDOUT_OFFSET_ENV, true, "stdout")
}
