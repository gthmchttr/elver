//! A named pipe (FIFO) at a path, instead of the user's stdin or stdout.
//!
//! Opening a fifo blocks until a peer appears, so neither side here ever blocks
//! in `open`: the source opens non-blocking and polls, the sink retries a
//! non-blocking open. Both watch the cancel, so a peer that never comes does
//! not hang the run. A fifo the connector creates is left in place afterwards,
//! as one made with `mkfifo` would be: a long-running peer can open it again
//! for the next run, and removing it would race that.

use elver_sdk::{Cancel, Error, Result};
use std::fs::File;
use std::path::Path;

#[cfg(not(unix))]
mod imp {
    use super::*;

    fn refused() -> Error {
        Error::config(
            "path names a named pipe, which this platform does not have; use stdin or stdout",
        )
    }
    pub fn check(_path: &Path) -> Result<()> {
        Err(refused())
    }
    pub fn read_all(_path: &Path, _cancel: &Cancel) -> Result<Vec<u8>> {
        Err(refused())
    }
    pub fn open_writer(_path: &Path, _cancel: &Cancel) -> Result<File> {
        Err(refused())
    }
}

#[cfg(unix)]
mod imp {
    use super::*;
    use rustix::event::{poll, PollFd, PollFlags, Timespec};
    use rustix::fs::{mkfifoat, Mode, OFlags, CWD};
    use std::io::Read as _;
    use std::os::unix::fs::FileTypeExt as _;
    use std::time::Duration;

    /// How the path is named in messages.
    fn shown(path: &Path) -> String {
        format!("the named pipe {}", path.display())
    }

    /// Refuses a path that exists and is not a fifo. A missing path is fine:
    /// it is created when the pipe is used, never by `check`.
    pub fn check(path: &Path) -> Result<()> {
        match std::fs::metadata(path) {
            Ok(meta) if meta.file_type().is_fifo() => Ok(()),
            Ok(_) => Err(Error::config(format!(
                "{} exists and is not a named pipe. A regular file is the file \
                 connectors' work; remove it, or point path at a pipe made with mkfifo",
                path.display()
            ))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // The parent must be there for creation to stand a chance.
                if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                    if !parent.is_dir() {
                        return Err(Error::config(format!(
                            "cannot create {}: {} is not a folder",
                            shown(path),
                            parent.display()
                        )));
                    }
                }
                Ok(())
            }
            Err(e) => Err(Error::config(format!("cannot look at {}: {e}", shown(path)))),
        }
    }

    /// Makes the fifo if it is missing, owner-only subject to the umask, and
    /// refuses anything else standing at the path. Losing a creation race to
    /// another process is fine if what appeared is a fifo.
    fn ensure(path: &Path) -> Result<()> {
        check(path)?;
        if std::fs::metadata(path).is_ok() {
            return Ok(());
        }
        match mkfifoat(CWD, path, Mode::from_raw_mode(0o600)) {
            Ok(()) => Ok(()),
            Err(rustix::io::Errno::EXIST) => check(path),
            Err(e) => Err(Error::config(format!("cannot create {}: {e}", shown(path)))),
        }
    }

    fn wait(cancel: &Cancel) -> Result<()> {
        cancel.check()?;
        std::thread::sleep(Duration::from_millis(20));
        cancel.check()
    }

    /// Reads one writer session whole: waits for a writer, reads to its close.
    /// Polling tells the states apart without blocking in `open`: no writer yet
    /// is silence, a writer that closed is `HUP`, and data is `IN`.
    pub fn read_all(path: &Path, cancel: &Cancel) -> Result<Vec<u8>> {
        ensure(path)?;
        let mut file = rustix::fs::open(path, OFlags::RDONLY | OFlags::NONBLOCK, Mode::empty())
            .map(File::from)
            .map_err(|e| Error::fatal(format!("cannot open {}: {e}", shown(path))))?;
        let mut bytes = Vec::new();
        let mut buffer = vec![0u8; 64 * 1024];
        loop {
            cancel.check()?;
            let mut fds = [PollFd::new(&file, PollFlags::IN)];
            let timeout = Timespec { tv_sec: 0, tv_nsec: 20_000_000 };
            match poll(&mut fds, Some(&timeout)) {
                Ok(0) => continue,
                Ok(_) => {}
                Err(rustix::io::Errno::INTR) => continue,
                Err(e) => {
                    return Err(Error::fatal(format!("cannot wait for {}: {e}", shown(path))))
                }
            }
            let events = fds[0].revents();
            if events.contains(PollFlags::ERR) {
                return Err(Error::fatal(format!("reading {} failed", shown(path))));
            }
            if events.intersects(PollFlags::IN | PollFlags::HUP) {
                loop {
                    match file.read(&mut buffer) {
                        Ok(0) => return Ok(bytes),
                        Ok(n) => bytes.extend_from_slice(&buffer[..n]),
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(e) => {
                            return Err(Error::fatal(format!("cannot read {}: {e}", shown(path))))
                        }
                    }
                }
            }
        }
    }

    /// Opens the fifo for writing once a reader appears. A non-blocking writer
    /// open fails with `ENXIO` while no reader has it open, so retry until one
    /// does or the run is cancelled. The returned file is blocking: writes at
    /// commit behave as writes to stdout do, broken pipe included.
    pub fn open_writer(path: &Path, cancel: &Cancel) -> Result<File> {
        ensure(path)?;
        loop {
            cancel.check()?;
            match rustix::fs::open(path, OFlags::WRONLY | OFlags::NONBLOCK, Mode::empty()) {
                Ok(fd) => {
                    let file = File::from(fd);
                    let flags = rustix::fs::fcntl_getfl(&file)
                        .map_err(|e| Error::fatal(format!("cannot open {}: {e}", shown(path))))?;
                    rustix::fs::fcntl_setfl(&file, flags - OFlags::NONBLOCK)
                        .map_err(|e| Error::fatal(format!("cannot open {}: {e}", shown(path))))?;
                    return Ok(file);
                }
                Err(rustix::io::Errno::NXIO) => wait(cancel)?,
                Err(e) => return Err(Error::fatal(format!("cannot open {}: {e}", shown(path)))),
            }
        }
    }
}

pub use imp::{check, open_writer, read_all};
