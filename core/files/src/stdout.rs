//! Standard output or a program in place of a file: it gets everything at the commit, and nothing
//! before that.
//! Whoever is at the other end keeps no receipt, so there is nothing to look up afterwards.

use crate::out::Out;
use crate::settings::{End, Place};
use crate::sink::{Chunk, Format, Load, Stage};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::*;
use elver_sdk::{Cancel, StageWriter, Target};
use rustix::event::{poll, PollFd, PollFlags};
use std::fs::File;
use std::io::{ErrorKind, Seek, Write};
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex, PoisonError};

const BUFFER: usize = 1 << 18;
/// A pipe takes as much as this completely or not at all, on every system.
const WHOLE: usize = 512;

pub(crate) struct Once<F: Format> {
    pub end: End,
    pub place: Place,
    pub format: F,
    pub run_id: String,
    pub load: Mutex<Option<Staging<F>>>,
    pub cancel: Cancel,
}

/// A file without a name, which no crash can leave behind.
pub(crate) struct Staging<F: Format> {
    file: File,
    stage: Arc<Stage<F::Body>>,
}

impl<F: Format> Once<F> {
    fn name(&self) -> String {
        match &self.end {
            End::Stdout(_) => "standard output".into(),
            End::Program(run) => run.name(),
        }
    }

    fn staging<T>(&self, with: impl FnOnce(&Staging<F>) -> Result<T>) -> Result<T> {
        let load = self.load.lock().unwrap_or_else(PoisonError::into_inner);
        with(load.as_ref().ok_or_else(|| Error::fatal("no load was prepared"))?)
    }
}

impl<F: Format> Target for Once<F> {
    fn status(&self) -> Result<Vec<TargetStatus>> {
        Ok(vec![TargetStatus { at_most_once: true, ..TargetStatus::default() }])
    }

    fn lookup(&self, _: &str, _: u32) -> Result<Vec<Option<CommitReceipt>>> {
        Err(Error::fatal(format!("{} has no receipts", self.name())))
    }

    fn prepare(&self, streams: &[StreamLoad], schemas: &[SchemaRef]) -> Result<()> {
        let ([load], [lane]) = (streams, schemas) else {
            return Err(Error::fatal("one target, one load"));
        };
        if load.mode != WriteMode::Replace || load.chunks {
            return Err(Error::config(format!("{} only takes a whole load at once", self.name())));
        }
        let load = Load::new(&self.place, &self.name(), None, &[], load, lane)?;
        let file = tempfile::tempfile().map_err(|e| {
            let dir = std::env::temp_dir();
            Error::from(e).context(format!("preparing the output in {}", dir.display()))
        })?;
        let out = Out::Disk(file.try_clone()?);
        let part = load.part(&self.place, true, false);
        let stage = Stage::new(self.name(), out, &self.format, part)?;
        *self.load.lock().unwrap() = Some(Staging { file, stage });
        Ok(())
    }

    fn writer(&self, _: Slot, _: &Cancel) -> Result<Box<dyn StageWriter>> {
        self.staging(|s| Chunk::<F>::One(s.stage.clone()).writer())
    }

    fn commit(&self, spec: &CommitSpec) -> Result<Vec<CommitReceipt>> {
        let receipts = spec.receipts(&self.run_id);
        self.staging(|s| {
            Chunk::<F>::One(s.stage.clone()).check(receipts[0].rows)?;
            let size = s.stage.end(true)?;
            if s.file.metadata()?.len() != size {
                return Err(Error::fatal("refusing to commit: not everything was staged"));
            }
            match &self.end {
                End::Stdout(out) => copy(&s.file, size, out),
                End::Program(run) => {
                    let mut input = s.file.try_clone()?;
                    input.rewind()?;
                    run.feed(input, &self.cancel)
                }
            }
        })?;
        Ok(receipts)
    }

    fn abort(&self) {
        *self.load.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

/// Only ever writes at the end of `out`: a file may hold what others wrote before.
fn copy(from: &File, size: u64, out: &File) -> Result<()> {
    let mut buffer = vec![0; BUFFER];
    let mut done = 0;
    while done < size {
        let failed =
            |at: u64, e: std::io::Error| if at == 0 { nothing(e) } else { partly(e, at, size) };
        let want = buffer.len().min((size - done).try_into().unwrap_or(usize::MAX));
        from.read_exact_at(&mut buffer[..want], done).map_err(|e| failed(done, e))?;
        let mut left = &buffer[..want];
        while !left.is_empty() {
            // macOS reports a reader who leaves in the middle of a write as an error, and does not say
            // how much it had taken. So the first write is one that nobody can take a part of.
            let now = if done == 0 { left.len().min(WHOLE) } else { left.len() };
            match (&*out).write(&left[..now]) {
                Ok(0) => return Err(failed(done, ErrorKind::WriteZero.into())),
                Ok(n) => {
                    left = &left[n..];
                    done += n as u64;
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                // Whoever shares it may have set it to never wait.
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    let _ = poll(&mut [PollFd::new(out, PollFlags::OUT)], None);
                }
                Err(e) => return Err(failed(done, e)),
            }
        }
    }
    Ok(())
}

fn nothing(e: std::io::Error) -> Error {
    let why = match e.kind() {
        ErrorKind::BrokenPipe => "nobody reads standard output any more".into(),
        _ => format!("cannot write to standard output: {e}"),
    };
    // The next attempt would find the same, so this is not worth one.
    Error::fatal(format!("{why}; nothing was written"))
}

/// What the other end made of it, only the other end knows.
fn partly(e: std::io::Error, done: u64, size: u64) -> Error {
    let why = match e.kind() {
        ErrorKind::BrokenPipe => "whoever reads standard output stopped early".into(),
        _ => format!("cannot write to standard output: {e}"),
    };
    Error::new(
        ErrorClass::CommitUnknown,
        format!("{why}; at least {done} of {size} bytes were written"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::os::unix::net::UnixStream;

    #[test]
    fn a_slow_reader_gets_everything_even_if_writing_never_waits() {
        let mut from = tempfile::tempfile().unwrap();
        let data: Vec<u8> = (0..3_000_000u32).map(|i| (i % 251) as u8).collect();
        from.write_all(&data).unwrap();
        let (mut reader, writer) = UnixStream::pair().unwrap();
        writer.set_nonblocking(true).unwrap();
        let writer = File::from(std::os::fd::OwnedFd::from(writer));
        let all = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(50));
            let mut all = vec![];
            reader.read_to_end(&mut all).unwrap();
            all
        });
        copy(&from, data.len() as u64, &writer).unwrap();
        drop(writer);
        assert!(all.join().unwrap() == data);
    }

    #[test]
    fn only_a_failure_before_the_first_byte_promises_that_nothing_was_written() {
        let mut from = tempfile::tempfile().unwrap();
        from.write_all(&[7; 1000]).unwrap();
        // As if nobody had ever listened.
        let (reader, writer) = UnixStream::pair().unwrap();
        drop(reader);
        let writer = File::from(std::os::fd::OwnedFd::from(writer));
        let e = copy(&from, 1000, &writer).unwrap_err();
        assert!(e.class == ErrorClass::Fatal && e.message.ends_with("nothing was written"), "{e}");
        // More is expected than there is.
        let e = copy(&from, u64::from(u32::MAX), &tempfile::tempfile().unwrap()).unwrap_err();
        assert_eq!(e.class, ErrorClass::Fatal);
        let e = partly(ErrorKind::BrokenPipe.into(), 5, 9);
        assert!(e.class == ErrorClass::CommitUnknown && e.message.contains("5 of 9 bytes"), "{e}");
    }
}
