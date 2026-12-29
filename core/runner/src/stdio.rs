//! Standard input and output of this program, for a connector whose `path` is [`STDIO`]. Its own
//! are for the protocol, so it is sent the open file itself. That works for whatever the shell has
//! put there: a pipe, a socket, or a file that is added to.

use crate::process::{Connector, Patience};
use crate::{label, Failure, LaneDir, ALL};
use elver_config::{Pipeline, Stream};
use elver_protocol::*;
use rustix::event::{poll, PollFd, PollFlags, Timespec};
use rustix::fs::{fcntl_getfl, OFlags};
use rustix::net::{sendmsg, SendAncillaryBuffer, SendAncillaryMessage, SendFlags};
use serde_json::Value;
use std::fs::File;
use std::io::{ErrorKind, IoSlice, IsTerminal, Read, Seek, SeekFrom, Write};
use std::os::fd::AsFd;
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixListener;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

const BUFFER: usize = 1 << 20;

/// What a source may do with standard input. What was read of a pipe is gone for everyone else.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Input {
    /// Only see that it is there.
    Leave,
    /// Read it if it is still there afterwards, which only a file is.
    Look,
    Take,
}

/// Keeps what came in, as every retry reads it again.
#[derive(Default)]
pub struct Stdio(Mutex<Option<File>>);

/// Whether this stream uses it, given the settings of all and its own.
fn uses(all: &Value, own: &Value) -> bool {
    let path = |settings: &Value| settings.get("path").filter(|v| !v.is_null()).cloned();
    path(own).or_else(|| path(all)).is_some_and(|path| path == STDIO)
}

/// Whether the pipeline reads standard input, or writes standard output as a sink.
pub fn used(pipeline: &Pipeline, role: Role) -> bool {
    pipeline.streams.iter().any(|s| match role {
        Role::Source => uses(&pipeline.source.settings, &s.own.from),
        _ => uses(&pipeline.sink.settings, &s.own.to),
    })
}

/// What cannot be written to standard output, as far as the pipeline tells.
pub fn refusals<'a>(
    pipeline: &Pipeline,
    streams: impl IntoIterator<Item = &'a Stream>,
) -> Vec<Failure> {
    let there = |s: &&Stream| uses(&pipeline.sink.settings, &s.own.to);
    let there: Vec<_> = streams.into_iter().filter(there).collect();
    let mut problems = vec![];
    if there.len() > 1 {
        let names: Vec<_> = there.iter().take(5).map(|s| label(&s.source)).collect();
        let more = if there.len() > 5 { " and others" } else { "" };
        let e = Error::config(format!(
            "standard output takes one stream, but {}{more} would all go there",
            names.join(", ")
        ));
        let next = "list one stream, or give each a file with {stream} in `path`";
        problems.push(Failure::early(None, e).next(next));
    }
    for s in there {
        if s.write.is_some_and(|w| w != WriteMode::Replace) {
            let why = "nothing can be added to or changed in what went to standard output before; \
                       leave out `write`, and let the shell add to a file with >>";
            let name = (s.target.name != ALL).then(|| label(&s.target));
            problems.push(Failure::early(name.as_deref(), Error::config(why)));
        }
    }
    problems
}

impl Stdio {
    /// Gives a connector what its role needs, if the pipeline uses it. Comes before `Configure`.
    pub fn hand_over(
        &self,
        connector: &Connector,
        role: Role,
        pipeline: &Pipeline,
        input: Input,
        patience: &Patience,
    ) -> Result<()> {
        if !matches!(role, Role::Source | Role::Sink) || !used(pipeline, role) {
            return Ok(());
        }
        let done =
            if role == Role::Source { "read standard input" } else { "write to standard output" };
        if !connector.capabilities().stdio {
            // It would look for a file, or make one, of this name.
            return Err(connector.blame(Error::config(format!(
                "version {} of this connector cannot {done}, which is what `path: \"-\"` means. A \
                 newer one may; a file of this name is ./-",
                connector.info().version
            ))));
        }
        let file = match role {
            Role::Source => self.input(input, patience)?,
            _ => output()?,
        };
        send(connector, &file, patience)
    }

    fn input(&self, how: Input, patience: &Patience) -> Result<File> {
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(file) = &*kept {
            return Ok(file.try_clone()?);
        }
        let mut stdin = File::from(std::io::stdin().as_fd().try_clone_to_owned()?);
        if how == Input::Leave {
            return Ok(stdin);
        }
        if stdin.is_terminal() {
            return Err(Error::config(
                "standard input is a terminal, so there is nothing to read; send it something, as \
                 in `cat orders.csv | elver run load.yaml`",
            ));
        }
        let m = stdin.metadata()?;
        // Connectors read files from their beginning, so what follows another program is copied.
        // Files that the system makes up, as in /proc, say that they are empty.
        let ready = m.is_file() && m.len() > 0 && stdin.stream_position()? == 0;
        let file =
            match how {
                Input::Look if !ready => return Err(Error::config(
                    "what comes in on standard input can be read only once, and then a run after \
                     this would find nothing. Give it a file, as in \
                     `elver plan load.yaml < orders.csv`",
                )),
                _ if !ready => spool(stdin, patience)?,
                Input::Look => stdin,
                _ => {
                    // As if it had been read, for whoever reads on after this.
                    stdin.seek(SeekFrom::End(0))?;
                    stdin
                }
            };
        *kept = Some(file.try_clone()?);
        Ok(file)
    }
}

/// Copies all there is into a file without a name, which is gone with the last process using it.
fn spool(mut from: File, patience: &Patience) -> Result<File> {
    // Part of the input is used up by now, so trying again would lose it.
    let failed = |what: String| move |e: std::io::Error| Error::fatal(format!("{what}: {e}"));
    let dir = std::env::temp_dir();
    let full = format!(
        "cannot keep standard input in {}, which needs room for all of it (TMPDIR names another \
         folder)",
        dir.display()
    );
    let mut to = tempfile::tempfile_in(&dir).map_err(failed(full.clone()))?;
    let mut buffer = vec![0; BUFFER];
    loop {
        patience.wait(|time| arrived(&from, time))?;
        match from.read(&mut buffer) {
            Ok(0) if to.stream_position()? == 0 => {
                // Nobody means that by sending no rows, which still have a header in most formats.
                return Err(Error::fatal(
                    "standard input was empty: whatever should have sent rows has sent nothing",
                ));
            }
            Ok(0) => return Ok(to),
            Ok(n) => to.write_all(&buffer[..n]).map_err(failed(full.clone()))?,
            Err(e) if matches!(e.kind(), ErrorKind::Interrupted | ErrorKind::WouldBlock) => {}
            Err(e) => return Err(failed("cannot read standard input".into())(e)),
        }
    }
}

/// Whether there is something to read, or an error or an end to hear about.
fn arrived(file: &File, time: Duration) -> Option<()> {
    let mut waiting = [PollFd::new(file, PollFlags::IN)];
    let time = Timespec::try_from(time).ok();
    match poll(&mut waiting, time.as_ref()) {
        Ok(0) | Err(rustix::io::Errno::INTR) => None,
        _ => Some(()),
    }
}

fn output() -> Result<File> {
    let out = File::from(std::io::stdout().as_fd().try_clone_to_owned()?);
    // If the shell has closed it with `>&-`, Rust opens this in its place before `main`, for reading
    // and writing. A shell that is told `> /dev/null` opens it for writing only.
    let null = std::fs::metadata("/dev/null").is_ok_and(|null| {
        out.metadata()
            .is_ok_and(|m| (m.rdev(), m.ino(), m.dev()) == (null.rdev(), null.ino(), null.dev()))
    });
    let both = fcntl_getfl(&out).is_ok_and(|flags| flags & OFlags::RWMODE == OFlags::RDWR);
    if null && both {
        return Err(Error::config(
            "standard output is closed, so everything would be lost; send it to a program or a \
             file, or say `> /dev/null` if nobody needs it",
        ));
    }
    Ok(out)
}

fn send(connector: &Connector, file: &File, patience: &Patience) -> Result<()> {
    // Private to this user, so nobody else can take it.
    let dir = LaneDir::new()?;
    let path = dir.path().join("stdio");
    let listener = UnixListener::bind(&path)?;
    listener.set_nonblocking(true)?;
    let reply = connector.send(Request::Stdio { path })?;
    let socket = patience.wait(|_| match listener.accept() {
        Ok((socket, _)) => Some(Ok(socket)),
        // One that cannot come says why.
        Err(e) if e.kind() == ErrorKind::WouldBlock => {
            let refused = reply.wait_timeout(Duration::from_millis(1))?;
            Some(Err(refused.err().unwrap_or_else(|| Error::fatal("did not take a file"))))
        }
        Err(e) if e.kind() == ErrorKind::Interrupted => None,
        Err(e) => Some(Err(e.into())),
    })?;
    let socket = socket.map_err(|e| connector.blame(e))?;
    let files = [file.as_fd()];
    let mut space = [std::mem::MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut message = SendAncillaryBuffer::new(&mut space);
    message.push(SendAncillaryMessage::ScmRights(&files));
    sendmsg(&socket, &[IoSlice::new(&[0])], &mut message, SendFlags::empty())
        .map_err(std::io::Error::from)?;
    patience.wait(|t| reply.wait_timeout(t))?.map(drop).map_err(|e| connector.blame(e))
}
