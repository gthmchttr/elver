//! Standard input and output of this program, for a connector whose `path` is [`STDIO`]. Its own
//! are for the protocol, so it is sent the open file itself. That works for whatever the shell has
//! put there: a pipe, a socket, or a file that is added to.
//!
//! A source that [runs](RUN) a program gets a file for its output in the same way.

use crate::process::{Connector, Patience};
use crate::{label, Failure, LaneDir, ALL};
use elver_config::{Pipeline, Stream};
use elver_protocol::*;
use rustix::event::{poll, PollFd, PollFlags, Timespec};
use rustix::fs::{fcntl_getfl, OFlags};
use rustix::net::{sendmsg, SendAncillaryBuffer, SendAncillaryMessage, SendFlags};
use serde_json::Value;
use std::fs::{File, Permissions};
use std::io::{ErrorKind, IoSlice, IsTerminal, Read, Seek, SeekFrom, Write};
use std::os::fd::AsFd;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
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

/// Keeps what came in, or what a program printed, as every retry reads it again.
#[derive(Default)]
pub struct Stdio(Mutex<Option<File>>);

/// Where a stream comes from or goes to, if that is no path.
#[derive(PartialEq)]
enum End<'a> {
    Stdio,
    Program(&'a Value),
}

/// The end of a stream, given the settings of all and its own.
fn end<'a>(all: &'a Value, own: &'a Value) -> Option<End<'a>> {
    let set = |settings: &'a Value, name| settings.get(name).filter(|v| !v.is_null());
    [own, all].into_iter().find_map(|settings| {
        let path = || Some((set(settings, "path")? == STDIO).then_some(End::Stdio));
        set(settings, RUN).map(|run| Some(End::Program(run))).or_else(path)
    })?
}

fn ends(pipeline: &Pipeline, role: Role) -> impl Iterator<Item = End<'_>> {
    pipeline.streams.iter().filter_map(move |s| match role {
        Role::Source => end(&pipeline.source.settings, &s.own.from),
        _ => end(&pipeline.sink.settings, &s.own.to),
    })
}

/// Whether the pipeline reads standard input, or writes standard output as a sink.
pub fn used(pipeline: &Pipeline, role: Role) -> bool {
    ends(pipeline, role).any(|end| end == End::Stdio)
}

/// Whether the pipeline reads what a program prints, or has a program that takes the rows.
pub fn runs(pipeline: &Pipeline, role: Role) -> bool {
    ends(pipeline, role).any(|end| matches!(end, End::Program(_)))
}

/// What cannot be written to standard output or given to a program, as far as the pipeline tells.
pub fn refusals<'a>(
    pipeline: &Pipeline,
    streams: impl IntoIterator<Item = &'a Stream>,
) -> Vec<Failure> {
    let mut there: Vec<(End<'_>, Vec<&Stream>)> = vec![];
    for s in streams {
        let Some(end) = end(&pipeline.sink.settings, &s.own.to) else { continue };
        match there.iter_mut().find(|(other, _)| *other == end) {
            Some((_, streams)) => streams.push(s),
            None => there.push((end, vec![s])),
        }
    }
    let mut problems = vec![];
    for (end, streams) in there {
        let (what, change, next) = match end {
            End::Stdio => (
                "standard output",
                "went to standard output before; leave out `write`, and let the shell add to a \
                 file with >>",
                "list one stream, or give each a file with {stream} in `path`",
            ),
            End::Program(_) => (
                "a program",
                "a program got before; leave out `write`, and let the program add the rows",
                "list one stream, or give each its own `run`",
            ),
        };
        if streams.len() > 1 {
            let names: Vec<_> = streams.iter().take(5).map(|s| label(&s.source)).collect();
            let more = if streams.len() > 5 { " and others" } else { "" };
            let e = Error::config(format!(
                "{what} takes one stream, but {}{more} would all go there",
                names.join(", ")
            ));
            problems.push(Failure::early(None, e).next(next));
        }
        for s in streams {
            if s.write.is_some_and(|w| w != WriteMode::Replace) {
                let why = format!("nothing can be added to or changed in what {change}");
                let name = (s.target.name != ALL).then(|| label(&s.target));
                problems.push(Failure::early(name.as_deref(), Error::config(why)));
            }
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
        if !matches!(role, Role::Source | Role::Sink) {
            return Ok(());
        }
        let capabilities = connector.capabilities();
        // Any other connector refuses the setting itself.
        let runs = role == Role::Source
            && runs(pipeline, role)
            && capabilities.stdio
            && capabilities.source_settings.iter().any(|s| s.name == RUN);
        match (used(pipeline, role), runs) {
            (true, false) => {}
            (true, true) => {
                let why = "one stream comes from standard input and another from a program; load \
                           them with a pipeline for each";
                return Err(connector.blame(Error::config(why)));
            }
            (false, true) => return send(connector, &self.output_of_program()?, patience),
            (false, false) => return Ok(()),
        }
        let done =
            if role == Role::Source { "read standard input" } else { "write to standard output" };
        if !capabilities.stdio {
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

    /// The connector fills it once, see [`Request::Stdio`].
    fn output_of_program(&self) -> Result<File> {
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(file) = &*kept {
            return Ok(file.try_clone()?);
        }
        let dir = std::env::temp_dir();
        let file = tempfile::tempfile_in(&dir).map_err(|e| {
            Error::from(e).context(format!("keeping the output of a program in {}", dir.display()))
        })?;
        file.set_permissions(Permissions::from_mode(OUTPUT_NONE))?;
        *kept = Some(file.try_clone()?);
        Ok(file)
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
                 in `cat data.csv | elver run load.yaml`",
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
                     `elver plan load.yaml < data.csv`",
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

#[cfg(test)]
mod tests {
    use super::*;

    fn pipeline(to: &str, streams: &str) -> Pipeline {
        let from = "from: { csv: { path: in.csv } }";
        let text = format!("name: p\n{from}\nto: {{ csv: {{ {to} }} }}\nstreams: {streams}\n");
        Pipeline::parse(&text, "p", |_| None).unwrap()
    }

    #[test]
    fn a_stream_of_its_own_wins_and_only_one_goes_to_each_end() {
        let own = |a, b| format!("[a: {{ to: {{ {a} }} }}, b: {{ to: {{ {b} }} }}]");
        let (x, y, dash) = ("run: [x]", "run: [y]", "path: \"-\"");
        for (to, streams, (stdout, program), refused) in [
            ("path: out", "[a, b]".into(), (false, false), None),
            (dash, "[a]".into(), (true, false), None),
            (x, "[a]".into(), (false, true), None),
            (x, own("path: a.csv", "path: b.csv"), (false, false), None),
            ("path: out", own(x, y), (false, true), None),
            ("path: out", own(x, dash), (true, true), None),
            (x, own("run: [x]", y), (false, true), None),
            (
                dash,
                "[a, b]".into(),
                (true, false),
                Some("standard output takes one stream, but a, b"),
            ),
            (x, "[a, b]".into(), (false, true), Some("a program takes one stream, but a, b")),
            (x, "[a, b, c, d, e, f]".into(), (false, true), Some("a, b, c, d, e and others")),
            (dash, "[a: { write: append }]".into(), (true, false), Some("add to a file with >>")),
            (x, "[a: { write: append }]".into(), (false, true), Some("let the program add")),
        ] {
            let p = pipeline(to, &streams);
            let found = (used(&p, Role::Sink), runs(&p, Role::Sink));
            assert_eq!(found, (stdout, program), "{to}, {streams}");
            assert!(!used(&p, Role::Source) && !runs(&p, Role::Source));
            let problems: Vec<_> =
                refusals(&p, &p.streams).iter().map(Failure::to_string).collect();
            match refused {
                Some(why) => {
                    assert!(problems.join("").contains(why), "{to}, {streams}: {problems:?}")
                }
                None => assert!(problems.is_empty(), "{problems:?}"),
            }
        }
    }

    #[test]
    fn the_output_of_a_program_is_kept_for_the_next_attempt_and_for_nobody_else() {
        let stdio = Stdio::default();
        let mut first = stdio.output_of_program().unwrap();
        let mode = first.metadata().unwrap().permissions().mode();
        assert_eq!(mode & 0o777, OUTPUT_NONE);
        first.write_all(b"abc").unwrap();
        assert_eq!(stdio.output_of_program().unwrap().metadata().unwrap().len(), 3);
        assert_eq!(first.metadata().unwrap().nlink(), 0);
    }
}
