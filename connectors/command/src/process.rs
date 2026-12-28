//! Running the declared program, and stopping it again.
//!
//! The program gets its own process group, so stopping it stops anything it started. Its
//! diagnostic streams are drained into a bounded tail while it runs: a program that fills a pipe
//! nobody reads would otherwise hang until the timeout, and its last words are what a failure
//! needs to show. Nothing here logs arguments or environment values, which may hold secrets.

use crate::config::Program;
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use nix::sys::signal::{killpg, Signal};
use nix::unistd::Pid;
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How much of a diagnostic stream is kept: the last 64KiB.
const TAIL: usize = 64 << 10;
/// Between asking a program to stop and making it.
const GRACE: Duration = Duration::from_secs(2);

/// The last bytes of a stream, however much went past.
#[derive(Default)]
struct Tail(Mutex<Vec<u8>>);

impl Tail {
    fn push(&self, bytes: &[u8]) {
        let mut kept = self.0.lock().unwrap();
        kept.extend_from_slice(bytes);
        if kept.len() > TAIL {
            let excess = kept.len() - TAIL;
            kept.drain(..excess);
        }
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

/// What a finished program left behind.
pub struct Outcome {
    pub status: ExitStatus,
    /// The data stream, for a source. Empty for a sink, whose stdout is diagnostics.
    pub stdout: Vec<u8>,
    /// The tail of stderr, and for a sink of stdout too.
    pub diagnostics: String,
    pub timed_out: bool,
    pub cancelled: bool,
}

impl Outcome {
    pub fn succeeded(&self) -> bool {
        self.status.success() && !self.timed_out && !self.cancelled
    }

    /// Why it did not succeed, with the tail of what it said. Never contains row contents: the
    /// program wrote this itself.
    pub fn failure(&self, what: &str) -> Error {
        let why = if self.timed_out {
            format!("{what} did not finish in time and was stopped")
        } else if self.cancelled {
            return Error::cancelled();
        } else {
            match self.status.code() {
                Some(code) => format!("{what} exited with code {code}"),
                None => format!("{what} was stopped by a signal"),
            }
        };
        let tail = self.diagnostics.trim();
        match tail.is_empty() {
            true => Error::new(ErrorClass::Transient, why),
            false => Error::new(ErrorClass::Transient, format!("{why}; it said: {tail}")),
        }
    }
}

/// Checks the program can be run, without running it. `check` must have no side effects, and
/// running a command is all side effects.
pub fn check_program(program: &Program) -> Result<()> {
    if let Some(cwd) = &program.cwd {
        if !cwd.is_dir() {
            return Err(Error::config(format!(
                "cwd {} is not a folder the program can run in",
                cwd.display()
            )));
        }
    }
    let name = if program.shell { "sh" } else { &program.run[0] };
    if find_program(name, program).is_none() {
        return Err(Error::config(format!(
            "run names {name:?}, which is not an executable program that can be found"
        )));
    }
    Ok(())
}

fn executable(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
}

fn find_program(name: &str, program: &Program) -> Option<PathBuf> {
    let base = program.cwd.clone().unwrap_or_else(|| PathBuf::from("."));
    if name.contains('/') {
        let path = base.join(name);
        return executable(&path).then_some(path);
    }
    let path_var = program
        .env
        .iter()
        .find(|(key, _)| key == "PATH")
        .map(|(_, value)| value.clone())
        .or_else(|| std::env::var("PATH").ok())
        .unwrap_or_default();
    std::env::split_paths(&path_var).map(|dir| dir.join(name)).find(|path| executable(path))
}

/// Builds the command. `values` fill the placeholders and become `ELVER_*` variables; `extra`
/// holds variables only one role sets, such as where a source writes its new position.
fn build(program: &Program, values: &BTreeMap<&str, String>, extra: &[(&str, String)]) -> Command {
    let argv = program.argv(values);
    let mut command = if program.shell {
        let mut command = Command::new("sh");
        command.arg("-c").args(&argv);
        command
    } else {
        let mut command = Command::new(&argv[0]);
        command.args(&argv[1..]);
        command
    };
    if let Some(cwd) = &program.cwd {
        command.current_dir(cwd);
    }
    for (name, value) in &program.env {
        command.env(name, value);
    }
    for (name, value) in values {
        command.env(format!("ELVER_{}", name.to_uppercase()), value);
    }
    for (name, value) in extra {
        command.env(name, value);
    }
    // A sink program that applies atomically can abandon if this process died first, rather
    // than apply rows nobody will record a receipt for.
    command.env("ELVER_CONNECTOR_PID", std::process::id().to_string());
    // Its own group, so the whole tree can be stopped. Without this a shell's children would
    // outlive the load that started them.
    command.process_group(0);
    command
}

fn stop(child: &Child, signal: Signal) {
    if let Ok(pid) = i32::try_from(child.id()) {
        let _ = killpg(Pid::from_raw(pid), signal);
    }
}

/// Drains a diagnostic stream into its tail, so the program never blocks writing to it.
fn drain(mut stream: impl Read + Send + 'static, tail: Arc<Tail>) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let mut buf = [0u8; 8192];
        loop {
            match stream.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => tail.push(&buf[..n]),
            }
        }
    })
}

/// Waits for the program, stopping it when the timeout passes or the load is cancelled.
fn wait(child: &mut Child, program: &Program, cancel: &Cancel) -> Result<(ExitStatus, bool, bool)> {
    let deadline =
        (program.timeout > 0).then(|| Instant::now() + Duration::from_secs(program.timeout));
    let mut stopping: Option<(Instant, bool, bool)> = None;
    loop {
        if let Some(status) = child.try_wait()? {
            let (timed_out, cancelled) = stopping.map_or((false, false), |(_, t, c)| (t, c));
            return Ok((status, timed_out, cancelled));
        }
        let now = Instant::now();
        match &stopping {
            None if cancel.is_set() || deadline.is_some_and(|d| now >= d) => {
                stop(child, Signal::SIGTERM);
                stopping = Some((now, deadline.is_some_and(|d| now >= d), cancel.is_set()));
            }
            Some((since, _, _)) if now.duration_since(*since) >= GRACE => {
                stop(child, Signal::SIGKILL);
                // Killed, so this cannot wait long; it also reaps the child.
                let status = child.wait()?;
                let (_, timed_out, cancelled) = stopping.unwrap();
                return Ok((status, timed_out, cancelled));
            }
            _ => {}
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn spawn(command: &mut Command, program: &Program) -> Result<Child> {
    command.spawn().map_err(|e| {
        let name = if program.shell { "sh" } else { &program.run[0] };
        Error::config(format!("run names {name:?}, which could not be started: {e}"))
    })
}

/// Runs a source command: stdin closed, stdout is the data, stderr is diagnostics. The whole
/// output is held in memory, as the parsed rows are anyway.
pub fn run_source(
    program: &Program,
    values: &BTreeMap<&str, String>,
    extra: &[(&str, String)],
    cancel: &Cancel,
) -> Result<Outcome> {
    let mut command = build(program, values, extra);
    command.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = spawn(&mut command, program)?;
    let tail = Arc::new(Tail::default());
    let stderr = drain(child.stderr.take().expect("stderr is piped"), tail.clone());
    let mut stdout_pipe = child.stdout.take().expect("stdout is piped");
    let reading = std::thread::spawn(move || {
        let mut out = Vec::new();
        let _ = stdout_pipe.read_to_end(&mut out);
        out
    });
    // Cancellation may arrive while this thread is waiting; the hook stops the program at once
    // rather than at the next poll.
    let pid = child.id();
    let _hook = cancel.on_cancel(move || {
        if let Ok(pid) = i32::try_from(pid) {
            let _ = killpg(Pid::from_raw(pid), Signal::SIGTERM);
        }
    });
    let (status, timed_out, cancelled) = wait(&mut child, program, cancel)?;
    let stdout = reading.join().unwrap_or_default();
    let _ = stderr.join();
    Ok(Outcome { status, stdout, diagnostics: tail.text(), timed_out, cancelled })
}

/// Runs a sink command: `feed` writes the rows to its stdin, and both stdout and stderr are
/// diagnostics. Exit code 0 after stdin closes is the acknowledgement that the rows were taken.
pub fn run_sink(
    program: &Program,
    values: &BTreeMap<&str, String>,
    extra: &[(&str, String)],
    cancel: &Cancel,
    feed: impl FnOnce(&mut dyn Write) -> Result<()> + Send + 'static,
) -> Result<Outcome> {
    let mut command = build(program, values, extra);
    command.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = spawn(&mut command, program)?;
    let tail = Arc::new(Tail::default());
    let stdout = drain(child.stdout.take().expect("stdout is piped"), tail.clone());
    let stderr = drain(child.stderr.take().expect("stderr is piped"), tail.clone());
    let mut stdin = child.stdin.take().expect("stdin is piped");
    let writing = std::thread::spawn(move || {
        let fed = feed(&mut stdin);
        // Closing stdin is how the program knows the rows are complete.
        drop(stdin);
        fed
    });
    let pid = child.id();
    let _hook = cancel.on_cancel(move || {
        if let Ok(pid) = i32::try_from(pid) {
            let _ = killpg(Pid::from_raw(pid), Signal::SIGTERM);
        }
    });
    let (status, timed_out, cancelled) = wait(&mut child, program, cancel)?;
    let fed = writing.join().unwrap_or_else(|_| Err(Error::fatal("writing to the command")));
    let _ = stdout.join();
    let _ = stderr.join();
    let outcome =
        Outcome { status, stdout: vec![], diagnostics: tail.text(), timed_out, cancelled };
    // A broken pipe here usually means the program stopped reading and then failed; its own
    // failure says more than ours. Only report the write error if the program claims success.
    if outcome.succeeded() {
        fed?;
    }
    Ok(outcome)
}
