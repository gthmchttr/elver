//! A program in place of a file: what it prints is read, or it gets the rows as its input.
//!
//! It leads a process group of its own, which is ended with it on a failure. A second process of this
//! connector, the guard, does the same should this one be killed.

use elver_sdk::protocol::*;
use elver_sdk::Cancel;
use rustix::event::{poll, PollFd, PollFlags, Timespec};
use rustix::fs::{access, fcntl_getfl, fcntl_setfl, Access, OFlags};
use rustix::process::{
    kill_process_group, test_kill_process_group, waitid, Pid, Signal, WaitId, WaitIdOptions,
};
use serde_json::Value;
use std::fs::{File, Permissions};
use std::io::{BufRead, ErrorKind, Read, Write};
use std::os::fd::AsFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// Of the rows in messages.
pub(crate) const OUTPUT: &str = "the program's output";
const POLL: Duration = Duration::from_millis(20);
/// How long a program that is told to stop may take. The runner waits less than a second after a
/// cancel before it kills this connector.
const GRACE: Duration = Duration::from_secs(5);
const HURRY: Duration = Duration::from_millis(300);
/// How long the output may stay open without anything coming after the program has ended.
const LINGER: Duration = Duration::from_secs(5);
const BUFFER: usize = 1 << 16;
/// Kept of what the program says on standard error, and shown of that.
const TAIL: usize = 1 << 16;
const SHOWN: usize = 2000;
const GUARD: &str = "guard-program";

/// A program with its arguments, as the settings `run`, `env` and `timeout` say.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Run {
    program: Vec<String>,
    env: Vec<(String, String)>,
    timeout: Option<Duration>,
}

/// Neither arguments nor variables, which may be secret.
impl std::fmt::Debug for Run {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Run({})", self.program[0])
    }
}

/// How a program failed.
struct Fault {
    class: ErrorClass,
    why: String,
}

/// The settings, for the source and the sink alike.
pub(crate) fn settings(source: bool) -> Vec<Setting> {
    use SettingKind::*;
    let on = |name, kind, help| Setting::optional(name, kind, help);
    let run = if source {
        "a program to run in place of `path`, like [gh, api, /repos/x/y/issues]; what it prints is \
         read once it has succeeded"
    } else {
        "a program to run in place of `path`, like [./load.sh]; it gets all rows as its standard \
         input, once"
    };
    vec![
        on(RUN, List, run).replaces("path"),
        on("env", Json, "variables for the program of `run`, like {TOKEN: \"${TOKEN}\"}").secret(),
        on("timeout", Json, "how long the program of `run` may take, like 90s, 10m or 2h"),
    ]
}

fn scalar(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Number(_) | Value::Bool(_) => Some(value.to_string()),
        _ => None,
    }
    .filter(|text| !text.contains('\0'))
}

fn duration(value: &Value) -> Option<Duration> {
    let text = scalar(value)?;
    let digits = text.find(|c: char| !c.is_ascii_digit()).unwrap_or(text.len());
    let unit = match text[digits..].trim() {
        "" | "s" => 1,
        "m" => 60,
        "h" => 3600,
        _ => return None,
    };
    let seconds = text[..digits].parse::<u64>().ok()?.checked_mul(unit)?;
    // As far as a clock can count.
    (1..=1 << 32).contains(&seconds).then(|| Duration::from_secs(seconds))
}

impl Run {
    /// `None` if the settings name no program.
    pub(crate) fn parse(config: &Value) -> Result<Option<Self>> {
        let set = |name: &str| config.get(name).filter(|v| !v.is_null());
        let Some(run) = set(RUN) else {
            return match ["env", "timeout"].into_iter().find(|name| set(name).is_some()) {
                Some(name) => Err(Error::config(format!("{name} is only for a program in `run`"))),
                None => Ok(None),
            };
        };
        let shape = || Error::config("run must be a program and its arguments, like [./load.sh]");
        let program = run.as_array().ok_or_else(shape)?.iter().map(scalar);
        let program: Vec<_> = program.collect::<Option<_>>().ok_or_else(shape)?;
        if program.first().is_none_or(String::is_empty) {
            return Err(shape());
        }
        let shape = || Error::config("env must look like {NAME: value}");
        let mut env = vec![];
        if let Some(value) = set("env") {
            for (name, value) in value.as_object().ok_or_else(shape)? {
                if name.is_empty() || name.contains(['=', '\0']) {
                    return Err(shape());
                }
                env.push((name.clone(), scalar(value).ok_or_else(shape)?));
            }
        }
        let wrong = || Error::config("timeout must be a time like 90s, 10m or 2h");
        let timeout = set("timeout").map(|t| duration(t).ok_or_else(wrong)).transpose()?;
        Ok(Some(Self { program, env, timeout }))
    }

    pub(crate) fn name(&self) -> String {
        format!("the program {:?}", self.program[0])
    }

    /// Whether it is there, without running it.
    pub(crate) fn check(&self) -> Result<()> {
        let program = Path::new(&self.program[0]);
        let runs = |p: &Path| p.is_file() && access(p, Access::EXEC_OK).is_ok();
        if self.program[0].contains('/') {
            return match runs(program) {
                true => Ok(()),
                false => Err(Error::config(format!("{} cannot be started", self.name()))),
            };
        }
        let own = self.env.iter().find(|(name, _)| name == "PATH").map(|(_, v)| v.into());
        let folders = own.or_else(|| std::env::var_os("PATH")).unwrap_or_default();
        let folders: Vec<PathBuf> = std::env::split_paths(&folders).collect();
        if folders.iter().any(|f| runs(&f.join(program))) {
            return Ok(());
        }
        Err(Error::config(format!("{} is not in PATH", self.name())))
    }

    /// Fills `file` with what the program prints, unless an earlier attempt has. The mode of the
    /// file says which, as this process may not live to tell.
    pub(crate) fn output(&self, file: &File, cancel: &Cancel) -> Result<()> {
        let mode = || Ok::<_, Error>(file.metadata()?.permissions().mode() & 0o777);
        match mode()? {
            OUTPUT_WHOLE => return Ok(()),
            OUTPUT_NONE if file.metadata()?.len() == 0 => {}
            _ => {
                let why = "was stopped before it had finished, and is not run twice in one run";
                return Err(Error::fatal(format!("{} {why}", self.name())));
            }
        }
        file.set_permissions(Permissions::from_mode(OUTPUT_BEGUN))?;
        if mode()? != OUTPUT_BEGUN {
            return Err(Error::fatal(format!(
                "files in {} have no permissions; TMPDIR names another folder",
                std::env::temp_dir().display()
            )));
        }
        self.go(Stdio::null(), Some(file), cancel).map_err(|f| {
            let class = match f.class {
                ErrorClass::CommitUnknown => ErrorClass::Fatal,
                class => class,
            };
            Error::new(class, f.why)
        })?;
        if file.metadata()?.len() == 0 {
            return Err(Error::fatal(format!("{} succeeded but printed nothing", self.name())));
        }
        Ok(file.set_permissions(Permissions::from_mode(OUTPUT_WHOLE))?)
    }

    /// Runs the program with all of `file` as its input. Unless it could not be started, a failure
    /// says nothing about what it did.
    pub(crate) fn feed(&self, file: File, cancel: &Cancel) -> Result<()> {
        self.go(file.into(), None, cancel).map_err(|f| Error::new(f.class, f.why))
    }

    /// Without `out`, what the program prints is dropped.
    fn go(&self, input: Stdio, out: Option<&File>, cancel: &Cancel) -> Result<(), Fault> {
        let mut command = Command::new(&self.program[0]);
        command.args(&self.program[1..]).envs(self.env.iter().map(|(k, v)| (k, v)));
        command.process_group(0).stdin(input).stderr(Stdio::piped());
        command.stdout(if out.is_some() { Stdio::piped() } else { Stdio::null() });
        // Before the program, so that there is hardly a moment without it.
        let mut guard = Guard::start();
        let mut child = command.spawn().map_err(|e| Fault {
            class: ErrorClass::Fatal,
            why: format!("cannot start {}: {e}; nothing was done", self.name()),
        })?;
        let group = Pid::from_child(&child);
        guard.watch(group);
        let mut tail = Tail::default();
        let done = self.follow(&mut child, group, out, &mut tail, cancel);
        if done.is_err() {
            let _ = kill_process_group(group, Signal::KILL);
        }
        // Until here nobody else can have got its number.
        let status = child.wait();
        guard.end();
        let (class, why) = match (done, status) {
            (Ok(()), Ok(status)) if status.success() => return Ok(()),
            (Ok(()) | Err(None), Ok(status)) => {
                let how = match (status.code(), status.signal()) {
                    (Some(code), _) => format!("ended with exit code {code}"),
                    (_, Some(signal)) => format!("was ended by signal {signal}"),
                    _ => "ended in an unknown way".into(),
                };
                (ErrorClass::CommitUnknown, how)
            }
            (Ok(()) | Err(None), Err(e)) => (ErrorClass::CommitUnknown, format!("was lost: {e}")),
            (Err(Some(Fault { class, why })), _) => (class, why),
        };
        let said = tail.shown(&self.env, &self.program[1..]);
        let said = if said.is_empty() { said } else { format!(". It said:\n{said}") };
        Err(Fault { class, why: format!("{} {why}{said}", self.name()) })
    }

    /// Returns once the program has ended and all of its output is there. `Err(None)` if only its
    /// status says why it failed.
    fn follow(
        &self,
        child: &mut Child,
        group: Pid,
        out: Option<&File>,
        tail: &mut Tail,
        cancel: &Cancel,
    ) -> Result<(), Option<Fault>> {
        let lost = |e: std::io::Error| Fault {
            class: ErrorClass::CommitUnknown,
            why: format!("cannot be followed: {e}"),
        };
        let mut stdout = Pipe::new(child.stdout.take()).map_err(lost)?;
        let mut stderr = Pipe::new(child.stderr.take()).map_err(lost)?;
        let (began, mut heard) = (Instant::now(), Instant::now());
        // Why it is being stopped, and until when it may take.
        let mut stop: Option<(Fault, Instant)> = None;
        let mut hurried = false;
        loop {
            wait(&stdout, &stderr);
            // First, so that whatever the program has written is read below.
            let options = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
            let ended = match waitid(WaitId::Pid(group), options) {
                Ok(status) => status,
                Err(rustix::io::Errno::INTR) => None,
                Err(e) => return Err(Some(lost(e.into()))),
            };
            stderr.read(|bytes| {
                tail.add(bytes);
                Ok(())
            });
            let kept = stdout.read(|bytes| {
                heard = Instant::now();
                match out {
                    Some(mut out) if stop.is_none() => out.write_all(bytes),
                    _ => Ok(()),
                }
            });
            let now = Instant::now();
            if let Some((fault, mut until)) = stop.take() {
                if cancel.is_set() && !hurried {
                    (until, hurried) = (until.min(now + HURRY), true);
                }
                if ended.is_some() || now >= until {
                    return Err(Some(fault));
                }
                stop = Some((fault, until));
                continue;
            }
            let fault = |class, why: String| Some((Fault { class, why }, now + GRACE));
            if let Some(e) = kept {
                let why = format!(
                    "was stopped: cannot keep its output in {}, which needs room for all of it \
                     (TMPDIR names another folder): {e}",
                    std::env::temp_dir().display()
                );
                stop = fault(ErrorClass::Fatal, why);
            } else if let Some(status) = &ended {
                if status.exit_status() != Some(0) {
                    return Err(None);
                }
                if stdout.0.is_none() {
                    return Ok(());
                }
                if now - heard >= LINGER {
                    let why = "ended, but something it started still has its output open, so \
                               whether that is complete cannot be known";
                    return Err(Some(Fault { class: ErrorClass::Fatal, why: why.into() }));
                }
            }
            if stop.is_none() && cancel.is_set() {
                let class =
                    if out.is_some() { ErrorClass::Cancelled } else { ErrorClass::CommitUnknown };
                stop = fault(class, "was stopped, as the load was cancelled".into());
            } else if let Some(limit) = self.timeout.filter(|t| stop.is_none() && *t <= now - began)
            {
                let why = format!("was stopped, as it took longer than {} s", limit.as_secs());
                stop = fault(ErrorClass::CommitUnknown, why);
            }
            if stop.is_some() {
                let _ = kill_process_group(group, Signal::TERM);
            }
        }
    }
}

/// What a program writes to, until it is closed.
struct Pipe<R>(Option<R>);

impl<R: Read + AsFd> Pipe<R> {
    fn new(from: Option<R>) -> std::io::Result<Self> {
        if let Some(from) = &from {
            // Something the program has started may keep it open for ever.
            fcntl_setfl(from, fcntl_getfl(from)? | OFlags::NONBLOCK)?;
        }
        Ok(Self(from))
    }

    /// Takes what is there, but not without an end. Returns why `each` failed.
    fn read(
        &mut self,
        mut each: impl FnMut(&[u8]) -> std::io::Result<()>,
    ) -> Option<std::io::Error> {
        let mut buffer = [0; BUFFER];
        for _ in 0..64 {
            match self.0.as_mut()?.read(&mut buffer) {
                Ok(0) => self.0 = None,
                Ok(n) => {
                    if let Err(e) = each(&buffer[..n]) {
                        return Some(e);
                    }
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) => {
                    self.0 = None;
                    return Some(e);
                }
            }
        }
        None
    }
}

/// Until there is something to read, or it is time to look again.
fn wait(stdout: &Pipe<impl AsFd>, stderr: &Pipe<impl AsFd>) {
    let mut open = vec![];
    open.extend(stdout.0.as_ref().map(|f| PollFd::new(f, PollFlags::IN)));
    open.extend(stderr.0.as_ref().map(|f| PollFd::new(f, PollFlags::IN)));
    let time = Timespec::try_from(POLL).ok();
    let _ = poll(&mut open, time.as_ref());
}

/// The end of what a program says.
#[derive(Default)]
struct Tail(Vec<u8>);

impl Tail {
    fn add(&mut self, bytes: &[u8]) {
        self.0.extend_from_slice(bytes);
        if self.0.len() > 2 * TAIL {
            self.0.drain(..self.0.len() - TAIL);
        }
    }

    /// Secrets go first: one that is cut in two would not be found.
    fn shown(&self, env: &[(String, String)], arguments: &[String]) -> String {
        let mut secrets: Vec<&str> = vec![];
        for (_, value) in env {
            secrets.push(value);
            // A program may repeat one line of a key.
            secrets.extend(value.lines().map(str::trim));
        }
        // Arguments may be a login too, whole or after `--token=` or `Bearer `.
        for argument in arguments {
            secrets.push(argument);
            secrets.extend(argument.split_once('=').map(|(_, value)| value));
            secrets.extend(argument.split_once(' ').map(|(_, value)| value.trim()));
        }
        // Shorter ones are switches, like DEBUG=1.
        secrets.retain(|s| s.len() > 2 && !["true", "false"].contains(s));
        secrets.sort_by_key(|s| std::cmp::Reverse(s.len()));
        let text = String::from_utf8_lossy(&self.0).into_owned();
        let text = secrets.iter().fold(text, |text, secret| text.replace(secret, "***"));
        let text = text.trim();
        let start = text.ceil_char_boundary(text.len().saturating_sub(SHOWN));
        if start == 0 {
            return text.into();
        }
        // From the beginning of a line, if there is one.
        let text = &text[start..];
        format!("... {}", text.split_once('\n').map_or(text, |(_, rest)| rest))
    }
}

/// A process that outlives this one, only to end the program if this one is killed.
struct Guard(Option<Child>);

impl Guard {
    fn start() -> Self {
        // Linux names a program that was replaced by a newer one in a way that finds nothing.
        let own = Path::new("/proc/self/exe");
        let own = if own.exists() { Ok(own.into()) } else { std::env::current_exe() };
        let start = |own: PathBuf| {
            let mut command = Command::new(own);
            command.arg(GUARD).process_group(0).stdin(Stdio::piped());
            command.stdout(Stdio::null()).stderr(Stdio::null()).spawn()
        };
        Self(own.and_then(start).ok())
    }

    fn tell(&mut self, line: &str) {
        if let Some(pipe) = self.0.as_mut().and_then(|child| child.stdin.as_mut()) {
            let _ = pipe.write_all(line.as_bytes());
        }
    }

    fn watch(&mut self, group: Pid) {
        self.tell(&format!("{}\n", group.as_raw_nonzero()));
    }

    fn end(mut self) {
        self.tell("done\n");
        if let Some(mut child) = self.0.take() {
            drop(child.stdin.take());
            let _ = child.wait();
        }
    }
}

/// What the guard does: learns which group it is about, and waits for the other end to say that it
/// is over, or to be gone.
fn guard(from: impl BufRead) {
    let mut lines = from.lines().map_while(std::io::Result::ok);
    let group = lines.next().and_then(|line| Pid::from_raw(line.parse().ok()?));
    let (Some(group), None) = (group, lines.next()) else { return };
    let _ = kill_process_group(group, Signal::TERM);
    let until = Instant::now() + Duration::from_secs(1);
    while test_kill_process_group(group).is_ok() && Instant::now() < until {
        std::thread::sleep(POLL);
    }
    let _ = kill_process_group(group, Signal::KILL);
}

/// Does the work of the guard if this process was started for that.
pub(crate) fn guards() -> bool {
    let mine = std::env::args_os().nth(1).is_some_and(|arg| arg == GUARD);
    if mine {
        guard(std::io::stdin().lock());
    }
    mine
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sh(script: &str) -> Run {
        Run::parse(&json!({"run": ["sh", "-c", script]})).unwrap().unwrap()
    }

    /// As the runner makes it.
    fn kept() -> File {
        let file = tempfile::tempfile().unwrap();
        file.set_permissions(Permissions::from_mode(OUTPUT_NONE)).unwrap();
        file
    }

    #[test]
    fn times_are_read_as_people_write_them() {
        for (text, seconds) in
            [(json!("90s"), 90), (json!(5), 5), (json!("10m"), 600), (json!("2 h"), 7200)]
        {
            assert_eq!(duration(&text), Some(Duration::from_secs(seconds)), "{text}");
        }
        for text in [json!("0s"), json!("1d"), json!("-1"), json!(""), json!([1]), json!(u64::MAX)]
        {
            assert_eq!(duration(&text), None, "{text}");
        }
    }

    #[test]
    fn output_is_kept_and_its_mode_says_how_far_it_is() {
        let file = kept();
        let cancel = Cancel::default();
        sh("printf abc").output(&file, &cancel).unwrap();
        sh("exit 1").output(&file, &cancel).unwrap();
        assert_eq!(file.metadata().unwrap().len(), 3);

        let file = kept();
        let e = sh("printf abc; exit 1").output(&file, &cancel).unwrap_err();
        assert!(e.class == ErrorClass::Fatal && e.message.contains("exit code 1"), "{e}");
        let e = sh("printf abc").output(&file, &cancel).unwrap_err();
        assert!(e.message.contains("is not run twice"), "{e}");
        assert_eq!(file.metadata().unwrap().len(), 3);
    }

    #[test]
    fn a_cancel_stops_a_program() {
        let cancel = Cancel::default();
        cancel.cancel();
        let file = kept();
        let e = sh("sleep 60").output(&file, &cancel).unwrap_err();
        assert_eq!(e.class, ErrorClass::Cancelled);
        let e = sh("trap '' TERM; while :; do sleep 1; done").feed(file, &cancel).unwrap_err();
        assert_eq!(e.class, ErrorClass::CommitUnknown);
    }

    #[test]
    fn only_the_end_of_what_a_program_says_is_shown_and_no_secret() {
        let mut tail = Tail::default();
        (0..100_000).for_each(|i| tail.add(format!("line {i}\n").as_bytes()));
        tail.add(b"key abcdef, abc, one\ntwo");
        let secret = |v: &str| (String::from("X"), String::from(v));
        let shown =
            tail.shown(&[secret("abc"), secret("abcdef"), secret("one\ntwo\n"), secret("")], &[]);
        assert!(shown.starts_with("... line ") && shown.len() < 2100, "{shown}");
        assert!(shown.ends_with("line 99999\nkey ***, ***, ***\n***"), "{shown}");
        let mut tail = Tail::default();
        tail.add(b"token SECRETARG123 and --token=SECRETARG123 and Bearer SECRETARG123");
        let shown = tail.shown(&[], &["--token=SECRETARG123".into(), "Bearer SECRETARG123".into()]);
        assert!(!shown.contains("SECRETARG123"), "{shown}");
        let mut tail = Tail::default();
        tail.add("ä".repeat(3000).as_bytes());
        assert!(tail.shown(&[], &[]).ends_with('ä'));
    }

    #[test]
    fn the_guard_ends_a_group_unless_it_is_told_that_all_is_over() {
        let start =
            |script| Command::new("sh").args(["-c", script]).process_group(0).spawn().unwrap();
        let mut child = start("trap '' TERM; while :; do sleep 1; done");
        guard(&b"not a number\n"[..]);
        guard(format!("{}\ndone\n", child.id()).as_bytes());
        assert!(child.try_wait().unwrap().is_none());
        guard(format!("{}\n", child.id()).as_bytes());
        assert!(child.wait().unwrap().signal().is_some());
    }

    #[test]
    fn nothing_that_may_be_secret_is_printed() {
        let run = json!({"run": ["ls", "abc"], "env": {"A": "def"}});
        assert_eq!(format!("{:?}", Run::parse(&run).unwrap().unwrap()), "Run(ls)");
    }
}
