//! Finds connector programs, and talks to one directly where the runner has no use for that.

use crate::ui::{clean, Ui};
use elver_config::Endpoint;
use elver_protocol::client::{Client, InFlight};
use elver_protocol::*;
use elver_runner::{Cancel, Changed, Failure};
use rustix::process::{kill_process, kill_process_group, Pid, Signal};
use std::io::{BufRead, BufReader};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::mpsc::channel;
use std::sync::Arc;
use std::time::{Duration, Instant};

const PREFIX: &str = "elver-connector-";
/// Names a directory with connectors.
pub const VARIABLE: &str = "ELVER_CONNECTORS";
const POLL: Duration = Duration::from_millis(20);
const HELLO: Duration = Duration::from_secs(20);
const GRACE: Duration = Duration::from_millis(700);

#[derive(Clone)]
pub struct Connectors {
    /// Next to this program.
    own: Option<PathBuf>,
    variable: Option<PathBuf>,
    path: Vec<PathBuf>,
    /// Where connectors run, so that a relative path in a pipeline file always means the same.
    pub home: PathBuf,
    pub scrub: Scrub,
    ui: Arc<Ui>,
    /// Shared by every thread that still passes on what a connector logs.
    logs: Arc<()>,
}

impl Connectors {
    pub fn new(ui: Arc<Ui>) -> Self {
        let whole = |dir: PathBuf| std::path::absolute(&dir).unwrap_or(dir);
        let own = std::env::current_exe().ok().and_then(|p| Some(p.parent()?.to_path_buf()));
        let variable = std::env::var_os(VARIABLE).filter(|v| !v.is_empty());
        let path = std::env::var_os("PATH").unwrap_or_default();
        let path = std::env::split_paths(&path).filter(|p| !p.as_os_str().is_empty());
        Self {
            own,
            variable: variable.map(|v| whole(v.into())),
            path: path.map(whole).collect(),
            home: PathBuf::from("."),
            scrub: Scrub::default(),
            ui,
            logs: Arc::default(),
        }
    }

    fn dirs(&self) -> impl Iterator<Item = &PathBuf> {
        self.own.iter().chain(&self.variable).chain(&self.path)
    }

    fn find(&self, name: &str) -> Option<PathBuf> {
        self.dirs().map(|d| d.join(format!("{PREFIX}{name}"))).find(|p| is_program(p))
    }

    /// Names of all connectors that would be found.
    pub fn installed(&self) -> Vec<String> {
        let entries = self.dirs().filter_map(|d| d.read_dir().ok()).flatten().flatten();
        let mut names: Vec<_> = entries
            .filter(|e| is_program(&e.path()))
            .filter_map(|e| Some(e.file_name().to_str()?.strip_prefix(PREFIX)?.to_owned()))
            .collect();
        names.sort();
        names.dedup();
        names
    }

    fn missing(&self, name: &str) -> Failure {
        let own = self.own.as_ref().map(|d| format!("{} (next to elver), ", d.display()));
        let variable = match &self.variable {
            Some(d) => format!("{} (from {VARIABLE})", d.display()),
            None => format!("{VARIABLE} (not set)"),
        };
        let found = match self.installed() {
            none if none.is_empty() => "none".into(),
            found => found.join(", "),
        };
        failure(
            format!(
                "connector {name}: the program {PREFIX}{name} was not found. Looked in {}{variable} \
                 and the directories in PATH. Connectors found: {found}",
                own.unwrap_or_default()
            ),
            ErrorClass::Config,
            format!(
                "put {PREFIX}{name} in one of these places, or set {VARIABLE} to the directory \
                 it is in"
            ),
        )
    }

    /// Fails for all that are missing at once.
    pub fn require(&self, names: &[&str]) -> Result<(), Vec<Failure>> {
        let mut names = names.to_vec();
        names.dedup();
        let missing = names.iter().filter(|n| self.find(n).is_none());
        let missing: Vec<_> = missing.map(|n| self.missing(n)).collect();
        if missing.is_empty() {
            Ok(())
        } else {
            Err(missing)
        }
    }

    /// How to start a connector. What it logs is passed on line by line, so it neither breaks the
    /// live line nor shows a setting.
    pub fn command(&self, name: &str) -> Result<Command> {
        let program = self.find(name).ok_or_else(|| Error::config(self.missing(name).what))?;
        let mut command = Command::new(program);
        let (log, theirs) = std::io::pipe()?;
        // Its own group, so Ctrl-C in a terminal reaches only this program.
        command.current_dir(&self.home).stderr(theirs).process_group(0);
        let (ui, scrub, name) = (self.ui.clone(), self.scrub.clone(), name.to_owned());
        let running = self.logs.clone();
        std::thread::spawn(move || {
            let mut log = BufReader::new(log);
            let mut line = vec![];
            while log.read_until(b'\n', &mut line).is_ok_and(|n| n > 0) {
                let text = clean(&scrub.apply(String::from_utf8_lossy(&line).trim_end()));
                ui.say(&ui.err().dim(&format!("[{name}] {text}")));
                line.clear();
            }
            drop(running);
        });
        Ok(command)
    }

    /// Gives the last words of connectors that have ended a moment to be shown.
    pub fn last_words(&self) {
        let until = Instant::now() + Duration::from_millis(200);
        while Arc::strong_count(&self.logs) > 1 && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(2));
        }
    }
}

fn is_program(path: &Path) -> bool {
    path.metadata().is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
}

/// Something that went wrong before any data moved.
pub fn failure(what: impl Into<String>, class: ErrorClass, next: impl Into<String>) -> Failure {
    let changed = Changed::No("nothing was written".into());
    Failure { stream: None, what: what.into(), class, changed, next: next.into() }
}

/// Replaces the values of settings in text that comes from a connector. The SDK already removes
/// those declared secret, but a password may be in the wrong place, or in a log.
#[derive(Clone, Default)]
pub struct Scrub(Vec<(String, String)>);

impl Scrub {
    pub fn new(ends: &[&Endpoint]) -> Self {
        fn collect(name: &str, v: &serde_json::Value, out: &mut Vec<(String, String)>) {
            match v {
                serde_json::Value::String(s) => {
                    out.push((s.clone(), format!("<{name}>")));
                    // As it looks in messages that quote it.
                    out.push((format!("{s:?}").trim_matches('"').into(), format!("<{name}>")));
                }
                serde_json::Value::Array(a) => a.iter().for_each(|v| collect(name, v, out)),
                serde_json::Value::Object(o) => o.iter().for_each(|(k, v)| collect(k, v, out)),
                _ => {}
            }
        }
        let mut values = vec![];
        ends.iter().for_each(|e| collect("setting", &e.settings, &mut values));
        // Shorter ones would turn up inside ordinary words.
        values.retain(|(v, _)| v.chars().count() >= 3);
        values.sort_by_key(|(v, _)| std::cmp::Reverse(v.len()));
        Self(values)
    }
    pub fn apply(&self, text: &str) -> String {
        self.0.iter().fold(text.into(), |text: String, (value, name)| text.replace(value, name))
    }
    pub fn failure(&self, mut f: Failure) -> Failure {
        f.what = self.apply(&f.what);
        f
    }
}

/// Waits for an answer in small steps, so a cancel gets through.
fn wait<T>(cancel: &Cancel, mut poll: impl FnMut(Duration) -> Option<T>) -> Result<T> {
    loop {
        if let Some(got) = poll(POLL) {
            return Ok(got);
        }
        if cancel.is_set() {
            return Err(Error::cancelled());
        }
    }
}

/// One running connector. Dropping it kills the process.
pub struct Connector {
    /// As shown in messages: `source postgres`.
    name: String,
    client: Client,
    cancel: Cancel,
}

impl Connector {
    /// Starts a connector without telling it what to be.
    pub fn start(connectors: &Connectors, side: &str, name: &str, cancel: &Cancel) -> Result<Self> {
        let command = connectors.command(name)?;
        let name = format!("{side} {name}");
        // Starting cannot be interrupted, so it happens on the side.
        let (tx, rx) = channel();
        std::thread::spawn(move || drop(tx.send(Client::spawn(command, HELLO))));
        let client = wait(cancel, |t| rx.recv_timeout(t).ok())?.map_err(|e| e.context(&name))?;
        Ok(Self { name, client, cancel: cancel.clone() })
    }

    pub fn configured(
        connectors: &Connectors,
        role: Role,
        end: &Endpoint,
        cancel: &Cancel,
    ) -> Result<Self> {
        let side = if role == Role::Source { "source" } else { "destination" };
        let connector = Self::start(connectors, side, &end.connector, cancel)?;
        connector.call(Request::Configure { role, config: end.settings.clone() })?;
        Ok(connector)
    }

    pub fn info(&self) -> &ConnectorInfo {
        &self.client.info
    }
    pub fn send(&self, request: Request) -> Result<InFlight> {
        self.client.send(request).map_err(|e| self.blame(e))
    }
    pub fn call(&self, request: Request) -> Result<Response> {
        let reply = self.send(request)?;
        wait(&self.cancel, |t| reply.wait_timeout(t))?.map_err(|e| self.blame(e))
    }
    pub fn blame(&self, e: Error) -> Error {
        e.context(&self.name)
    }
    pub fn unexpected<T>(&self) -> Result<T> {
        Err(self.blame(Error::fatal("gave an answer that does not fit the question")))
    }

    /// Stops whatever it is doing.
    pub fn stop(self) {
        let _ = self.client.send(Request::Cancel);
        self.client.shutdown(GRACE);
    }
}

/// Kills every process this one started that is still there. Connectors stop by themselves once
/// this program is gone, except for one that is stuck.
pub fn kill_all() {
    for pid in children() {
        // Each leads a group of its own, unless it has only just been started.
        let _ = kill_process_group(pid, Signal::KILL);
        let _ = kill_process(pid, Signal::KILL);
    }
}

/// The runner does not say which processes it started, so the system has to.
fn children() -> Vec<Pid> {
    let me = std::process::id().to_string();
    let pairs: Vec<(String, String)> = match std::fs::read_dir("/proc") {
        Ok(all) if Path::new("/proc/self/stat").exists() => {
            let parent = |pid: &str| {
                let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
                // The name before the last bracket may hold anything.
                Some(stat.rsplit_once(')')?.1.split_whitespace().nth(1)?.to_owned())
            };
            let pids = all.flatten().filter_map(|e| e.file_name().into_string().ok());
            pids.filter_map(|pid| Some((pid.clone(), parent(&pid)?))).collect()
        }
        _ => {
            let list = Command::new("ps").args(["-A", "-o", "pid=,ppid="]).output();
            let list = list.map(|o| String::from_utf8_lossy(&o.stdout).into_owned());
            let pair = |line: &str| {
                let mut words = line.split_whitespace().map(String::from);
                Some((words.next()?, words.next()?))
            };
            list.unwrap_or_default().lines().filter_map(pair).collect()
        }
    };
    let ours = pairs.into_iter().filter(|(_, parent)| *parent == me);
    ours.filter_map(|(pid, _)| Pid::from_raw(pid.parse().ok()?)).collect()
}
