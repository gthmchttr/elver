//! Finds connector programs, and talks to one directly where the runner has no use for that.

use crate::ui::{clean, Ui};
use elver_config::{Names, Pipeline};
use elver_protocol::storage::Address;
use elver_protocol::*;
use elver_runner::stdio::{Input, Stdio};
use elver_runner::{Cancel, Changed, Failure, Patience};
use std::io::{BufRead, BufReader};
use std::ops::Deref;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub const PREFIX: &str = "elver-connector-";
/// Names a directory with connectors.
pub const VARIABLE: &str = "ELVER_CONNECTORS";

/// Shared by every thread that still passes on what a connector logs.
#[derive(Default)]
struct Logs(Arc<()>);

#[derive(Clone)]
pub struct Connectors {
    /// Next to this program.
    own: Option<PathBuf>,
    /// Where Homebrew links connectors, if it installed this program.
    homebrew: Option<PathBuf>,
    variable: Option<PathBuf>,
    path: Vec<PathBuf>,
    /// Where connectors run, so that a relative path in a pipeline file always means the same.
    pub home: PathBuf,
    pub scrub: Scrub,
    ui: Arc<Ui>,
    logs: Arc<Logs>,
}

impl Connectors {
    pub fn new(ui: Arc<Ui>) -> Self {
        let whole = |dir: PathBuf| std::path::absolute(&dir).unwrap_or(dir);
        let own = this_program().ok().and_then(|p| Some(p.parent()?.to_path_buf()));
        let variable = std::env::var_os(VARIABLE).filter(|v| !v.is_empty());
        let path = std::env::var_os("PATH").unwrap_or_default();
        let path = std::env::split_paths(&path).filter(|p| !p.as_os_str().is_empty());
        Self {
            homebrew: own.as_deref().and_then(cellar).map(|prefix| prefix.join("bin")),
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
        self.own.iter().chain(&self.homebrew).chain(&self.variable).chain(&self.path)
    }

    /// The directory this program is in.
    pub fn own(&self) -> Option<&Path> {
        self.own.as_deref()
    }

    /// The program that would be used.
    pub fn find(&self, name: &str) -> Option<PathBuf> {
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

    /// Where connectors are looked for.
    fn places(&self) -> String {
        let own = self.own.as_ref().map(|d| format!("{} (next to elver), ", d.display()));
        let variable = match &self.variable {
            Some(d) => format!("{} (from {VARIABLE})", d.display()),
            None => format!("{VARIABLE} (not set)"),
        };
        format!("{}{variable} and the directories in PATH", own.unwrap_or_default())
    }

    /// For when there is not a single one.
    pub fn none(&self) -> Failure {
        failure(
            format!("no connectors were found. Looked in {}", self.places()),
            ErrorClass::Config,
            format!(
                "install some, as in `elver install csv duckdb`, or set {VARIABLE} to the \
                 directory they are in"
            ),
        )
    }

    fn missing(&self, name: &str) -> Failure {
        let found = match self.installed() {
            none if none.is_empty() => "none".into(),
            found => found.join(", "),
        };
        failure(
            format!(
                "connector {name}: the program {PREFIX}{name} was not found. Looked in {}. \
                 Connectors found: {found}",
                self.places()
            ),
            ErrorClass::Config,
            format!(
                "elver install {name}. If you have the program already, set {VARIABLE} to the \
                 directory it is in"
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
        command.current_dir(&self.home).stderr(theirs);
        let (ui, scrub, name) = (self.ui.clone(), self.scrub.clone(), name.to_owned());
        let running = self.logs.0.clone();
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

    fn logging(&self) -> bool {
        Arc::strong_count(&self.logs.0) > 1
    }

    /// Gives the last words of connectors that have ended a moment to be shown.
    pub fn last_words(&self) {
        let until = Instant::now() + Duration::from_millis(200);
        while self.logging() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(2));
        }
    }
}

/// Homebrew keeps each version of a program in a directory of its own, as in
/// `/opt/homebrew/Cellar/elver/0.1.0`, and links what is in there from `/opt/homebrew/bin`. Returns
/// `/opt/homebrew`.
pub fn cellar(path: &Path) -> Option<&Path> {
    path.ancestors().find(|p| p.file_name().is_some_and(|n| n == "Cellar"))?.parent()
}

/// The file this program is in. Linux follows links to it by itself, macOS does not.
pub fn this_program() -> std::io::Result<PathBuf> {
    let path = std::env::current_exe()?;
    if path.is_symlink() {
        path.canonicalize()
    } else {
        Ok(path)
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
    pub fn new<'a>(settings: impl IntoIterator<Item = &'a serde_json::Value>) -> Self {
        /// Where files are, or what tells it.
        const PLACES: [&str; 3] = ["path", "catalog", "warehouse"];
        fn collect(name: &str, v: &serde_json::Value, out: &mut Vec<(String, String)>) {
            match v {
                // These are in many messages, and hide nothing.
                _ if ["types", "format", "stream", "prefix", "namespace"].contains(&name) => {}
                serde_json::Value::String(s) if name == "brokers" && !s.contains('@') => {}
                // Files are what messages are about. The address of a database is not one, and the
                // query of a web address may have a login.
                serde_json::Value::String(s) if PLACES.contains(&name) && !s.contains("://") => {}
                serde_json::Value::String(s)
                    if PLACES.contains(&name) && Address::parse(s).is_ok() =>
                {
                    let query = Address::parse(s).ok().and_then(|a| a.query);
                    out.extend(query.map(|q| (q, format!("<{name}>"))));
                }
                serde_json::Value::String(s) => {
                    out.push((s.clone(), format!("<{name}>")));
                    // As it looks in messages that quote it.
                    out.push((format!("{s:?}").trim_matches('"').into(), format!("<{name}>")));
                }
                // So are programs, but what they are told may be a login.
                serde_json::Value::Array(a) if name == RUN => {
                    a.iter().skip(1).for_each(|v| collect("argument", v, out));
                }
                serde_json::Value::Array(a) => a.iter().for_each(|v| collect(name, v, out)),
                serde_json::Value::Object(o) => o.iter().for_each(|(k, v)| collect(k, v, out)),
                _ => {}
            }
        }
        let mut values = vec![];
        settings.into_iter().for_each(|v| collect("setting", v, &mut values));
        // Shorter ones would turn up inside ordinary words, and switches say nothing.
        values.retain(|(v, _)| v.chars().count() >= 3 && v != "true" && v != "false");
        values.sort_by_key(|(v, _)| std::cmp::Reverse(v.len()));
        Self(values)
    }
    pub fn apply(&self, text: &str) -> String {
        self.0.iter().fold(text.into(), |text: String, (value, name)| {
            if value.chars().all(char::is_alphabetic) {
                replace_word(&text, value, name)
            } else {
                text.replace(value, name)
            }
        })
    }
    pub fn failure(&self, mut f: Failure) -> Failure {
        f.what = self.apply(&f.what);
        f
    }
}

/// Replaces a word where it stands alone, so that "base" does not change "database".
fn replace_word(text: &str, word: &str, with: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut done = 0;
    for (at, _) in text.match_indices(word) {
        let end = at + word.len();
        let before = text[..at].chars().next_back().is_some_and(char::is_alphanumeric);
        let after = text[end..].chars().next().is_some_and(char::is_alphanumeric);
        if !before && !after {
            out.push_str(&text[done..at]);
            out.push_str(with);
            done = end;
        }
    }
    out + &text[done..]
}

/// One running connector. Dropping it kills the process.
pub struct Connector {
    inner: elver_runner::Connector,
    patience: Patience,
}

impl Deref for Connector {
    type Target = elver_runner::Connector;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl Connector {
    /// Starts a connector without telling it what to be.
    pub fn start(connectors: &Connectors, side: &str, name: &str, cancel: &Cancel) -> Result<Self> {
        let command = connectors.command(name)?;
        let patience = Patience::UntilCancelled(cancel.clone());
        let name = format!("{side} {name}");
        let inner = elver_runner::Connector::start(name, command, cancel, &patience)?;
        Ok(Self { inner, patience })
    }

    pub fn configured(
        connectors: &Connectors,
        pipeline: &Pipeline,
        role: Role,
        input: Input,
        cancel: &Cancel,
    ) -> Result<Self> {
        let side = if role == Role::Source { "source" } else { "destination" };
        let connector = Self::start(connectors, side, &pipeline.end(role).connector, cancel)?;
        let (inner, patience) = (&connector.inner, &connector.patience);
        Stdio::default().hand_over(inner, role, pipeline, input, patience)?;
        if let Some(storage) = pipeline.storage_for(connector.capabilities()) {
            connector.call(storage)?;
        }
        connector.call(pipeline.configure(role, &Names::default()))?;
        Ok(connector)
    }

    pub fn call(&self, request: Request) -> Result<Response> {
        self.inner.call(request, &self.patience)
    }

    /// Stops whatever it is doing.
    pub fn stop(self) {
        let _ = self.inner.send(Request::Cancel);
        self.inner.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scrub(settings: serde_json::Value) -> Scrub {
        Scrub::new([&settings])
    }

    #[test]
    fn formats_and_streams_are_named() {
        let s = scrub(serde_json::json!({"format": "logfmt", "stream": "orders", "x": "secret"}));
        assert_eq!(s.apply("orders/1.logfmt: secret"), "orders/1.logfmt: <x>");
        let s = scrub(serde_json::json!({"prefix": "prod.", "brokers": "k1:9092", "x": "secret"}));
        assert_eq!(s.apply("prod.orders on k1:9092: secret"), "prod.orders on k1:9092: <x>");
        let s = serde_json::json!({"catalog": "http://c:81/api", "warehouse": "lake", "namespace": "sales"});
        assert_eq!(
            scrub(s).apply("no sales in lake at http://c:81/api"),
            "no sales in lake at http://c:81/api"
        );
        let s = scrub(serde_json::json!({"catalog": "http://ann:hunter2@c:81/api"}));
        assert!(!s.apply("cannot reach http://ann:hunter2@c:81/api").contains("hunter2"));
        let s = scrub(serde_json::json!({"brokers": "ann:hunter2@k1:9092"}));
        assert_eq!(s.apply("cannot reach ann:hunter2@k1:9092"), "cannot reach <brokers>");
    }

    #[test]
    fn a_program_is_named_and_what_it_is_told_is_hidden() {
        let s = scrub(serde_json::json!({"run": ["curl", "-H", "Bearer x1"], "env": {"A": "abc"}}));
        assert_eq!(s.apply("curl -H Bearer x1: abc"), "curl -H <argument>: <A>");
    }

    #[test]
    fn files_are_named_and_words_stay_whole() {
        let s = scrub(serde_json::json!({"path": "data", "schema": "base"}));
        assert_eq!(s.apply("the database data/a.csv is open"), "the database data/a.csv is open");
        assert_eq!(s.apply("no schema base, or \"base\""), "no schema <schema>, or \"<schema>\"");
    }

    #[test]
    fn a_password_in_the_wrong_place_is_hidden() {
        let s = scrub(
            serde_json::json!({"path": "pg://ann:hunter2@db/x", "user": "hunter2", "host": "swordfish"}),
        );
        assert_eq!(s.apply("cannot open pg://ann:hunter2@db/x"), "cannot open <path>");
        let of = |path: &str| scrub(serde_json::json!({"path": path}));
        let bucket = "nothing at s3://lake/in.csv";
        assert_eq!(of("s3://lake/in.csv").apply(bucket), bucket);
        let web = of("https://x.org/in.csv?sheet=hunter2");
        assert_eq!(
            web.apply("https://x.org/in.csv?sheet=hunter2 is"),
            "https://x.org/in.csv?<path> is"
        );
        assert_eq!(of("s3://ann:hunter2@lake").apply("no s3://ann:hunter2@lake"), "no <path>");
        assert_eq!(s.apply("xhunter2x and swordfish@db"), "x<user>x and <host>@db");
    }

    /// Otherwise every command would wait for nothing before it ends.
    #[test]
    fn only_a_connector_that_may_still_log_is_waited_for() {
        let connectors = Connectors::new(Arc::new(Ui::new()));
        let clone = connectors.clone();
        assert!(!connectors.logging());
        let thread = clone.logs.0.clone();
        assert!(connectors.logging());
        drop(thread);
        assert!(!connectors.logging());
    }
}
