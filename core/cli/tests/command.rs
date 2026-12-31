//! The real command over real connector processes.

use elver_protocol::{errors_schema, ColumnType, Field, Schema};
use rustix::process::{kill_process, kill_process_group, Pid, Signal};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

const ELVER: &str = env!("CARGO_BIN_EXE_elver");
/// Marks every process a test starts, and those that they start.
const MARK: &str = "ELVER_TEST_MARK";

/// The directory with the runner's table connector, which cargo does not build for this package.
fn connectors() -> &'static Path {
    static DIR: OnceLock<PathBuf> = OnceLock::new();
    DIR.get_or_init(|| {
        let dir = Path::new(ELVER).parent().unwrap();
        if let Some(cargo) = std::env::var_os("CARGO") {
            let mut build = Command::new(cargo);
            build.args(["build", "--locked", "--quiet", "-p", "elver-runner", "-p"]);
            build.args(["elver-testkit", "--bins", "--examples", "--target-dir"]);
            build.arg(dir.parent().unwrap());
            if dir.ends_with("release") {
                build.arg("--release");
            }
            build.current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap());
            assert!(build.status().unwrap().success(), "building the test connectors");
        }
        dir.join("examples")
    })
}

struct Place(tempfile::TempDir);

struct Output {
    code: Option<i32>,
    out: String,
    err: String,
}

impl Output {
    #[track_caller]
    fn code(self, code: i32) -> Self {
        assert_eq!(self.code, Some(code), "\nstdout: {}\nstderr: {}", self.out, self.err);
        self
    }
    fn json(&self) -> Value {
        serde_json::from_str(&self.out).unwrap_or_else(|e| panic!("{e}: {}", self.out))
    }
}

#[track_caller]
fn has(text: &str, parts: &[&str]) {
    for part in parts {
        assert!(text.contains(part), "{part:?} is not in:\n{text}");
    }
}

impl Place {
    /// With a source of `n` rows and a pipeline that loads it.
    fn new(n: i64) -> Self {
        let place = Self(tempfile::tempdir().unwrap());
        std::fs::create_dir(place.path("a")).unwrap();
        std::fs::create_dir(place.path("b")).unwrap();
        place.source(n, |i| format!("v{i}"));
        place.pipeline(0, "streams: [t]");
        place
    }
    fn path(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }
    fn write(&self, name: &str, text: &str) {
        std::fs::write(self.path(name), text).unwrap();
    }
    fn source(&self, n: i64, value: impl Fn(i64) -> String) {
        let rows: Vec<_> = (0..n).map(|i| (i, i, value(i))).collect();
        self.write("a/source.json", &json!({"t": {"rows": rows, "unique": true}}).to_string());
    }
    /// `slow`: milliseconds for every three rows.
    fn pipeline(&self, slow: u32, rest: &str) {
        let text = format!(
            "from: {{ table: {{ dir: a, slow: {slow} }} }}\nto: {{ table: {{ dir: b }} }}\n{rest}\n"
        );
        self.write("p.yaml", &text);
    }
    fn fault(&self, side: &str, name: &str) {
        self.write(&format!("{side}/fault-{name}"), "1");
    }
    fn loaded(&self) -> usize {
        let Ok(text) = std::fs::read_to_string(self.path("b/target.json")) else { return 0 };
        let all: Value = serde_json::from_str(&text).unwrap();
        all["t"]["rows"].as_array().map_or(0, Vec::len)
    }
    fn command(&self, args: &[&str]) -> Command {
        let mut c = Command::new(ELVER);
        c.args(args).current_dir(&self.0).env("ELVER_CONNECTORS", connectors());
        c.env(MARK, self.0.path()).env_remove("NO_COLOR").env("TERM", "xterm");
        c.stdin(Stdio::null());
        c
    }
    fn elver(&self, args: &[&str]) -> Output {
        finish(self.command(args).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap())
    }
    /// Starts it as the foreground job of a terminal would be.
    fn start(&self, args: &[&str]) -> Child {
        let mut c = self.command(args);
        c.process_group(0).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap()
    }
    /// Processes this place started that still exist. macOS shows nobody the environment of its own
    /// programs, but everything here runs in the directory of the place.
    #[cfg(target_os = "macos")]
    fn left(&self) -> Vec<String> {
        let home = self.0.path().canonicalize().unwrap();
        let mut lsof = Command::new("lsof");
        let said = lsof.args(["-w", "-a", "-d", "cwd", "+c", "0", "-F", "cn"]).output().unwrap();
        let (mut name, mut left) = (String::new(), vec![]);
        for line in String::from_utf8_lossy(&said.stdout).lines() {
            match line.split_at(1) {
                ("c", command) => name = command.into(),
                ("n", place) if Path::new(place) == home => left.push(name.clone()),
                _ => {}
            }
        }
        left
    }
    /// Processes this place started that still exist.
    #[cfg(not(target_os = "macos"))]
    fn left(&self) -> Vec<String> {
        let mark = format!("{MARK}={}", self.0.path().display());
        let mut left = vec![];
        for entry in std::fs::read_dir("/proc").unwrap().flatten() {
            let Ok(env) = std::fs::read(entry.path().join("environ")) else { continue };
            if env.split(|b| *b == 0).any(|v| v == mark.as_bytes()) {
                let name = std::fs::read(entry.path().join("cmdline")).unwrap_or_default();
                left.push(String::from_utf8_lossy(&name).replace('\0', " "));
            }
        }
        left
    }
    #[track_caller]
    fn nothing_left(&self) {
        // The system may need a moment to take a killed process away.
        let until = Instant::now() + Duration::from_millis(500);
        while !self.left().is_empty() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(self.left(), Vec::<String>::new());
    }
}

/// Fails instead of hanging the tests.
#[track_caller]
fn wait_for(mut what: impl FnMut() -> bool) {
    let until = Instant::now() + Duration::from_secs(20);
    while !what() {
        assert!(Instant::now() < until, "waited too long");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn finish(mut child: Child) -> Output {
    fn all(from: Option<impl Read + Send + 'static>) -> std::thread::JoinHandle<String> {
        std::thread::spawn(move || {
            let mut text = String::new();
            from.map(|mut f| f.read_to_string(&mut text));
            text
        })
    }
    let (out, err) = (all(child.stdout.take()), all(child.stderr.take()));
    let until = Instant::now() + Duration::from_secs(30);
    let code = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status.code();
        }
        if Instant::now() > until {
            let _ = child.kill();
            panic!("elver does not end");
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    Output { code, out: out.join().unwrap(), err: err.join().unwrap() }
}

fn signal(child: &Child, signal: Signal) {
    // To the whole group, as a terminal does for Ctrl-C.
    kill_process_group(Pid::from_child(child), signal).unwrap();
}

#[test]
fn from_nothing_to_a_load() {
    let p = Place::new(25);
    let said = p.elver(&["init", "my.yaml", "--from", "table", "--to", "table"]).code(0);
    has(&said.out, &["Wrote my.yaml", "elver check my.yaml", "elver run my.yaml"]);
    let text = std::fs::read_to_string(p.path("my.yaml")).unwrap();
    has(&text, &["Directory of the database (required)\n    dir:\n", "# slow:", "streams: all"]);

    // Filled in only where it says so.
    let said = p.elver(&["check", "my.yaml"]).code(2);
    has(&said.out, &["my.yaml is valid", "source table: missing setting \"dir\"", "correct `to`"]);
    p.write("my.yaml", &text.replacen("    dir:\n", "    dir: a\n", 1));
    let text = std::fs::read_to_string(p.path("my.yaml")).unwrap();
    p.write("my.yaml", &text.replacen("    dir:\n", "    dir: b\n", 1));
    let said = p.elver(&["check", "my.yaml"]).code(0);
    has(&said.out, &["source       ok      table can be", "destination  ok      table can be"]);

    let said = p.elver(&["preview", "my.yaml", "-n", "2"]).code(0);
    has(&said.out, &["int64, key", "v0", "v1", "2 rows of about 25 in t. Nothing was written."]);
    assert!(!said.out.contains("v2"), "{}", said.out);
    assert_eq!(p.path("b").read_dir().unwrap().count(), 0, "preview touched the destination");

    let said = p.elver(&["plan", "my.yaml"]).code(0);
    has(&said.out, &["about 25", "replace", "the whole table is read"]);
    assert_eq!(p.loaded(), 0);

    let said = p.elver(&["run", "my.yaml"]).code(0);
    has(&said.out, &["Loaded 1 stream. 25 rows in", "loaded"]);
    has(&said.err, &["t: commit 1, 25 rows"]);
    assert_eq!(p.loaded(), 25);

    let said = p.elver(&["status"]).code(0);
    has(&said.out, &["my", "just now", "succeeded"]);
    let said = p.elver(&["status", "my.yaml"]).code(0);
    has(&said.out, &["my: succeeded", "the whole table", "25"]);
    p.nothing_left();
}

/// Runs `elver init` on a terminal and types these lines, or cancels it if there are none.
fn asked(p: &Place, args: &[&str], typed: &str) -> (Option<i32>, String) {
    use rustix::pty::{grantpt, openpt, ptsname, unlockpt, OpenptFlags};
    let main = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).unwrap();
    grantpt(&main).unwrap();
    unlockpt(&main).unwrap();
    let name = ptsname(&main, vec![]).unwrap().into_string().unwrap();
    let side = std::fs::File::options().read(true).write(true).open(name).unwrap();
    let mut c = p.command(args);
    let ours = |side: &std::fs::File| side.try_clone().unwrap();
    c.stdin(ours(&side)).stdout(ours(&side)).stderr(side);
    let mut child = c.spawn().unwrap();
    drop(c);
    let mut main = std::fs::File::from(main);
    main.write_all(typed.as_bytes()).unwrap();
    let reader = std::thread::spawn(move || {
        let (mut all, mut buf) = (vec![], [0; 4096]);
        while let Ok(n @ 1..) = main.read(&mut buf) {
            all.extend_from_slice(&buf[..n]);
        }
        String::from_utf8(all).unwrap()
    });
    if typed.is_empty() {
        std::thread::sleep(Duration::from_millis(700));
        kill_process(Pid::from_child(&child), Signal::TERM).unwrap();
    }
    let mut code = None;
    wait_for(|| {
        code = child.try_wait().unwrap();
        code.is_some()
    });
    (code.unwrap().code(), reader.join().unwrap())
}

#[test]
fn init_asks_for_what_is_missing() {
    let p = Place::new(0);
    let text = |name: &str| std::fs::read_to_string(p.path(name)).unwrap();
    // A wrong number and an empty line are asked again.
    let (code, said) = asked(&p, &["init", "a.yaml"], "99\n\n1\ntable\n");
    assert_eq!(code, Some(0), "{said}");
    has(&said, &["Source", "Destination", "There is no \"99\" to choose.", "Wrote"]);
    has(&text("a.yaml"), &["from:\n  fake:", "to:\n  table:"]);

    let (code, said) = asked(&p, &["init", "b.yaml", "--to", "table"], "oracle\n");
    assert_eq!(code, Some(0), "{said}");
    has(&said, &["Not installed: oracle"]);
    assert!(!said.contains("Destination"), "{said}");

    let (code, said) = asked(&p, &["init", "c.yaml"], "");
    assert_eq!(code, Some(130), "{said}");
    // The end of the input.
    let (code, said) = asked(&p, &["init", "c.yaml", "--from", "table"], "\u{4}");
    assert_eq!(code, Some(2), "{said}");
    has(&said, &["the destination is missing"]);
    assert!(!p.path("c.yaml").exists());
}

#[test]
fn init_never_overwrites_and_says_what_it_does_not_know() {
    let p = Place::new(0);
    let before = std::fs::read(p.path("p.yaml")).unwrap();
    let said = p.elver(&["init", "p.yaml"]).code(2);
    has(&said.err, &["p.yaml already exists", "next: "]);
    assert_eq!(std::fs::read(p.path("p.yaml")).unwrap(), before);
    std::os::unix::fs::symlink("nowhere", p.path("link.yaml")).unwrap();
    p.elver(&["init", "link.yaml"]).code(2);
    assert!(!p.path("nowhere").exists());

    let said = p.elver(&["init", "x.yaml", "--from", "oracle", "--to", "table"]).code(0);
    has(&said.out, &["Not installed: oracle"]);
    // Valid all the same, so the connector is what is missing.
    has(&p.elver(&["check", "x.yaml"]).code(2).err, &["elver-connector-oracle was not found"]);
    let said = p.elver(&["init", "y.yaml", "--from", "../x"]).code(2);
    has(&said.err, &["is not the name of a connector"]);
}

#[test]
fn wrong_files_and_command_lines_are_explained() {
    let p = Place::new(5);
    p.write(
        "bad.yaml",
        "from: { table: { dir: hunter2 } }\ntoo: x\nstreams:\n  - t: { wite: merge }\n",
    );
    for command in ["check", "plan", "preview", "run", "status"] {
        let said = p.elver(&[command, "bad.yaml"]).code(2);
        has(&said.err, &["bad.yaml:2:1:", "did you mean \"to\"", "bad.yaml:4:10:", "\"write\""]);
        assert!(!said.err.contains("hunter2") && said.out.is_empty());
    }
    let said = p.elver(&["run", "bad.yaml", "--json"]).code(2);
    assert_eq!(said.json()["problems"][0]["line"], 2);
    assert_eq!(said.err, "");
    has(&p.elver(&["run", "gone.yaml"]).code(2).err, &["gone.yaml: cannot read the file"]);
    has(&p.elver(&["rum"]).code(2).err, &["'run'"]);
    has(&p.elver(&["run"]).code(2).err, &["<FILE>"]);
    has(&p.elver(&["--help"]).code(0).out, &["Start here", "130  cancelled"]);
    has(&p.elver(&["run", "--help"]).code(0).out, &["Examples:", "--state <PATH>"]);

    // Found out by the runner rather than by reading the file.
    p.pipeline(0, "streams: [T]");
    let said = p.elver(&["run", "p.yaml"]).code(2);
    has(&said.err, &["no stream \"T\"", "destination changed: no", "did you mean \"t\"?"]);
    p.nothing_left();
}

#[test]
fn missing_connectors_are_named_with_every_place_that_was_looked_in() {
    let p = Place::new(5);
    p.write("m.yaml", "from: oracle\nto: { mysql: { password: hunter2 } }\nstreams: all\n");
    // A file that is no program does not count.
    std::fs::create_dir(p.path("bin")).unwrap();
    p.write("bin/elver-connector-oracle", "");
    let own = Path::new(ELVER).parent().unwrap().to_str().unwrap();
    for command in ["check", "plan", "run"] {
        let mut c = p.command(&[command, "m.yaml"]);
        c.env("PATH", p.path("bin")).stdout(Stdio::piped()).stderr(Stdio::piped());
        let said = finish(c.spawn().unwrap()).code(2);
        let (oracle, mysql) = ("elver-connector-oracle was not", "elver-connector-mysql was not");
        let env = format!("{} (from ELVER_CONNECTORS)", connectors().display());
        has(&said.err, &[oracle, mysql, own, &env, "PATH", "found: fake, ledger, table"]);
        assert!(!said.err.contains("hunter2"));
    }
}

#[test]
fn a_failed_load_says_what_happened_and_what_to_do() {
    let p = Place::new(25);
    p.fault("b", "write_error");
    let said = p.elver(&["run", "p.yaml"]).code(1);
    has(&said.out, &["Failed: 0 of 1 stream loaded", "failed"]);
    has(
        &said.err,
        &[
            "failed: t: sink table: injected write_error",
            "destination changed: no",
            "next: look at",
        ],
    );
    let said = p.elver(&["status", "p.yaml"]).code(0);
    has(&said.out, &["p: failed", "injected write_error", "destination changed: no", "next: look"]);

    p.fault("b", "write_error");
    let said = p.elver(&["run", "p.yaml", "--json"]).code(1).json();
    assert_eq!(said["status"], "failed");
    let failure = &said["streams"][0]["failure"];
    assert_eq!(
        (&failure["class"], &failure["destination_changed"]),
        (&json!("fatal"), &json!("no"))
    );

    // Something that passes is tried again, and that is said.
    p.fault("a", "read_transient");
    let said = p.elver(&["run", "p.yaml"]).code(0);
    has(&said.err, &["warning: t: source table: injected read_transient. Trying again in 1.0 s"]);
    assert_eq!(p.loaded(), 25);
}

#[test]
fn rejected_rows_are_counted_and_shown() {
    let p = Place::new(0);
    p.source(20, |i| if i % 4 == 0 { "BAD".into() } else { "fine".into() });
    p.pipeline(0, "streams: [t: { max_rejected: 9 }]");
    let said = p.elver(&["run", "p.yaml"]).code(0);
    has(&said.out, &["15 rows in", "t: 5 rows rejected", "\n  row 4: bad\n"]);
    let said = p.elver(&["run", "p.yaml", "--json"]).code(0).json();
    assert_eq!(said["streams"][0]["rejected"]["count"], 5);

    p.pipeline(0, "streams: [t: { max_rejected: 9, read: { cursor: at }, write: append }]");
    std::fs::remove_file(p.path("b/target.json")).unwrap();
    let said = p.elver(&["run", "p.yaml"]).code(0);
    has(&said.out, &["will not be read again"]);

    p.pipeline(0, "streams: [t]\nsettings: { errors: true, max_rejected: 50% }");
    let said = p.elver(&["plan", "p.yaml"]).code(0);
    has(&said.out, &["bad rows", "t_errors", "up to 50%"]);
    let said = p.elver(&["run", "p.yaml"]).code(0);
    has(&said.out, &["All of them are saved in t_errors."]);
    let said = p.elver(&["run", "p.yaml", "--json"]).code(0).json();
    assert_eq!(said["streams"][0]["errors"], "t_errors");

    p.pipeline(0, "streams: [t]");
    let said = p.elver(&["run", "p.yaml"]).code(1);
    has(&said.err, &["source table: row ", "destination changed: no", "max_rejected"]);
    has(&p.elver(&["preview", "p.yaml"]).code(1).err, &["row 0", "max_rejected"]);
}

#[test]
fn ctrl_c_and_sigterm_stop_in_good_order() {
    for how in [Signal::INT, Signal::TERM] {
        let p = Place::new(3000);
        p.pipeline(20, "streams: [t]");
        let child = p.start(&["run", "p.yaml"]);
        // In the middle: both connectors are there, and rows are moving.
        wait_for(|| p.left().len() == 3 && p.path("b/target.lock").exists());
        std::thread::sleep(Duration::from_millis(700));
        let at = Instant::now();
        signal(&child, how);
        let said = finish(child).code(130);
        assert!(at.elapsed() < Duration::from_secs(5), "took {:?}", at.elapsed());
        p.nothing_left();
        has(&said.err, &["Stopping.", "Not loaded, and not changed: t"]);
        has(&said.out, &["Cancelled after 0 of 1 stream"]);
        assert_eq!(p.loaded(), 0);
        has(&p.elver(&["status", "p.yaml"]).code(0).out, &["p: cancelled"]);
        p.pipeline(0, "streams: [t]");
        p.elver(&["run", "p.yaml"]).code(0);
        assert_eq!(p.loaded(), 3000);
    }
}

#[test]
fn a_second_ctrl_c_leaves_no_connector_behind_even_if_it_is_stuck() {
    for (side, fault) in [("a", "read_freeze"), ("b", "commit_hang_before")] {
        let p = Place::new(9);
        p.fault(side, fault);
        let mut child = p.start(&["run", "p.yaml"]);
        let file = p.path(&format!("{side}/fault-{fault}"));
        wait_for(|| std::fs::read_to_string(&file).is_ok_and(|n| n == "0"));
        assert_eq!(p.left().len(), 3);
        signal(&child, Signal::INT);
        // Two that arrive before the first is handled count as one.
        let mut err = BufReader::new(child.stderr.take().unwrap());
        let mut line = String::new();
        while !line.contains("Stopping.") {
            line.clear();
            assert_ne!(err.read_line(&mut line).unwrap(), 0, "it ended without saying so");
        }
        signal(&child, Signal::INT);
        let said = finish(child).code(130);
        // Ending in good order says this, however fast it is.
        assert!(!said.out.contains("Cancelled"), "it did not quit at once: {}", said.out);
        p.nothing_left();
        assert_eq!(p.loaded(), 0);
    }
}

#[test]
fn a_killed_run_is_shown_as_such() {
    let p = Place::new(9);
    p.fault("b", "commit_hang_before");
    let mut child = p.start(&["run", "p.yaml"]);
    wait_for(|| {
        std::fs::read_to_string(p.path("b/fault-commit_hang_before")).is_ok_and(|n| n == "0")
    });
    has(&p.elver(&["status"]).code(0).out, &["running"]);
    has(&p.elver(&["status", "p.yaml"]).code(0).out, &["p: running"]);
    child.kill().unwrap();
    child.wait().unwrap();
    has(&p.elver(&["status", "p.yaml"]).code(0).out, &["p: interrupted"]);
    let said = p.elver(&["status", "--json"]).code(0).json();
    assert_eq!(said["pipelines"][0]["runs"][0]["status"], "interrupted");
    wait_for(|| p.left().is_empty());
}

#[test]
fn trying_to_connect_again_is_said() {
    let p = Place::new(9);
    for command in ["plan", "run"] {
        p.fault("a", "check");
        let said = p.elver(&[command, "p.yaml"]).code(0);
        let why = "warning: source table: injected check. Trying again in 1.0 s";
        has(&said.err, &[why]);
    }
}

#[test]
fn one_database_on_both_ends_is_explained_if_it_opens_only_once() {
    let p = Place::new(9);
    p.write("a/exclusive-check", "");
    p.write("p.yaml", "from: { table: { dir: a } }\nto: { table: { dir: a } }\nstreams: [t]\n");
    let why = "source and destination are the same table database";
    has(&p.elver(&["check", "p.yaml"]).code(2).out, &[why]);
    has(&p.elver(&["plan", "p.yaml"]).code(2).err, &[why]);
    p.nothing_left();
}

#[test]
fn one_ctrl_c_is_enough_for_a_stuck_connector_in_every_command() {
    let p = Place::new(9);
    p.fault("a", "read_freeze");
    let child = p.start(&["preview", "p.yaml"]);
    wait_for(|| std::fs::read_to_string(p.path("a/fault-read_freeze")).is_ok_and(|n| n == "0"));
    signal(&child, Signal::INT);
    has(&finish(child).code(130).err, &["Cancelled."]);
    p.nothing_left();

    // A connector that never says hello.
    std::fs::create_dir(p.path("bin")).unwrap();
    std::os::unix::fs::symlink("/bin/sleep", p.path("sleep")).unwrap();
    p.write("bin/elver-connector-mute", "#!/bin/sh\nexec sleep 600\n");
    let mode = std::os::unix::fs::PermissionsExt::from_mode(0o755);
    std::fs::set_permissions(p.path("bin/elver-connector-mute"), mode).unwrap();
    p.write("mute.yaml", "from: mute\nto: { table: { dir: b } }\nstreams: all\n");
    for args in [
        &["check", "mute.yaml"][..],
        &["plan", "mute.yaml"],
        &["run", "mute.yaml"],
        &["init", "--from", "mute", "--to", "table"],
        &["connectors"],
    ] {
        let mut c = p.command(args);
        c.env("ELVER_CONNECTORS", p.path("bin"));
        let path = format!("{}:/usr/bin:/bin", connectors().display());
        c.env("PATH", path).process_group(0).stdout(Stdio::piped()).stderr(Stdio::piped());
        let child = c.spawn().unwrap();
        wait_for(|| p.left().iter().any(|c| c.starts_with("sleep")));
        // Only to elver itself, as a service manager may do.
        kill_process(Pid::from_child(&child), Signal::TERM).unwrap();
        finish(child).code(130);
        p.nothing_left();
    }
}

#[test]
fn settings_are_never_shown() {
    let p = Place::new(5);
    std::fs::create_dir(p.path("l")).unwrap();
    // This one logs its password when told to.
    let ledger = |more: &str| {
        let end = format!("{{ ledger: {{ dir: l, password: hunter2{more} }} }}");
        p.write("l.yaml", &format!("from: {end}\nto: {{ table: {{ dir: b }} }}\nstreams: all\n"));
    };
    ledger(", fault: leak_secret");
    for command in ["check", "plan", "run", "preview", "status"] {
        let said = p.elver(&[command, "l.yaml"]);
        assert!(!format!("{}{}", said.out, said.err).contains("hunter2"), "{}", said.err);
    }
    has(&p.elver(&["check", "l.yaml"]).err, &["[ledger] ", "<password>"]);
    ledger(", pasword: hunter3");
    for command in ["check", "plan", "run", "preview", "status"] {
        let said = p.elver(&[command, "l.yaml"]);
        assert!(!format!("{}{}", said.out, said.err).contains("hunter"), "{}", said.err);
    }
}

#[test]
fn a_reader_that_goes_away_is_no_error() {
    let p = Place::new(50);
    p.elver(&["run", "p.yaml"]).code(0);
    for args in [&["status"][..], &["plan", "p.yaml"], &["run", "p.yaml"], &["preview", "p.yaml"]] {
        std::fs::remove_file(p.path("b/target.json")).unwrap_or_default();
        let mut c = p.command(args);
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let (reader, errors) = std::io::pipe().unwrap();
        drop(reader);
        let child = c.stdout(writer).stderr(errors).spawn().unwrap();
        finish(child).code(0);
        if args[0] == "run" {
            assert_eq!(p.loaded(), 50);
        }
    }
    // macOS has none.
    let Ok(full) = std::fs::File::options().write(true).open("/dev/full") else { return };
    let mut c = p.command(&["status"]);
    let said = finish(c.stdout(full).stderr(Stdio::piped()).spawn().unwrap()).code(1);
    has(&said.err, &["cannot write the result"]);
}

/// macOS allows 256 files unless a program asks for more, and connectors inherit what elver may.
#[test]
fn connectors_may_open_many_files() {
    let p = Place::new(0);
    std::fs::create_dir(p.path("bin")).unwrap();
    p.write("bin/elver-connector-count", "#!/bin/sh\nulimit -Sn >count\nexit 3\n");
    let mode = std::os::unix::fs::PermissionsExt::from_mode(0o755);
    std::fs::set_permissions(p.path("bin/elver-connector-count"), mode).unwrap();
    let mut c = Command::new("sh");
    c.args(["-c", "ulimit -Sn 256 && exec \"$0\" connectors count", ELVER]);
    c.current_dir(p.0.path()).env("ELVER_CONNECTORS", p.path("bin"));
    c.stdout(Stdio::null()).stderr(Stdio::null()).status().unwrap();
    let count = std::fs::read_to_string(p.path("count")).unwrap();
    assert!(
        count.trim().parse::<u64>().is_ok_and(|n| n >= 1024) || count == "unlimited\n",
        "{count}"
    );
}

#[test]
fn state_and_relative_paths_belong_to_the_file() {
    let p = Place::new(5);
    let file = p.path("p.yaml");
    let mut c = p.command(&["run", file.to_str().unwrap()]);
    let c = c.current_dir("/").stdout(Stdio::piped()).stderr(Stdio::piped());
    finish(c.spawn().unwrap()).code(0);
    assert_eq!(p.loaded(), 5);
    assert_eq!(std::fs::read_to_string(p.path(".elver/.gitignore")).unwrap(), "*\n");

    has(&p.elver(&["status", "--state", "other.db"]).code(0).out, &["No runs yet"]);
    assert!(!p.path("other.db").exists(), "looking created it");
    p.elver(&["run", "p.yaml", "--state", "other.db"]).code(0);
    let runs = p.elver(&["status", "--json", "--state", "other.db"]).code(0).json();
    assert_eq!(runs["pipelines"][0]["runs"].as_array().unwrap().len(), 1);
    assert_eq!(runs["pipelines"][0]["streams"][0]["holds"], "the whole table");

    // The history can be read where the secrets are not known.
    let text = std::fs::read_to_string(&file).unwrap().replace("dir: b", "dir: \"${GONE}\"");
    p.write("p.yaml", &text);
    has(&p.elver(&["run", "p.yaml"]).code(2).err, &["variable GONE is not set"]);
    has(&p.elver(&["status", "p.yaml"]).code(0).out, &["p: succeeded"]);
}

#[test]
fn machines_get_one_document() {
    let p = Place::new(5);
    assert_eq!(p.elver(&["check", "p.yaml", "--json"]).code(0).json()["source"]["reached"], true);
    let plan = p.elver(&["plan", "p.yaml", "--json"]).code(0).json();
    let stream = &plan["units"][0]["streams"][0];
    assert_eq!((&stream["write"], &stream["key"]), (&json!("replace"), &json!(["id"])));
    let said = p.elver(&["run", "p.yaml", "--json"]).code(0);
    assert_eq!((&said.json()["status"], &said.json()["rows"]), (&json!("succeeded"), &json!(5)));
    assert_eq!(said.err, "");
}

#[test]
fn rows_that_an_append_leaves_for_later_are_never_silent() {
    let p = Place::new(0);
    let source = |unique: bool| {
        let rows = json!([[1, 5, "a"], [2, 7, "b"], [3, 7, "c"]]);
        p.write("a/source.json", &json!({"t": {"rows": rows, "unique": unique}}).to_string());
    };
    source(false);
    p.pipeline(0, "streams:\n  - t: { read: { cursor: at }, write: append }");
    let plan = p.elver(&["plan", "p.yaml"]).code(0);
    has(&plan.out, &["may wait", "newest value", "`write: merge` with a key"]);
    let json = p.elver(&["plan", "p.yaml", "--json"]).code(0).json();
    assert_eq!(json["units"][0]["streams"][0]["newest_may_wait"], true);

    let waits = "rows with the newest at, 7, are not loaded yet";
    let first = p.elver(&["run", "p.yaml"]).code(0);
    has(&first.out, &[waits, "`write: merge` with a key"]);
    has(&first.err, &["1 row", waits]);
    let second = p.elver(&["run", "p.yaml"]).code(0);
    has(&second.out, &["nothing new", waits]);
    assert!(!second.out.contains("up to date"), "{}", second.out);
    let json = p.elver(&["run", "p.yaml", "--json"]).code(0).json();
    let waiting = json!({"column": "at", "value": "7", "certain": true});
    assert_eq!(json["streams"][0]["waiting"], waiting);
    has(&p.elver(&["status", "p.yaml"]).code(0).out, &["everything before at 7"]);
    let status = p.elver(&["status", "p.yaml", "--json"]).code(0).out;
    has(&status, &["\"inclusive\": false"]);

    source(true);
    let all = p.elver(&["run", "p.yaml"]).code(0);
    assert!(p.loaded() == 3 && !all.out.contains("not loaded yet"), "{}", all.out);
    has(&p.elver(&["run", "p.yaml"]).code(0).out, &["up to date"]);
    has(&p.elver(&["status", "p.yaml"]).code(0).out, &["up to at 7"]);

    p.pipeline(0, "streams:\n  - t: { read: { cursor: at }, write: merge }");
    let merge = p.elver(&["plan", "p.yaml"]).code(0);
    assert!(!merge.out.contains("may wait"), "{}", merge.out);
}

#[test]
fn preview_finds_streams_and_reports_trouble() {
    let p = Place::new(3);
    has(&p.elver(&["preview", "p.yaml"]).code(0).out, &["All 3 rows in t."]);
    has(&p.elver(&["preview", "p.yaml", "x"]).code(2).err, &["no stream \"x\"", "streams: t"]);
    p.pipeline(0, "streams: [t: { columns: [id] }]");
    let said = p.elver(&["preview", "p.yaml"]).code(0);
    assert!(!said.out.contains("v1"), "{}", said.out);
    // A source that dies must not look like one that had no more rows.
    p.fault("a", "read_exit");
    let said = p.elver(&["preview", "p.yaml"]).code(1);
    has(&said.err, &["source table: connector exited", "next: "]);
    p.source(1, |_| "\x1b[2Jred".into());
    p.pipeline(0, "streams: all");
    let said = p.elver(&["preview", "p.yaml"]).code(0);
    has(&said.out, &["\\u{1b}[2Jred"]);
    p.nothing_left();
}

/// The cells of a line that starts with `first`.
#[track_caller]
fn cells<'a>(text: &'a str, first: &str) -> Vec<&'a str> {
    let lines = text.lines().map(|l| l.split_whitespace().collect::<Vec<_>>());
    lines
        .into_iter()
        .find(|l| l.first() == Some(&first))
        .unwrap_or_else(|| panic!("no line {first:?} in:\n{text}"))
}

#[test]
fn connectors_lists_what_each_installed_one_can_do() {
    let p = Place::new(0);
    let said = p.elver(&["connectors"]).code(0);
    let head = cells(&said.out, "connector");
    assert_eq!(head[2..], ["full", "cursor", "resume", "append", "replace", "merge"]);
    assert_eq!(cells(&said.out, "fake")[2..], ["yes", "no", "no", "yes", "yes", "no"]);
    assert_eq!(cells(&said.out, "ledger")[2..], ["yes"; 6]);
    has(&said.out, &["elver connectors fake"]);
    p.nothing_left();
}

#[test]
fn connectors_explains_one_in_detail() {
    let p = Place::new(0);
    let out = p.elver(&["connectors", "fake"]).code(0).out;
    assert_eq!(cells(&out, "read")[..3], ["read", "full", "yes"]);
    has(&out, &["generated rows never change", "only totals are kept"]);
    has(
        &out,
        &["rows", "How many rows to generate", "required", "Rows per batch; 1000 if left out"],
    );
    assert!(!out.contains("ledger"));
    p.nothing_left();
}

#[test]
fn connectors_gives_machines_the_same_facts() {
    let p = Place::new(0);
    let all = p.elver(&["connectors", "--json"]).code(0).json();
    let names: Vec<_> = all["connectors"].as_array().unwrap().iter().map(|c| &c["name"]).collect();
    assert_eq!(names, ["fake", "ledger", "table"]);
    let one = p.elver(&["connectors", "fake", "--json"]).code(0).json();
    assert_eq!(one["connectors"].as_array().unwrap().len(), 1);
    let fake = &one["connectors"][0];
    assert_eq!(fake["read"]["full"], json!({"supported": true}));
    let no = json!({"supported": false, "why": "only totals are kept"});
    assert_eq!(fake["write"]["merge"], no);
    assert_eq!(fake["source_settings"][0]["name"], "rows");
}

#[test]
fn connectors_that_are_missing_or_broken_are_explained() {
    let p = Place::new(0);
    let said = p.elver(&["connectors", "oracle"]).code(2);
    has(&said.err, &["elver-connector-oracle was not found", "found: fake, ledger, table"]);
    assert_eq!(said.out, "");

    std::fs::create_dir(p.path("bin")).unwrap();
    p.write("bin/elver-connector-broken", "#!/bin/sh\nexit 3\n");
    let mode = std::os::unix::fs::PermissionsExt::from_mode(0o755);
    std::fs::set_permissions(p.path("bin/elver-connector-broken"), mode).unwrap();
    let broken = |args: &[&str]| {
        let mut c = p.command(args);
        c.env("ELVER_CONNECTORS", p.path("bin")).stdout(Stdio::piped()).stderr(Stdio::piped());
        finish(c.spawn().unwrap())
    };
    let said = broken(&["connectors"]).code(1);
    assert_eq!(cells(&said.out, "ledger")[2..], ["yes"; 6], "the others are still shown");
    has(&said.err, &["failed:", "broken", "next: "]);
    broken(&["connectors", "broken"]).code(1);
    let said = broken(&["connectors", "--json"]).code(1).json();
    assert_eq!(said["status"], "failed");
    assert_eq!(said["connectors"].as_array().unwrap().len(), 2);
    has(said["problems"][0]["what"].as_str().unwrap(), &["broken"]);

    // On its own, as it also looks next to itself.
    std::fs::create_dir(p.path("alone")).unwrap();
    std::fs::copy(ELVER, p.path("alone/elver")).unwrap();
    let mut c = Command::new(p.path("alone/elver"));
    c.arg("connectors").env_remove("ELVER_CONNECTORS").env("PATH", p.path("alone"));
    let said = finish(c.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap()).code(2);
    has(&said.err, &["no connectors were found", "alone (next to elver)", "ELVER_CONNECTORS"]);
    p.nothing_left();
}

/// Runs it in a terminal of `width` columns and returns everything written to it.
fn terminal(p: &Place, args: &[&str], width: u16, env: &[(&str, &str)]) -> String {
    use rustix::pty::{grantpt, openpt, ptsname, unlockpt, OpenptFlags};
    let main = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).unwrap();
    grantpt(&main).unwrap();
    unlockpt(&main).unwrap();
    let name = ptsname(&main, vec![]).unwrap().into_string().unwrap();
    let side = std::fs::File::options().read(true).write(true).open(name).unwrap();
    // macOS knows no size before this side is open.
    let size = rustix::termios::Winsize { ws_row: 24, ws_col: width, ws_xpixel: 0, ws_ypixel: 0 };
    rustix::termios::tcsetwinsize(&side, size).unwrap();
    let mut c = p.command(args);
    c.envs(env.iter().copied()).stdout(side.try_clone().unwrap()).stderr(side);
    let child = c.spawn().unwrap();
    drop(c); // Its copies of the terminal would keep the end from coming.
    let reader = std::thread::spawn(move || {
        let (mut main, mut all, mut buf) = (std::fs::File::from(main), vec![], [0; 4096]);
        while let Ok(n @ 1..) = main.read(&mut buf) {
            all.extend_from_slice(&buf[..n]);
        }
        String::from_utf8(all).unwrap()
    });
    if args.contains(&"--follow") {
        wait_for(|| p.loaded() > 0);
        std::thread::sleep(Duration::from_millis(500));
        kill_process(Pid::from_child(&child), Signal::TERM).unwrap();
    }
    finish(child).code(0);
    reader.join().unwrap()
}

const FOLLOW: &str = "streams: [t: { read: { cursor: at }, write: append }]";

#[test]
fn following_goes_on_until_it_is_stopped() {
    for (how, as_json) in [(Signal::INT, false), (Signal::TERM, true)] {
        let p = Place::new(5);
        p.pipeline(0, FOLLOW);
        let mut args = vec!["run", "p.yaml", "--follow", "--every", "1s"];
        args.extend(as_json.then_some("--json"));
        let child = p.start(&args);
        wait_for(|| p.loaded() == 5);
        p.source(8, |i| format!("v{i}"));
        wait_for(|| p.loaded() == 8);
        let status = || p.elver(&["status", "p.yaml"]).code(0).out;
        wait_for(|| status().starts_with("p: following, last looked just now"));
        let looked = p.elver(&["status", "--json"]).json()["pipelines"][0]["runs"][0].clone();
        assert!(looked["looked_at"].is_string() && looked["finished_at"].is_null(), "{looked}");
        signal(&child, how);
        let said = finish(child).code(0);
        p.nothing_left();
        has(&status(), &["p: stopped", "succeeded"]);
        if as_json {
            let lines: Vec<Value> =
                said.out.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
            let of = |i: usize| (lines[i]["status"].as_str().unwrap(), lines[i]["rows"].as_u64());
            assert_eq!(lines.len(), 3);
            assert_eq!([of(0), of(1)], [("succeeded", Some(5)), ("succeeded", Some(3))]);
            assert_eq!((of(2), &lines[2]["rounds"]), (("stopped", Some(8)), &json!(2)));
            assert_eq!(lines[1]["streams"][0]["target"], "t");
        } else {
            has(&said.err, &["following t\n", "5 rows in 0", ": t 5\n", ": t 3\n", "Stopping."]);
            assert_eq!(said.err.lines().count(), 5, "{}", said.err);
            has(&said.out, &["Stopped. 8 rows in 2 rounds, "]);
        }
    }
}

#[test]
fn following_can_be_stopped_in_a_load_and_at_once() {
    let p = Place::new(3000);
    p.pipeline(20, FOLLOW);
    let child = p.start(&["run", "p.yaml", "--follow"]);
    wait_for(|| p.left().len() == 3 && p.path("b/target.lock").exists());
    std::thread::sleep(Duration::from_millis(700));
    signal(&child, Signal::TERM);
    has(&finish(child).code(0).out, &["Stopped. 0 rows in 0 rounds"]);
    p.nothing_left();
    assert_eq!(p.loaded(), 0);

    p.pipeline(0, FOLLOW);
    p.fault("b", "commit_hang_before");
    let mut child = p.start(&["run", "p.yaml", "--follow"]);
    let file = p.path("b/fault-commit_hang_before");
    wait_for(|| std::fs::read_to_string(&file).is_ok_and(|n| n == "0"));
    signal(&child, Signal::INT);
    let mut err = BufReader::new(child.stderr.take().unwrap());
    let mut line = String::new();
    while !line.contains("Stopping.") {
        line.clear();
        assert_ne!(err.read_line(&mut line).unwrap(), 0, "it ended without saying so");
    }
    signal(&child, Signal::INT);
    finish(child).code(130);
    p.nothing_left();
}

#[test]
fn following_says_what_it_refuses_and_why_it_ends() {
    let p = Place::new(3);
    let said = p.elver(&["run", "p.yaml", "--follow"]).code(2);
    has(&said.err, &["cannot be followed: t", "cursor: <column>", "destination changed: no"]);
    let said = p.elver(&["run", "p.yaml", "--follow", "--json"]).code(2);
    assert_eq!((said.out.lines().count(), &said.json()["status"]), (1, &json!("failed")));
    has(&p.elver(&["run", "p.yaml", "--every", "5s"]).code(2).err, &["--follow"]);
    has(&p.elver(&["run", "p.yaml", "--follow", "--every", "5"]).code(2).err, &["at least 1s"]);

    p.pipeline(0, FOLLOW);
    p.source(3, |i| if i == 1 { "BAD".into() } else { "good".into() });
    let said = p.elver(&["run", "p.yaml", "--follow"]).code(1);
    has(&said.err, &["failed: t: ", "max_rejected"]);
    has(&said.out, &["Failed. 0 rows in 1 round, "]);
    let said = p.elver(&["run", "p.yaml", "--follow", "--json"]).code(1);
    let last: Value = serde_json::from_str(said.out.lines().last().unwrap()).unwrap();
    assert_eq!(
        (&last["status"], &last["problems"][0]["class"]),
        (&json!("failed"), &json!("bad_rows"))
    );
}

#[test]
fn trouble_while_following_is_said() {
    let p = Place::new(3);
    p.pipeline(0, FOLLOW);
    p.fault("a", "check");
    p.fault("b", "commit_transient");
    let child = p.start(&["run", "p.yaml", "--follow", "--json"]);
    wait_for(|| p.loaded() == 3);
    // Others may use the target while it waits for the next round.
    let lock = std::fs::File::open(p.path("b/target.lock")).unwrap();
    wait_for(|| lock.try_lock().is_ok());
    drop(lock);
    signal(&child, Signal::TERM);
    let said = finish(child).code(0);
    has(&said.err, &["injected check. Trying again in 1.0 s", "t: sink table: injected commit"]);
    let first: Value = serde_json::from_str(said.out.lines().next().unwrap()).unwrap();
    assert_eq!(first["warnings"].as_array().unwrap().len(), 2, "{first}");
}

#[test]
fn a_terminal_shows_one_line_while_following() {
    let p = Place::new(5);
    p.pipeline(0, FOLLOW);
    let text = terminal(&p, &["run", "p.yaml", "--follow"], 100, &[]);
    has(&text, &["\x1b[2K5 rows so far, the last 0:00 ago  waiting", "Stopped\x1b[0m. 5 rows"]);
    assert!(!text.contains("following"), "{text}");
}

#[test]
fn a_terminal_gets_color_a_live_line_and_nothing_too_wide() {
    let p = Place::new(300);
    p.pipeline(20, "streams: [t]");
    let text = terminal(&p, &["run", "p.yaml"], 100, &[]);
    has(&text, &["\x1b[2K", "\x1b[32mLoaded\x1b[0m", "\x1b[2Kt  0%  0 rows"]);
    has(&text, &["╭──", "\x1b[36mt\x1b[0m", "\x1b[32mloaded\x1b[0m"]);
    let text = terminal(&p, &["run", "p.yaml"], 100, &[("NO_COLOR", "1")]);
    assert!(text.contains("╭──"));
    assert!(text.contains("\x1b[2K") && !text.contains("\x1b[3") && !text.contains("\x1b[1"));
    let text = terminal(&p, &["run", "p.yaml"], 100, &[("TERM", "dumb")]);
    assert!(!text.contains('\x1b') && !text.contains('╭'), "{text:?}");
    has(&terminal(&p, &["run", "--help"], 100, &[]), &["\x1b[36m--json\x1b[0m", "mExamples:\x1b"]);
    for args in [&["run", "--help"][..], &["plan", "p.yaml"], &["check", "p.yaml"]] {
        let said = p.elver(args).code(0).out;
        assert!(!said.contains('\x1b') && !said.contains('│'), "not a terminal: {said}");
    }

    let text = terminal(&p, &["connectors"], 100, &[]);
    has(&text, &["╭──", "\x1b[36mfake\x1b[0m", "\x1b[32myes\x1b[0m", "\x1b[33mno\x1b[0m"]);

    p.pipeline(0, "streams: [t]");
    p.source(9, |i| format!("a long value that needs more room than there is {i}"));
    let env = [("NO_COLOR", "1")];
    for args in [
        &["check", "p.yaml"][..],
        &["run", "p.yaml"],
        &["plan", "p.yaml"],
        &["preview", "p.yaml"],
        &["status"],
        &["status", "p.yaml"],
        &["connectors"],
        &["connectors", "fake"],
    ] {
        let text = terminal(&p, args, 44, &env);
        for line in text.split(['\n', '\r']) {
            let line = line.trim_start_matches("\x1b[2K");
            assert!(line.chars().count() <= 44, "{line:?} in {text}");
        }
    }
}

#[test]
fn saved_rows_can_only_be_asked_for_if_they_are_saved() {
    let p = Place::new(5);
    let said = p.elver(&["errors", "p.yaml", "t"]).code(2);
    has(&said.err, &["the bad rows of t are not saved", "errors: true"]);
    p.pipeline(0, "streams: [t]\nsettings: { errors: true }");
    let said = p.elver(&["errors", "p.yaml", "x"]).code(2);
    has(&said.err, &["the file has no stream \"x\""]);
    let said = p.elver(&["errors", "p.yaml", "t"]).code(2);
    has(&said.err, &["no bad rows are saved in t_errors", "the next run"]);
}

/// A pipeline into the ledger, whose log is what it can read back: tables with their rows.
fn read_back(p: &Place, streams: &str, tables: &[(&str, Value, Vec<Value>)]) {
    let mut log = json!({"first": 0, "tables": {}, "base": {}, "events": []});
    for (name, schema, rows) in tables {
        log["tables"][name] = json!({"schema": schema, "key": []});
        log["base"][name] = rows.iter().map(|r| json!({"row": r})).collect();
    }
    let _ = std::fs::create_dir(p.path("l"));
    p.write("l/log.json", &log.to_string());
    let ends = "from: { table: { dir: a } }\nto: { ledger: { dir: l } }";
    p.write("e.yaml", &format!("{ends}\nstreams: {streams}\nsettings: {{ errors: true }}\n"));
}

fn bad_row(source: &str, format: &str, header: Option<&str>, raw: Option<&str>) -> Value {
    let text = |t: Option<&str>| t.map_or(json!("Null"), |t| json!({ "Text": t }));
    json!([
        {"Text": "1"}, {"Text": "run"}, {"Int": 0}, {"Text": source}, {"Int": 2}, "Null",
        {"Text": "odd"}, text(raw), {"Text": format}, text(header)
    ])
}

#[test]
fn saved_rows_come_back_as_the_file_they_were() {
    let p = Place::new(0);
    let schema = json!(errors_schema());
    let saved = |rows: &[Value]| read_back(&p, "[t]", &[("t_errors", schema.clone(), rows.into())]);
    let head = Some("id,v");
    let (one, two) = (
        bad_row("a.csv", "csv", head, Some("1,x")),
        bad_row("a.csv", "csv", head, Some("2,\"y\nz\"")),
    );
    saved(&[one.clone(), two, bad_row("a.csv", "csv", head, None)]);
    let said = p.elver(&["errors", "e.yaml", "t"]).code(0);
    assert_eq!(said.out, "id,v\n1,x\n2,\"y\nz\"\n");
    has(&said.err, &["2 bad rows from t_errors. Of 1 more row, the content is not saved."]);

    // Rows of files with other columns would make a file that nothing can read.
    saved(&[one, bad_row("b.csv", "csv", Some("v,id\n"), Some("x,3"))]);
    let said = p.elver(&["errors", "e.yaml", "t"]).code(2);
    has(&said.err, &["different columns, such as those of a.csv and b.csv", "--source"]);
    assert_eq!(said.out, "");
    let said = p.elver(&["errors", "e.yaml", "t", "--source", "b.csv"]).code(0);
    assert_eq!(said.out, "v,id\nx,3\n");
    let said = p.elver(&["errors", "e.yaml", "t", "--source", "c.csv"]).code(0);
    assert!(said.out.is_empty() && said.err.contains("0 bad rows from t_errors"), "{}", said.err);

    // Each JSON object needs a line, and what is not text was saved in digits.
    saved(&[bad_row("a.json", "json", None, Some("{\"id\":\r\n1}"))]);
    assert_eq!(p.elver(&["errors", "e.yaml", "t"]).code(0).out, "{\"id\":  1}\n");
    saved(&[bad_row("a.csv", "csv base64", Some("aWQ="), Some("YQBi"))]);
    assert_eq!(p.elver(&["errors", "e.yaml", "t"]).code(0).out, "id\na\0b\n");
    p.nothing_left();
}

#[test]
fn saved_rows_are_found_by_the_name_of_their_stream() {
    let p = Place::new(0);
    let schema = json!(errors_schema());
    let row = |raw| vec![bad_row("a.csv", "csv", None, Some(raw))];
    // A table of that name with other columns is someone else's.
    let other = json!(Schema { fields: vec![Field::new("id", ColumnType::Text, true)] });
    let tables = [
        ("people_errors", schema.clone(), row("people")),
        ("x_errors", schema.clone(), row("x")),
        ("mine_errors", other, vec![]),
    ];
    let raw = |name: &str| p.elver(&["errors", "e.yaml", name]).code(0).out;
    read_back(&p, "[t: { as: people }]", &tables);
    assert_eq!((&*raw("t"), &*raw("people")), ("people\n", "people\n"));
    has(&p.elver(&["errors", "e.yaml", "x"]).code(2).err, &["the file has no stream \"x\""]);
    // The destination may have no schemas.
    read_back(&p, "[t: { as: main.x }]", &tables);
    assert_eq!((&*raw("t"), &*raw("main.x")), ("x\n", "x\n"));
    read_back(&p, "all", &tables);
    assert_eq!(raw("x"), "x\n");
    let said = p.elver(&["errors", "e.yaml", "mine"]).code(2);
    has(&said.err, &["no bad rows are saved in mine_errors"]);
}

/// "There are none" would be wrong if nobody could look.
#[test]
fn saved_rows_that_cannot_be_reached_are_not_called_missing() {
    let p = Place::new(0);
    read_back(&p, "[t]", &[]);
    let text = std::fs::read_to_string(p.path("e.yaml")).unwrap();
    p.write("e.yaml", &text.replace("dir: l", "dir: l, password: hunter2"));
    let said = p.elver(&["errors", "e.yaml", "t"]).code(2);
    has(&said.err, &["login failed with ***", "correct `to` in the pipeline file"]);
    p.write("l/log.json", "damaged");
    p.write("e.yaml", &text);
    let said = p.elver(&["errors", "e.yaml", "t"]).code(1);
    has(&said.err, &["ledger: ", "make sure that the destination is running"]);
    assert!(!said.err.contains("no bad rows"), "{}", said.err);
}

#[test]
fn preview_names_the_type_of_every_column() {
    let p = Place::new(0);
    use ColumnType::*;
    let types = [
        (Bool, json!({"Bool": true}), "true or false", "true"),
        (Int16, json!({"Int": -1}), "int16", "-1"),
        (Int32, json!({"Int": 2}), "int32", "2"),
        (Float32, json!({"Float": 0.5f64.to_bits()}), "float32", "0.5"),
        (Float64, json!({"Float": 0.25f64.to_bits()}), "float64", "0.25"),
        (Decimal { precision: 9, scale: 2 }, json!({"Decimal": "-1234"}), "decimal(9,2)", "-12.34"),
        (NumericText, json!({"Text": "1e9"}), "decimal", "1e9"),
        (Binary, json!({"Bytes": "01ff"}), "binary", "01ff"),
        (Date, json!({"Int": 1}), "date", "1970-01-02"),
        (Time, json!({"Int": 1_000_000}), "time", "00:00:01"),
        (Timestamp { utc: true }, json!({"Int": 0}), "timestamp, UTC", "1970-01-01"),
        (Timestamp { utc: false }, json!({"Int": 0}), "timestamp", "1970-01-01"),
        (Uuid, json!({"Bytes": "07".repeat(16)}), "uuid", "07070707-0707-0707-0707-070707070707"),
        (Json, json!({"Text": "[1]"}), "json", "[1]"),
    ];
    for (ty, value, name, shown) in types {
        let schema = json!(Schema { fields: vec![Field::new("c", ty, true)] });
        read_back(&p, "all", &[("t", schema, vec![json!([value]), json!(["Null"])])]);
        p.write("t.yaml", "from: { ledger: { dir: l } }\nto: duckdb\nstreams: all\n");
        let out = p.elver(&["preview", "t.yaml"]).code(0).out;
        let mut lines = out.lines().map(str::trim);
        assert_eq!(lines.next(), Some("c"), "{out}");
        assert_eq!(lines.next(), Some(name), "{out}");
        assert!(lines.next().is_some_and(|l| l.starts_with(shown)), "{shown:?} is not in: {out}");
        has(&out, &["All 2 rows in t."]);
    }
}

#[test]
fn plan_says_what_changes_in_the_destination() {
    let p = Place::new(9);
    let append = |columns: &str| {
        p.pipeline(
            0,
            &format!("streams: [t: {{ {columns}read: {{ cursor: at }}, write: append }}]"),
        );
    };
    append("columns: [id, at], ");
    p.elver(&["run", "p.yaml"]).code(0);
    let mut target: Value =
        serde_json::from_str(&std::fs::read_to_string(p.path("b/target.json")).unwrap()).unwrap();
    target["t"]["schema"]["fields"][1] = json!(Field::new("at", ColumnType::Int32, false));
    p.write("b/target.json", &target.to_string());
    append("");
    let said = p.elver(&["plan", "p.yaml"]).code(0);
    let text = said.out.split_whitespace().collect::<Vec<_>>().join(" ");
    has(&text, &["alter", "widen at to int64, add column v (text)"]);
    let said = p.elver(&["plan", "p.yaml", "--json"]).code(0).json();
    let stream = &said["units"][0]["streams"][0];
    assert_eq!(stream["alter"].as_array().unwrap().len(), 2);
    assert_eq!(stream["read"], json!({"mode": "cursor", "column": "at"}));

    // Only a replace may lift a rule of the destination, as it makes the table anew.
    p.pipeline(0, "streams: [t]");
    has(&p.elver(&["plan", "p.yaml"]).code(0).out, &["allow null in at"]);
}

#[test]
fn plan_repeats_what_the_file_asks_for() {
    let p = Place::new(9);
    let table = json!({"rows": [[1, 1, "a"]], "unique": true});
    p.write("a/source.json", &json!({"t": table, "u": table}).to_string());
    p.pipeline(0, "streams: [t, u]\nsettings: { together: true, max_rejected: 9 }");
    let said = p.elver(&["plan", "p.yaml"]).code(0);
    has(&said.out, &["2 streams from table to table", "read from one moment", "up to 9"]);
    assert_eq!(said.out.matches("you allowed that many").count(), 1, "said once for both");
    p.pipeline(0, "streams: [t]\nsettings: { max_rejected: 2% }");
    has(&p.elver(&["plan", "p.yaml"]).code(0).out, &["up to 2%"]);
    p.pipeline(0, "streams: [t, \"*\"]");
    let said = p.elver(&["check", "p.yaml"]).code(0);
    has(&said.out, &["1 stream and all others that match"]);

    // Two loads into one table would each undo the other.
    p.write("a/source.json", &json!({"t": table, "t_errors": table}).to_string());
    p.pipeline(0, "streams: [t: { errors: true }, t_errors]");
    for command in ["plan", "run"] {
        let said = p.elver(&[command, "p.yaml"]).code(2);
        has(&said.err, &["would be saved in \"t_errors\"", "give each its own name"]);
    }
    assert_eq!(p.loaded(), 0);
}

#[test]
fn filters_are_checked_and_shown_before_anything_moves() {
    let p = Place::new(9);
    p.pipeline(0, "streams: [t: { from: { where: oops } }]");
    has(&p.elver(&["check", "p.yaml"]).code(2).out, &["t: no such condition", "correct `from`"]);
    has(&p.elver(&["plan", "p.yaml"]).code(2).err, &["no such condition"]);
    p.pipeline(0, "streams: [t: { from: { where: id < 4 } }]");
    has(&p.elver(&["check", "p.yaml"]).code(0).out, &["table can be reached"]);
    let said = p.elver(&["plan", "p.yaml"]).code(0);
    has(&said.out, &["where", "id < 4", "only rows for which this is true are read"]);
    p.elver(&["run", "p.yaml"]).code(0);
    assert_eq!(p.loaded(), 4);
    p.pipeline(0, "streams: [t]");
    let plan = p.elver(&["plan", "p.yaml", "--json"]).code(0).json();
    let s = &plan["units"][0]["streams"][0];
    let shown = (&s["where"], &s["where_changed"], &s["last_where"]);
    assert_eq!(shown, (&Value::Null, &json!(true), &json!("id < 4")));
}

#[test]
fn whether_changes_can_be_read_is_known_before_anything_moves() {
    let p = Place::new(9);
    p.pipeline(0, "streams: [t: { read: resume }]");
    p.write("a/fault-forgets", "9");
    has(&p.elver(&["check", "p.yaml"]).code(2).out, &["t: it remembers no changes"]);
    p.pipeline(0, "streams: [t]");
    p.elver(&["check", "p.yaml"]).code(0);
}

#[test]
fn a_commit_nobody_can_confirm_is_reported_as_unknown() {
    let p = Place::new(9);
    p.fault("b", "commit_exit_after");
    p.fault("b", "lookup");
    let said = p.elver(&["run", "p.yaml"]).code(1);
    has(&said.err, &["destination changed: unknown"]);
    let said = p.elver(&["status", "p.yaml"]).code(0);
    has(&said.out, &["destination changed: unknown"]);
    let said = p.elver(&["status", "p.yaml", "--json"]).code(0).json();
    let stream = &said["pipelines"][0]["runs"][0]["streams"][0];
    assert_eq!(stream["destination_changed"], "unknown");

    // The next run finds out.
    p.elver(&["run", "p.yaml"]).code(0);
    assert_eq!(p.loaded(), 9);

    let p = Place::new(9);
    p.fault("b", "commit_exit_after");
    p.fault("b", "lookup");
    let said = p.elver(&["run", "p.yaml", "--json"]).code(1).json();
    assert_eq!(said["streams"][0]["failure"]["destination_changed"], "unknown");
}

#[test]
fn places_that_cannot_be_written_or_read_are_named() {
    let p = Place::new(5);
    let said = p.elver(&["init", "gone/x.yaml", "--from", "table", "--to", "table"]).code(2);
    has(&said.err, &["cannot write gone/x.yaml", "choose a directory that exists"]);

    p.write(".elver", "in the way");
    let said = p.elver(&["run", "p.yaml"]).code(2);
    has(&said.err, &["cannot create", ".elver", "--state"]);
    let said = p.elver(&["run", "p.yaml", "--json"]).code(2).json();
    assert_eq!(said["status"], "failed");
    has(said["problems"][0]["what"].as_str().unwrap(), &["cannot create"]);
    assert_eq!(p.loaded(), 0);

    p.write("other.db", &"this is no history ".repeat(99));
    let said = p.elver(&["status", "--state", "other.db"]).code(2);
    has(&said.err, &["other.db", "or name another with --state"]);
}

#[test]
fn what_to_type_next_can_be_typed() {
    let p = Place::new(5);
    let text = std::fs::read_to_string(p.path("p.yaml")).unwrap();
    p.write("it's mine.yaml", &text);
    let said = p.elver(&["check", "it's mine.yaml"]).code(0);
    has(&said.out, &[r"elver plan 'it'\''s mine.yaml'"]);
    let said = p.elver(&["init", "it's new.yaml", "--to", "table"]).code(2);
    let next = r"elver init 'it'\''s new.yaml' --from postgres --to table";
    has(&said.err, &["the source is missing", next]);
}

#[test]
fn many_streams_and_many_bad_rows_are_summed_up() {
    let p = Place::new(0);
    let rows: Vec<_> = (0..60).map(|i| (i, i, if i % 2 == 0 { "BAD" } else { "x" })).collect();
    let tables = (10..24).map(|i| (format!("t{i}"), json!({"rows": rows, "unique": true})));
    p.write("a/source.json", &Value::Object(tables.collect()).to_string());
    p.pipeline(0, "streams: all\nsettings: { max_rejected: 50% }");
    let said = p.elver(&["preview", "p.yaml", "-n", "3"]).code(0);
    has(&said.out, &["3 rows of about 60 in t10", "Other streams to preview: t11,", "and 3 more"]);
    p.pipeline(0, "streams: [t10]\nsettings: { max_rejected: 50% }");
    let said = p.elver(&["run", "p.yaml"]).code(0);
    has(&said.out, &["t10: 30 rows rejected", "\n  and 20 more\n"]);
}

#[test]
fn columns_that_do_not_fit_on_a_terminal_are_named() {
    let p = Place::new(0);
    let field = |i| Field::new(format!("column{i}"), ColumnType::Int64, true);
    let schema = json!(Schema { fields: (0..9).map(field).collect() });
    let row: Vec<_> = (0..9).map(|i| json!({ "Int": i })).collect();
    read_back(&p, "all", &[("t", schema, vec![json!(row)])]);
    p.write("t.yaml", "from: { ledger: { dir: l } }\nto: duckdb\nstreams: all\n");
    let text = terminal(&p, &["preview", "t.yaml"], 44, &[("NO_COLOR", "1")]);
    has(&text, &["column0", "Too wide to show here:", "column8"]);
}

#[test]
fn what_is_beta_in_storage_is_said_and_its_secrets_are_hidden() {
    let p = Place::new(5);
    p.pipeline(
        0,
        "streams: [t]\nstorage: { s3://lake: { access_key_id: me-1, secret_access_key: hunter2 } }",
    );
    let elver = |args: &[&str], uses: bool| {
        let mut c = p.command(args);
        if uses {
            c.env("TABLE_STORAGE", "files");
        }
        finish(c.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap())
    };
    let said = elver(&["check", "p.yaml"], false).code(2);
    has(&said.out, &["storage", "neither the source table", "correct `storage`"]);
    let said = elver(&["plan", "p.yaml"], false).code(2);
    has(&said.err, &["neither the source table"]);
    elver(&["check", "p.yaml"], true).code(0);
    elver(&["preview", "p.yaml"], true).code(0);
    elver(&["run", "p.yaml"], true).code(0);
    has(&elver(&["connectors", "table"], true).code(0).out, &["Azure", "MinIO", "beta"]);

    let to = "to: { table: { dir: b, note: \"s3://lake/{stream}\", refuse: \"no hunter2\" } }";
    let text = std::fs::read_to_string(p.path("p.yaml")).unwrap();
    p.write("p.yaml", &text.replace("to: { table: { dir: b } }", to));
    let said = elver(&["plan", "p.yaml"], true);
    assert!(!said.err.contains("hunter2"), "{}", said.err);
    let text = std::fs::read_to_string(p.path("p.yaml")).unwrap();
    p.write("p.yaml", &text.replace(", refuse: \"no hunter2\"", ""));
    let said = elver(&["plan", "p.yaml"], true).code(0);
    has(&said.out, &["store", "s3://lake", "NOT IN ONE STEP"]);
}
