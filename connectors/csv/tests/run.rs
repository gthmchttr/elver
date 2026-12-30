//! The setting `run` with the real `elver`. All file connectors get it from core/files, so what is
//! shown here holds for them too.

use elver_sdk::protocol::Role;
use elver_testkit::driver;
use elver_testkit::files::elver;
use serde_json::json;
use std::fs::{self, File};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};
use tempfile::{tempdir, TempDir};

const CONNECTOR: &str = env!("CARGO_BIN_EXE_elver-connector-csv");
const ROWS: &str = "id,name\n1,a\n2,b\n3,\n";
const SECRET: &str = "hunter2-swordfish";

/// A folder with `in.csv`, where programs write a line to `runs` each time they run.
struct Place(TempDir);

struct Said {
    code: Option<i32>,
    out: String,
    err: String,
}

impl Said {
    fn code(self, code: i32) -> Self {
        assert_eq!(self.code, Some(code), "{}{}", self.out, self.err);
        self
    }
    fn says(self, texts: &[&str]) -> Self {
        for text in texts {
            let there = self.err.contains(text) || self.out.contains(text);
            assert!(there, "{text:?} is not in: {}{}", self.out, self.err);
        }
        self
    }
}

impl From<Output> for Said {
    fn from(o: Output) -> Self {
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
        Self { code: o.status.code(), out: text(&o.stdout), err: text(&o.stderr) }
    }
}

/// `run` with this script, for a pipeline file, where `$$` is a `$`.
fn sh(script: &str) -> String {
    let script = script.replace('$', "$$");
    format!("run: {}", json!(["sh", "-c", format!("echo x >> runs; {script}")]))
}

impl Place {
    fn new() -> Self {
        let p = Self(tempdir().unwrap());
        p.put("in.csv", ROWS);
        p
    }
    fn path(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }
    fn put(&self, name: &str, text: &str) {
        fs::write(self.path(name), text).unwrap();
    }
    fn get(&self, name: &str) -> String {
        fs::read_to_string(self.path(name)).unwrap_or_default()
    }
    /// How often a program was run since this was last asked.
    fn runs(&self) -> usize {
        let runs = self.get("runs").lines().count();
        let _ = fs::remove_file(self.path("runs"));
        runs
    }
    fn pipeline(&self, from: &str, to: &str, streams: &str) {
        let text = format!(
            "from: {{ csv: {{ {from} }} }}\nto: {{ csv: {{ {to} }} }}\nstreams: {streams}\n"
        );
        self.put("p.yaml", &text);
    }
    /// From a program to `out.csv`.
    fn source(&self, script: &str, more: &str) {
        self.pipeline(&format!("{}{more}", sh(script)), "path: out.csv", "[output]");
    }
    /// From `in.csv` to a program.
    fn sink(&self, script: &str, more: &str) {
        self.pipeline("path: in.csv", &format!("{}{more}", sh(script)), "[in]");
    }
    fn command(&self, command: &str) -> Command {
        let mut c = Command::new(elver(CONNECTOR));
        c.args([command, "p.yaml"]).current_dir(self.0.path()).stdin(Stdio::null());
        c.env("ELVER_CONNECTORS", Path::new(CONNECTOR).parent().unwrap());
        c.env("TOKEN", SECRET).stdout(Stdio::piped()).stderr(Stdio::piped());
        c
    }
    fn elver(&self, command: &str) -> Said {
        self.command(command).output().unwrap().into()
    }
    /// Starts a run, and waits until its program has written its number to the file `pid`.
    fn begin(&self) -> (Child, u32) {
        let _ = fs::remove_file(self.path("pid"));
        let mut run = self.command("run").process_group(0).spawn().unwrap();
        let until = Instant::now() + Duration::from_secs(20);
        while !self.get("pid").ends_with('\n') && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
        let Ok(pid) = self.get("pid").trim().parse() else {
            run.kill().unwrap();
            panic!("the program did not start: {}", run.wait().unwrap());
        };
        (run, pid)
    }
}

fn kill(signal: &str, pid: u32) {
    assert!(Command::new("kill").args([signal, &pid.to_string()]).status().unwrap().success());
}

/// Whether a process is still running, which one that nobody has waited for is not.
fn alive(pid: u32) -> bool {
    let o = Command::new("ps").args(["-o", "stat=", "-p", &pid.to_string()]).output().unwrap();
    let state = String::from_utf8_lossy(&o.stdout).trim().to_string();
    !state.is_empty() && !state.starts_with('Z')
}

fn ends(pid: u32) {
    let until = Instant::now() + Duration::from_secs(10);
    while alive(pid) {
        assert!(Instant::now() < until, "{pid} is still running");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The connector that has started a program.
fn parent(pid: u32) -> u32 {
    let o = Command::new("ps").args(["-o", "ppid=", "-p", &pid.to_string()]).output().unwrap();
    String::from_utf8_lossy(&o.stdout).trim().parse().unwrap()
}

#[test]
fn what_a_program_prints_is_loaded_and_each_command_runs_it_once_or_not_at_all() {
    let p = Place::new();
    p.source("cat in.csv; echo working >&2", "");
    p.elver("check").code(0);
    assert_eq!(p.runs(), 0);
    p.elver("plan").code(0).says(&["about 3"]);
    assert_eq!(p.runs(), 1);
    p.elver("preview").code(0).says(&["name"]);
    assert_eq!(p.runs(), 1);
    p.elver("run").code(0).says(&["Loaded 1 stream"]);
    assert_eq!((p.runs(), p.get("out.csv")), (1, ROWS.into()));

    // Settings, variables, a name for the stream, compressed output and a wide enough timeout.
    let script = "sed s/a/$WHO$N/ in.csv | gzip";
    let from = format!("{}, env: {{ WHO: ann, N: 7 }}, timeout: 5m, stream: people", sh(script));
    p.pipeline(&from, "path: \"{stream}.csv\"", "[people]");
    p.elver("run").code(0);
    assert_eq!(p.get("people.csv"), ROWS.replace("name", "nann7me").replace(",a", ",ann7"));
    // Something else of the pipeline may still come from a file.
    let own = format!("[in, made: {{ from: {{ {} }} }}]", sh("cat in.csv"));
    p.pipeline("path: .", "path: \"to/{stream}.csv\"", &own);
    p.elver("run").code(0);
    assert_eq!((p.get("to/made.csv"), p.get("to/in.csv")), (ROWS.into(), ROWS.into()));
}

#[test]
fn a_program_that_fails_half_way_loads_nothing_and_is_not_run_again() {
    let p = Place::new();
    p.put("out.csv", "old\n");
    for (script, more, why) in [
        ("cat in.csv; echo no quota >&2; exit 3", "", &["exit code 3", "no quota"][..]),
        ("cat in.csv; kill -9 $$", "", &["ended by signal 9"]),
        ("cat in.csv; sleep 60", ", timeout: 1s", &["took longer than 1 s"]),
        ("true", "", &["printed nothing"]),
        // Elver cannot know whether more would have come.
        ("sleep 60 & cat in.csv", "", &["still has its output open"]),
    ] {
        p.source(script, more);
        let began = Instant::now();
        p.elver("run").code(1).says(why).says(&["changed: no"]);
        assert!(began.elapsed() < Duration::from_secs(15), "{script}: {:?}", began.elapsed());
        assert_eq!((p.runs(), p.get("out.csv")), (1, "old\n".into()), "{script}");
    }
}

#[test]
fn a_program_that_is_not_there_is_noticed_early() {
    let p = Place::new();
    let missing = ["run: [no-such-program]", "run: [./gone.sh]", "run: [ls], env: { PATH: /gone }"];
    for (run, why) in missing.iter().zip(["is not in PATH", "cannot be started", "is not in PATH"])
    {
        p.pipeline(run, "path: out.csv", "[output]");
        p.elver("check").code(2).says(&[why]);
        p.elver("run").code(2).says(&[why]);
        p.pipeline("path: in.csv", run, "[in]");
        p.elver("check").code(2).says(&[why]);
    }
    p.put("bad.sh", "#!/no/such/shell\n");
    Command::new("chmod").args(["+x", "bad.sh"]).current_dir(p.0.path()).status().unwrap();
    p.pipeline("path: in.csv", "run: [./bad.sh]", "[in]");
    p.elver("run").code(1).says(&["cannot start the program", "nothing was done", "changed: no"]);
}

#[test]
fn a_retry_reads_the_same_output_again() {
    let p = Place::new();
    p.source("cat in.csv", "");
    p.elver("run").code(0);
    assert_eq!(p.runs(), 1);
    let lock = File::open(p.path(".elver/out.csv/lock")).unwrap();
    lock.lock().unwrap();
    p.put("in.csv", &format!("{ROWS}4,d\n"));
    let run = p.command("run").spawn().unwrap();
    // Until it has tried at least once.
    std::thread::sleep(Duration::from_millis(1500));
    lock.unlock().unwrap();
    let said: Said = run.wait_with_output().unwrap().into();
    said.code(0).says(&["Trying again"]);
    assert_eq!((p.runs(), p.get("out.csv")), (1, format!("{ROWS}4,d\n")));
}

#[test]
fn output_that_does_not_fit_stops_the_program() {
    let p = Place::new();
    p.source("cat in.csv; exec yes 4,d", "");
    let mut c = p.command("run");
    // A limit on the size of files is as good as a full disk.
    let (program, home) = (elver(CONNECTOR), p.0.path());
    let mut limited = Command::new("sh");
    limited.args(["-c", "trap '' XFSZ; ulimit -f 2000; exec \"$0\" run p.yaml"]).arg(program);
    limited.envs(c.get_envs().filter_map(|(k, v)| Some((k, v?)))).current_dir(home);
    let said: Said = limited.stdin(Stdio::null()).output().unwrap().into();
    said.code(1).says(&["needs room for all of it", "TMPDIR"]);
    assert_eq!(p.runs(), 1);
    c.env("TMPDIR", p.path("gone"));
    Said::from(c.output().unwrap()).code(1);
    assert_eq!(p.runs(), 0);
}

#[test]
fn a_secret_is_shown_nowhere() {
    let p = Place::new();
    let env = ", env: { TOKEN: \"${TOKEN}\", KEY: \"first line\\nsecond line\\n\", PIN: 48151 }";
    let leak = "echo \"no $TOKEN $PIN\" >&2; echo \"$KEY\" | tail -n 2 >&2";
    // An argument is not declared secret, but is hidden as well.
    let told = format!("run: [sh, -c, {}, \"${{TOKEN}}\"]{env}", json!("echo \"$0\" >&2; exit 1"));
    for source in [true, false] {
        let failing = format!("{leak}; cat > /dev/null; exit 1");
        let run = format!("{}{env}", sh(&failing));
        for run in [&run, &told] {
            let (from, to) =
                if source { (&**run, "path: out.csv") } else { ("path: in.csv", &**run) };
            p.pipeline(from, to, if source { "[output]" } else { "[in]" });
            for (command, json) in [("run", false), ("run", true), ("plan", false), ("check", true)]
            {
                let mut c = p.command(command);
                if json {
                    c.arg("--json");
                }
                let said: Said = c.output().unwrap().into();
                for hidden in [SECRET, "second line", "48151"] {
                    assert!(!format!("{}{}", said.out, said.err).contains(hidden), "{}", said.err);
                }
                if command == "run" {
                    said.code(1).says(&["exit code 1"]);
                }
            }
        }
    }
    p.elver("status").code(0);
    let mut found = Command::new("grep");
    found.args(["-rlaE", &format!("{SECRET}|second line|48151"), "."]);
    let found = found.current_dir(p.0.path()).output().unwrap();
    // The pipeline file itself has two of them.
    assert_eq!(String::from_utf8_lossy(&found.stdout), "./p.yaml\n");
}

#[test]
fn a_program_gets_all_rows_as_its_input() {
    let p = Place::new();
    p.sink("cat > got; echo done; echo noise >&2", "");
    let said = p.elver("run").code(0).says(&["Loaded 1 stream"]);
    assert!(!said.out.contains("done"), "{}", said.out);
    assert_eq!((p.runs(), p.get("got")), (1, ROWS.into()));
    // Whether it reads all of it is up to the program, and so is what it leaves running.
    p.sink("head -n 1 > got; sleep 3 &", ", compression: none");
    let began = Instant::now();
    p.elver("run").code(0);
    assert_eq!((p.runs(), p.get("got")), (1, "id,name\n".into()));
    assert!(began.elapsed() < Duration::from_secs(3));
    p.elver("plan").code(0).says(&["tried once"]);
    assert_eq!(p.runs(), 0);
    // Each stream has a program of its own.
    p.put("two.csv", "id\n9\n");
    let own = |name: &str| format!("{{ to: {{ {} }} }}", sh(&format!("cat > {name}")));
    let streams = format!("[in: {}, two: {}]", own("a"), own("b"));
    p.pipeline("path: .", "path: out", &streams);
    let _ = fs::remove_file(p.path("runs"));
    p.elver("run").code(0);
    assert_eq!((p.runs(), p.get("a"), p.get("b")), (2, ROWS.into(), "id\n9\n".into()));
}

#[test]
fn a_program_that_fails_after_it_has_acted_is_not_run_again() {
    let p = Place::new();
    for (script, more, why) in [
        ("cat >> got; echo duplicate key >&2; exit 1", "", &["exit code 1", "duplicate key"][..]),
        ("cat >> got; kill -9 $$", "", &["ended by signal 9"]),
        ("cat >> got; sleep 60", ", timeout: 1", &["took longer than 1 s"]),
    ] {
        p.put("got", "");
        p.sink(script, more);
        let said = p.elver("run").code(1).says(why);
        said.says(&["changed: unknown", "check what arrived"]);
        assert_eq!((p.runs(), p.get("got")), (1, ROWS.into()), "{script}");
    }
    p.elver("status").code(0).says(&["unknown"]);
}

#[test]
fn a_timeout_also_ends_what_the_program_has_started() {
    let p = Place::new();
    let stubborn = "trap '' TERM; (trap '' TERM; echo $$ > pid; while :; do sleep 1; done) & \
                    echo $! > child; wait; wait";
    for source in [true, false] {
        if source {
            p.source(stubborn, ", timeout: 1");
        } else {
            p.sink(stubborn, ", timeout: 1");
        }
        let began = Instant::now();
        p.elver("run").code(1).says(&["took longer than 1 s"]);
        assert!(began.elapsed() < Duration::from_secs(12), "{:?}", began.elapsed());
        for file in ["pid", "child"] {
            ends(p.get(file).trim().parse().unwrap());
        }
        assert_eq!(p.runs(), 1);
    }
}

/// Whoever dies during a commit, the program is run once and does not stay.
#[test]
fn a_kill_during_the_commit_never_runs_the_program_again() {
    let p = Place::new();
    p.sink("cat > got; echo $$ > pid; sleep 60; echo late >> got", "");
    for victim in ["connector", "elver", "program"] {
        let (run, program) = p.begin();
        let pid = match victim {
            "connector" => parent(program),
            "elver" => run.id(),
            _ => program,
        };
        kill("-9", pid);
        let said: Said = run.wait_with_output().unwrap().into();
        if victim != "elver" {
            said.code(1).says(&["changed: unknown"]);
        }
        ends(program);
        // What the program got was complete, whoever died.
        assert_eq!((p.runs(), p.get("got")), (1, ROWS.into()), "{victim}");
    }
}

/// Before the commit a retry is right, after it none is. Either way the rows arrive once at most.
#[test]
fn a_kill_at_any_moment_never_sends_the_rows_twice() {
    let p = Place::new();
    p.sink("cat >> got; sleep 0.1", "");
    let mut killed = 0;
    for round in 0..40u64 {
        p.put("got", "");
        let run = p.command("run").spawn().unwrap();
        std::thread::sleep(Duration::from_millis(20 + round * 6));
        if round % 4 == 0 {
            kill("-9", run.id());
        } else {
            let children = Command::new("pgrep").args(["-P", &run.id().to_string()]).output();
            let children = String::from_utf8(children.unwrap().stdout).unwrap();
            if let Some(connector) = children.lines().nth(round as usize % 2) {
                killed += 1;
                let mut kill = Command::new("kill");
                kill.args(["-9", connector]).stderr(Stdio::null()).status().unwrap();
            }
        }
        let said: Said = run.wait_with_output().unwrap().into();
        // One that has just lost its connector may still be at work.
        std::thread::sleep(Duration::from_millis(100));
        let (runs, got) = (p.runs(), p.get("got"));
        assert!(runs <= 1 && ROWS.starts_with(&got), "round {round}: {runs} runs, {got:?}");
        if said.code == Some(0) {
            assert_eq!((runs, &*got), (1, ROWS), "round {round}");
        }
    }
    assert!(killed > 0);
}

#[test]
fn a_connector_that_dies_while_the_program_prints_does_not_run_it_again() {
    let p = Place::new();
    p.put("out.csv", "old\n");
    p.source("cat in.csv; echo $$ > pid; sleep 60", "");
    let (run, program) = p.begin();
    kill("-9", parent(program));
    let said: Said = run.wait_with_output().unwrap().into();
    said.code(1).says(&["is not run twice"]);
    ends(program);
    assert_eq!((p.runs(), p.get("out.csv")), (1, "old\n".into()));
}

#[test]
fn a_cancel_ends_the_program() {
    let p = Place::new();
    for source in [true, false] {
        let script = "echo $$ > pid; trap '' TERM; while :; do sleep 1; done";
        if source {
            p.source(script, "");
        } else {
            p.sink(script, "");
        }
        let (run, program) = p.begin();
        kill("-INT", run.id());
        let said: Said = run.wait_with_output().unwrap().into();
        let said = said.code(130);
        if !source {
            said.says(&["unknown"]);
        }
        ends(program);
        assert_eq!(p.runs(), 1);
    }
}

#[test]
fn what_cannot_work_is_refused_before_any_program_runs() {
    let p = Place::new();
    p.put("two.csv", ROWS);
    let (cat, file) = (sh("cat in.csv"), "path: in.csv");
    let cat = &*cat;
    let and = |more: &str| format!("{cat}, {more}");
    let two = format!("[a: {{ from: {{ {cat} }} }}, b: {{ from: {{ {cat} }} }}]");
    let mixed = format!("[a: {{ from: {{ {cat} }} }}, b: {{ from: {{ path: \"-\" }} }}]");
    for (from, to, streams, why) in [
        (&*and("path: in.csv"), "path: out", "all", "takes the place of"),
        (file, &and("path: \"s3://bucket/x\""), "all", "takes the place of"),
        ("stream: a", "path: out", "all", "missing setting \"path\""),
        ("path: in.csv, timeout: 5", "path: out", "all", "only for a program"),
        (file, "path: out, env: { A: b }", "all", "only for a program"),
        ("run: []", "path: out", "all", "run must be a program"),
        ("run: [[a]]", "path: out", "all", "run must be a program"),
        ("run: ls", "path: out", "all", "must be a list"),
        (&and("env: [a]"), "path: out", "all", "env must look like"),
        (&and("env: { A: [b] }"), "path: out", "all", "env must look like"),
        (&and("env: { \"A=\": b }"), "path: out", "all", "env must look like"),
        (&and("timeout: 0"), "path: out", "all", "timeout must be a time"),
        (&and("timeout: 5 days"), "path: out", "all", "timeout must be a time"),
        ("path: .", "path: out", &two, "a source runs one program"),
        ("path: .", "path: out", &mixed, "from standard input and another from a program"),
        ("path: .", cat, "[in, two]", "a program takes one stream, but in, two"),
        (file, cat, "[in: { read: full, write: append }]", "let the program add the rows"),
        (file, cat, "[in: { errors: true }]", "bad rows cannot be saved here"),
        (file, &and("partition_by: id"), "[in]", "a program gets one"),
        (file, &and("max_file_rows: 5"), "[in]", "a program gets one"),
        (file, &and("max_file_size: 5MB"), "[in]", "a program gets one"),
        ("path: in.csv, key: id", cat, "[in]\nsettings: { profile: large }", "in one commit"),
    ] {
        p.pipeline(from, to, streams);
        let said = p.elver("run");
        assert_eq!(said.code, Some(2), "{from}, {to}, {streams}: {}", said.err);
        said.says(&[why]);
        assert_eq!(p.runs(), 0, "{from}, {to}, {streams}");
    }
    // Which streams there are, only its output tells.
    for streams in ["[output: { write: append }]", "[output: { read: resume }]"] {
        p.pipeline(cat, "path: out", streams);
        p.elver("run").code(2).says(&["a program has no place to continue from"]);
        assert_eq!(p.runs(), 1);
    }
    p.pipeline(file, cat, "[in: { errors: true }]");
    let mut errors = p.command("errors");
    Said::from(errors.arg("in").output().unwrap()).code(2);
    assert_eq!(p.runs(), 0);
}

#[test]
fn output_is_new_each_time_and_a_cursor_leaves_out_what_was_loaded() {
    let p = Place::new();
    let rows = |folder: &str| {
        let files = fs::read_dir(p.path(folder)).unwrap().map(|f| f.unwrap().path());
        let text: String = files.map(|f| fs::read_to_string(f).unwrap()).collect();
        let mut rows: Vec<_> = text.lines().filter(|l| *l != "id,name").map(String::from).collect();
        rows.sort_unstable();
        rows
    };
    let more = |streams: &str| {
        p.put("in.csv", ROWS);
        p.pipeline(&format!("{}, types: {{ id: int }}", sh("cat in.csv")), "path: out", streams);
        p.elver("run").code(0);
        p.put("in.csv", &format!("{ROWS}4,d\n5,e\n"));
        p.elver("run").code(0);
    };
    more("[output: { read: { cursor: id }, write: append }]");
    // The newest value waits, as always.
    assert_eq!(rows("out/output"), ["1,a", "2,b", "3,", "4,d"]);
    fs::remove_dir_all(p.path("out")).unwrap();
    more("[output: { read: full, write: append }]");
    assert_eq!(rows("out/output").len(), 3 + 5);
}

/// Elver 0.1.0 knows nothing of this, and would not keep the output.
#[test]
fn an_older_elver_is_refused() {
    let e = driver::start(CONNECTOR, Role::Source, &json!({ "run": ["ls"] }), &[]).err().unwrap();
    assert!(e.message.contains("needs a newer elver"), "{e}");
}

#[test]
fn a_switch_in_env_leaves_messages_readable() {
    let p = Place::new();
    let env = ", env: { DEBUG: 1, COLOR: false, ON: \"true\", TOKEN: \"${TOKEN}\" }";
    p.source("echo \"step 1 is true, not $TOKEN\" >&2; exit 11", env);
    p.elver("run").code(1).says(&["exit code 11", "step 1 is true, not ***"]);
}
