//! `path: "-"` with the real `elver`, as people use it in a shell. All file connectors get this
//! from core/files, so what is shown here holds for them too.

use elver_sdk::protocol::Role;
use elver_testkit::driver;
use serde_json::json;
use std::fs::{self, File};
use std::io::Read;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};
use tempfile::{tempdir, TempDir};

const CONNECTOR: &str = env!("CARGO_BIN_EXE_elver-connector-csv");
const ROWS: &str = "id,name\n1,a\n2,b\n3,\n";

/// The command, built from this repository.
fn elver() -> &'static Path {
    static PROGRAM: OnceLock<PathBuf> = OnceLock::new();
    PROGRAM.get_or_init(|| {
        let profile = Path::new(CONNECTOR).parent().unwrap();
        let mut build = Command::new(env!("CARGO"));
        build.args(["build", "--locked", "--quiet", "-p", "elver-cli", "--target-dir"]);
        build.arg(profile.parent().unwrap());
        if profile.ends_with("release") {
            build.arg("--release");
        }
        build.current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../core"));
        assert!(build.status().unwrap().success(), "building elver");
        profile.join("elver")
    })
}

/// A folder with `in.csv` and pipelines: `in.yaml` from standard input to `out.csv`, `out.yaml`
/// from `in.csv` to standard output, and `both.yaml`.
struct Place(TempDir);

struct Said {
    code: Option<i32>,
    out: Vec<u8>,
    err: String,
}

impl Said {
    fn code(self, code: i32) -> Self {
        assert_eq!(self.code, Some(code), "{}", self.err);
        self
    }
    fn says(self, texts: &[&str]) -> Self {
        for text in texts {
            assert!(self.err.contains(text), "{text:?} is not in: {}", self.err);
        }
        self
    }
    fn prints(self, out: impl AsRef<[u8]>) -> Self {
        let shown = String::from_utf8_lossy(&self.out);
        assert!(self.out == out.as_ref(), "{:.300}\n{}", shown, self.err);
        self
    }
}

impl From<Output> for Said {
    fn from(o: Output) -> Self {
        let err = String::from_utf8_lossy(&o.stderr).into();
        Self { code: o.status.code(), out: o.stdout, err }
    }
}

impl Place {
    fn new() -> Self {
        let p = Self(tempdir().unwrap());
        p.put("in.csv", ROWS);
        p.pipeline("in.yaml", "path: \"-\"", "path: out.csv", "[stdin]");
        p.pipeline("out.yaml", "path: in.csv", "path: \"-\"", "[in]");
        p.pipeline("both.yaml", "path: \"-\"", "path: \"-\"", "[stdin]");
        p
    }
    fn path(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }
    fn put(&self, name: &str, text: impl AsRef<[u8]>) {
        fs::write(self.path(name), text).unwrap();
    }
    fn get(&self, name: &str) -> String {
        fs::read_to_string(self.path(name)).unwrap()
    }
    fn pipeline(&self, file: &str, from: &str, to: &str, streams: &str) {
        let text = format!(
            "from: {{ csv: {{ {from} }} }}\nto: {{ csv: {{ {to} }} }}\nstreams: {streams}\n"
        );
        self.put(file, text);
    }
    fn command(&self, program: impl AsRef<std::ffi::OsStr>) -> Command {
        let mut c = Command::new(program);
        c.current_dir(self.0.path()).stdin(Stdio::null());
        c.env("ELVER", elver());
        c.env("ELVER_CONNECTORS", Path::new(CONNECTOR).parent().unwrap());
        c
    }
    fn shell(&self, script: &str) -> Said {
        self.command("sh").args(["-c", script]).output().unwrap().into()
    }
    /// Many rows, about 7 MB, and what a load of them writes.
    fn many(&self) -> Vec<u8> {
        let rows = (0..400_000).map(|i| format!("{i},value {i}\n"));
        let text = "id,name\n".to_string() + &rows.collect::<String>();
        self.put("in.csv", &text);
        self.pipeline(
            "out.yaml",
            "path: in.csv",
            "path: \"-\"",
            "[in]\nsettings: { parallelism: 1 }",
        );
        text.into_bytes()
    }
}

#[test]
fn rows_go_through_and_everything_else_is_said_on_stderr() {
    let p = Place::new();
    p.shell("cat in.csv | $ELVER run both.yaml").code(0).prints(ROWS).says(&["Loaded 1 stream"]);
    p.shell("$ELVER run both.yaml --json < in.csv").code(0).prints(ROWS).says(&["\"succeeded\""]);
    p.shell("cat in.csv | $ELVER run in.yaml").code(0);
    assert_eq!(p.get("out.csv"), ROWS);
    // A failure is no result either.
    p.pipeline("bad.yaml", "path: gone.csv", "path: \"-\"", "[gone]");
    p.shell("$ELVER run bad.yaml --json").code(1).prints("").says(&["\"problems\""]);
}

#[test]
fn what_is_in_a_file_already_stays() {
    let p = Place::new();
    p.put("all.csv", "old\n");
    p.shell("$ELVER run out.yaml >> all.csv && $ELVER run out.yaml >> all.csv").code(0);
    assert_eq!(p.get("all.csv"), format!("old\n{ROWS}{ROWS}"));
    p.shell("{ echo before; $ELVER run out.yaml; echo after; } > all.csv").code(0);
    assert_eq!(p.get("all.csv"), format!("before\n{ROWS}after\n"));
}

#[test]
fn compressed_data_is_recognised_and_written() {
    let p = Place::new();
    p.pipeline("zip.yaml", "path: \"-\"", "path: \"-\", compression: gzip", "[stdin]");
    p.shell("gzip < in.csv | $ELVER run zip.yaml | gzip -d").code(0).prints(ROWS);
}

#[test]
fn a_file_is_read_from_where_it_is_and_used_up() {
    let p = Place::new();
    p.put("in.csv", format!("a title\n{ROWS}"));
    p.shell("{ read -r _; $ELVER run both.yaml; } < in.csv").code(0).prints(ROWS);
    p.put("in.csv", ROWS);
    p.shell("{ $ELVER run in.yaml > said; cat; } < in.csv").code(0).prints("");
}

#[test]
fn the_stream_can_be_named() {
    let p = Place::new();
    p.pipeline("a.yaml", "path: \"-\", stream: orders", "path: \"{stream}.csv\"", "[orders]");
    p.shell("cat in.csv | $ELVER run a.yaml").code(0);
    assert_eq!(p.get("orders.csv"), ROWS);
    let own = "[customers: { from: { path: \"-\" } }, in]";
    p.pipeline("b.yaml", "path: .", "path: \"to/{stream}.csv\"", own);
    p.shell("cat in.csv | $ELVER run b.yaml").code(0);
    assert_eq!((p.get("to/customers.csv"), p.get("to/in.csv")), (ROWS.into(), ROWS.into()));
    p.pipeline("c.yaml", "path: \"-\"", "path: out.csv", "[orders]");
    p.shell("cat in.csv | $ELVER run c.yaml").code(2).says(&["choose one that it has: \"stdin\""]);
}

#[test]
fn what_cannot_work_is_refused_before_anything_is_written() {
    let p = Place::new();
    p.put("two.csv", ROWS);
    let (file, dash) = ("path: in.csv", "path: \"-\"");
    let two = "[a: { from: { path: \"-\" } }, b: { from: { path: \"-\" } }]";
    for (from, to, streams, why) in [
        ("path: .", dash, "[in, two]", "standard output takes one stream, but in, two"),
        ("path: .", dash, "all", "standard output takes one stream"),
        (file, dash, "[in: { read: full, write: append }]", "nothing can be added"),
        (file, dash, "[in: { read: { cursor: id }, write: append }]", "nothing can be added"),
        (file, dash, "[in: { errors: true }]", "bad rows cannot be saved here"),
        (file, "path: \"-\", partition_by: id", "[in]", "path is standard output"),
        (file, "path: \"-\", max_file_rows: 5", "[in]", "path is standard output"),
        (file, "path: \"-\", max_file_size: 5MB", "[in]", "path is standard output"),
        ("path: in.csv, key: id", dash, "[in]\nsettings: { profile: large }", "in one commit"),
        ("path: .", "path: out", two, "standard input is one stream"),
        (dash, "path: out", "[stdin: { write: append }]", "no place to continue from"),
        (dash, "path: out", "[stdin: { read: resume }]", "no place to continue from"),
    ] {
        p.pipeline("p.yaml", from, to, streams);
        let said = p.shell("cat in.csv | $ELVER run p.yaml").prints("");
        assert_eq!(said.code, Some(2), "{from}, {to}, {streams}: {}", said.err);
        said.says(&[why]);
    }
    p.shell("$ELVER run in.yaml < /dev/ptmx").code(2).says(&["standard input is a terminal"]);
    p.shell("$ELVER run out.yaml >&-").code(2).says(&["standard output is closed"]);
}

#[test]
fn appending_all_that_comes_in_is_possible_if_asked_for() {
    let p = Place::new();
    p.pipeline("p.yaml", "path: \"-\"", "path: out", "[stdin: { read: full, write: append }]");
    p.shell("cat in.csv | $ELVER run p.yaml && cat in.csv | $ELVER run p.yaml").code(0);
    assert_eq!(fs::read_dir(p.path("out/stdin")).unwrap().count(), 2);
}

#[test]
fn a_cursor_leaves_out_what_was_loaded_before() {
    let p = Place::new();
    let from = "path: \"-\", types: { id: int }";
    p.pipeline("p.yaml", from, "path: out", "[stdin: { read: { cursor: id }, write: append }]");
    p.put("more.csv", format!("{ROWS}4,d\n5,e\n"));
    p.shell("cat in.csv | $ELVER run p.yaml && cat more.csv | $ELVER run p.yaml").code(0);
    let mut rows = String::new();
    for file in fs::read_dir(p.path("out/stdin")).unwrap() {
        rows += &fs::read_to_string(file.unwrap().path()).unwrap().replace("id,name\n", "");
    }
    let mut rows: Vec<_> = rows.lines().collect();
    rows.sort_unstable();
    // The newest value waits, as always.
    assert_eq!(rows, ["1,a", "2,b", "3,", "4,d"]);
}

#[test]
fn checking_and_planning_never_take_data_from_the_run_after_them() {
    let p = Place::new();
    p.shell("cat in.csv | { $ELVER check both.yaml > /dev/null; $ELVER run both.yaml; }")
        .code(0)
        .prints(ROWS);
    p.shell("cat in.csv | { $ELVER plan in.yaml; cat; }").prints(ROWS).says(&["read only once"]);
    p.shell("{ $ELVER plan both.yaml > plan; $ELVER run both.yaml; } < in.csv").prints(ROWS);
    let plan = p.get("plan");
    assert!(plan.contains("about 3") && plan.contains("tried once"), "{plan}");
    let shown = p.shell("cat in.csv | $ELVER preview in.yaml").code(0);
    assert!(String::from_utf8_lossy(&shown.out).contains("name"));
}

#[test]
fn a_reader_that_stops_early_is_reported_and_nothing_is_sent_again() {
    let p = Place::new();
    let all = p.many();
    let said = p.shell("{ $ELVER run out.yaml; echo $? > code; } | head -n 1").prints("id,name\n");
    let of = format!("of {} bytes were written", all.len());
    said.says(&["stopped early", &of, "changed: unknown", "check what arrived"]);
    assert_eq!(p.get("code"), "1\n");
    let said = p.shell("{ $ELVER run out.yaml; echo $? > code; } | exec true");
    said.says(&["nobody reads standard output", "nothing was written", "changed: no"]);
    assert_eq!(p.get("code"), "1\n");
}

#[test]
fn every_kind_of_output_works() {
    let p = Place::new();
    let all = p.many();
    let (mut reader, writer) = UnixStream::pair().unwrap();
    let mut run = p.command(elver());
    run.args(["run", "out.yaml"]).stdout(std::os::fd::OwnedFd::from(writer));
    let mut child = run.stderr(Stdio::null()).spawn().unwrap();
    drop(run); // It holds the other end.
    let mut got = vec![];
    reader.read_to_end(&mut got).unwrap();
    assert!(child.wait().unwrap().success() && got == all);
    // Two at a time do not get in each other's way.
    fs::copy(p.path("out.yaml"), p.path("other.yaml")).unwrap();
    let two = "$ELVER run out.yaml > /dev/null & $ELVER run other.yaml > /dev/null && wait $!";
    p.shell(two).code(0);
    if Path::new("/dev/full").exists() {
        let full = p.shell("$ELVER run out.yaml > /dev/full").code(1);
        full.says(&["cannot write to standard output", "nothing was written", "changed: no"]);
    }
}

#[test]
fn a_retry_reads_the_same_again() {
    let p = Place::new();
    p.shell("$ELVER run in.yaml < in.csv").code(0);
    let lock = File::open(p.path("out.csv").with_file_name(".elver/out.csv/lock")).unwrap();
    lock.lock().unwrap();
    p.put("in.csv", format!("{ROWS}4,d\n"));
    let mut run = p.command("sh");
    run.args(["-c", "cat in.csv | $ELVER run in.yaml"]);
    let run = run.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    // Until it has tried at least once.
    std::thread::sleep(Duration::from_millis(1500));
    lock.unlock().unwrap();
    let said: Said = run.wait_with_output().unwrap().into();
    said.code(0).says(&["Trying again"]);
    assert_eq!(p.get("out.csv"), format!("{ROWS}4,d\n"));
}

/// The connectors that `elver` with this process id has started.
#[cfg(target_os = "linux")]
fn children(of: u32) -> Vec<u32> {
    let parent = |pid: u32| -> Option<u32> {
        let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        stat.rsplit_once(')')?.1.split_whitespace().nth(1)?.parse().ok()
    };
    let all = fs::read_dir("/proc").unwrap().flatten();
    let all = all.filter_map(|e| e.file_name().to_str()?.parse().ok());
    all.filter(|pid| parent(*pid) == Some(of)).collect()
}

/// Whoever dies at whatever moment of a commit, no row is ever written a second time.
#[cfg(target_os = "linux")]
#[test]
fn output_is_never_written_twice() {
    let p = Place::new();
    let all = p.many();
    let (mut whole, mut unknown) = (0, 0);
    for round in 0..24u64 {
        let mut run = p.command(elver());
        run.args(["run", "out.yaml"]).stdout(Stdio::piped()).stderr(Stdio::piped());
        let mut run = run.spawn().unwrap();
        let mut out = run.stdout.take().unwrap();
        let mut got = vec![0; 1];
        // The first byte shows that the commit has begun.
        out.read_exact(&mut got).unwrap();
        let mut some = vec![0; (round * 7919 * 41 % 6_000_000) as usize];
        out.read_exact(&mut some).unwrap();
        got.extend(some);
        let runner = round % 3 == 0;
        let victims = if runner { vec![run.id()] } else { children(run.id()) };
        let kill = victims.iter().map(u32::to_string);
        Command::new("kill").arg("-9").args(kill).stderr(Stdio::null()).status().unwrap();
        out.read_to_end(&mut got).unwrap();
        let said: Said = run.wait_with_output().unwrap().into();
        assert!(all.starts_with(&got), "round {round}: {} bytes of {}", got.len(), all.len());
        if got.len() == all.len() {
            whole += 1;
        } else if !runner {
            unknown += 1;
            said.code(1).says(&["changed: unknown", "keeps no record", "check what arrived"]);
        }
    }
    println!("{whole} arrived whole, {unknown} were reported as unknown");
    assert!(unknown > 0);
}

#[test]
fn nothing_is_left_in_the_folder_for_temporary_files() {
    let p = Place::new();
    p.many();
    fs::create_dir(p.path("tmp")).unwrap();
    let began = Instant::now();
    p.shell("export TMPDIR=$PWD/tmp; cat in.csv | $ELVER run both.yaml > out").code(0);
    assert_eq!(fs::read_dir(p.path("tmp")).unwrap().count(), 0, "after {:?}", began.elapsed());
    let gone = p.shell("export TMPDIR=$PWD/gone; cat in.csv | $ELVER run both.yaml");
    gone.code(1).prints("");
}

#[test]
fn nothing_at_all_is_an_error() {
    let p = Place::new();
    p.put("out.csv", "old\n");
    p.shell("true | $ELVER run in.yaml").code(1).says(&["standard input was empty"]);
    assert_eq!(p.get("out.csv"), "old\n");
}

/// Elver 0.1.0 knows nothing of this, and would neither hand over the data nor stop after a failed
/// commit.
#[test]
fn an_older_elver_is_refused() {
    for role in [Role::Source, Role::Sink] {
        let e = driver::start(CONNECTOR, role, &json!({ "path": "-" }), &[]).err().unwrap();
        assert!(e.message.contains("needs a newer elver"), "{e}");
    }
}
