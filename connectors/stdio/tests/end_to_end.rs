//! Through the real `elver` binary, with real pipes: stdin in, stdout out, and
//! nothing but data on stdout when stdout is the destination.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

/// A directory holding elver and the connectors these tests use, built once.
fn programs() -> &'static Path {
    static DIR: OnceLock<PathBuf> = OnceLock::new();
    DIR.get_or_init(|| {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
        // Locked, but not offline: in CI the cargo cache covers only this connector, so core
        // and sqlite dependencies have to be fetched. The target directory is named outright
        // and the coverage variables are dropped, so a measure run neither sends the binaries
        // somewhere else nor instruments programs these tests only drive.
        let build = |dir: &Path, args: &[&str]| {
            let status = Command::new(&cargo)
                .args(args)
                .arg("--target-dir")
                .arg(dir.join("target"))
                .current_dir(dir)
                .env("CARGO_BUILD_JOBS", "2")
                .env("CARGO_PROFILE_DEV_DEBUG", "0")
                .env_remove("CARGO_TARGET_DIR")
                .env_remove("CARGO_BUILD_TARGET")
                .env_remove("CARGO_ENCODED_RUSTFLAGS")
                .env_remove("RUSTFLAGS")
                .env_remove("RUSTDOCFLAGS")
                .env_remove("LLVM_PROFILE_FILE")
                .status()
                .expect("cargo");
            assert!(status.success(), "building in {}", dir.display());
        };
        build(&root.join("core"), &["build", "--locked", "--quiet", "-p", "elver-cli"]);
        build(&root.join("connectors/sqlite"), &["build", "--locked", "--quiet"]);
        let dir = root.join(format!("connectors/stdio/target/e2e-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let copy = |from: PathBuf, name: &str| {
            let to = dir.join(name);
            std::fs::copy(&from, &to).unwrap_or_else(|e| panic!("{}: {e}", from.display()));
        };
        copy(root.join("core/target/debug/elver"), "elver");
        copy(PathBuf::from(env!("CARGO_BIN_EXE_elver-connector-stdio")), "elver-connector-stdio");
        copy(
            root.join("connectors/sqlite/target/debug/elver-connector-sqlite"),
            "elver-connector-sqlite",
        );
        dir
    })
}

struct Place(tempfile::TempDir);

struct Output {
    code: Option<i32>,
    out: Vec<u8>,
    err: String,
}

impl Place {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }
    fn write(&self, name: &str, text: &str) {
        std::fs::write(self.0.path().join(name), text).unwrap();
    }
    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(programs().join("elver"));
        command
            .args(args)
            .current_dir(&self.0)
            .env("ELVER_CONNECTORS", programs())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    }
    fn elver(&self, args: &[&str], stdin: &[u8]) -> Output {
        let mut child = self.command(args).spawn().unwrap();
        let mut pipe = child.stdin.take().unwrap();
        let input = stdin.to_vec();
        let writer = std::thread::spawn(move || {
            let _ = pipe.write_all(&input);
        });
        let out = finish(child);
        let _ = writer.join();
        out
    }
}

fn finish(mut child: Child) -> Output {
    fn read(pipe: Option<impl Read + Send + 'static>) -> std::thread::JoinHandle<Vec<u8>> {
        std::thread::spawn(move || {
            let mut bytes = vec![];
            if let Some(mut pipe) = pipe {
                let _ = pipe.read_to_end(&mut bytes);
            }
            bytes
        })
    }
    let (out, err) = (read(child.stdout.take()), read(child.stderr.take()));
    let deadline = Instant::now() + Duration::from_secs(60);
    let code = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status.code();
        }
        assert!(Instant::now() < deadline, "elver does not end");
        std::thread::sleep(Duration::from_millis(5));
    };
    Output {
        code,
        out: out.join().unwrap(),
        err: String::from_utf8_lossy(&err.join().unwrap()).into_owned(),
    }
}

impl Output {
    fn ok(self) -> Self {
        assert_eq!(
            self.code,
            Some(0),
            "stdout: {}\nstderr: {}",
            String::from_utf8_lossy(&self.out),
            self.err
        );
        self
    }
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.out).into_owned()
    }
}

const IMPORT: &str = "\
from: { stdio: { stream: orders } }
to: { sqlite: { path: app.db } }
streams: [orders]
";
const EXPORT: &str = "\
from: { sqlite: { path: app.db } }
to: stdio
streams: [orders]
";

#[test]
fn stdin_to_sqlite_and_back_to_stdout() {
    let place = Place::new();
    place.write("import.yaml", IMPORT);
    place.write("export.yaml", EXPORT);
    let csv = b"id,name,price\n1,apple,1.50\n2,\"pear, green\",2\n";
    let said = place.elver(&["run", "import.yaml"], csv).ok();
    assert!(said.text().contains("Loaded 1 stream"), "{}", said.text());

    // Only data on stdout; the result is on stderr.
    let said = place.elver(&["run", "export.yaml"], b"").ok();
    assert_eq!(said.text(), "id,name,price\n1,apple,1.50\n2,\"pear, green\",2\n");
    assert!(said.err.contains("Loaded 1 stream"), "{}", said.err);

    // The same with --json: still only data on stdout.
    let said = place.elver(&["run", "export.yaml", "--json"], b"").ok();
    assert!(said.text().starts_with("id,name,price\n"), "{}", said.text());
    assert!(said.err.contains('{'), "{}", said.err);
}

#[test]
fn stdin_to_stdout_converts_formats() {
    let place = Place::new();
    place.write(
        "convert.yaml",
        "from: { stdio: { format: json, stream: orders } }\n\
         to: { stdio: { format: csv } }\nstreams: [orders]\n",
    );
    let json = b"{\"id\":1,\"name\":\"apple\"}\n{\"id\":2,\"name\":null}\n";
    let said = place.elver(&["run", "convert.yaml"], json).ok();
    assert_eq!(said.text(), "id,name\n1,apple\n2,\n");
}

#[test]
fn check_does_not_consume_stdin_but_plan_and_preview_do() {
    let place = Place::new();
    place.write("import.yaml", IMPORT);
    // Check finishes while the pipe is still open: it has not read to the end.
    let mut child = place.command(&["check", "import.yaml"]).spawn().unwrap();
    let mut pipe = child.stdin.take().unwrap();
    pipe.write_all(b"id,name\n1,apple\n").unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while child.try_wait().unwrap().is_none() {
        assert!(Instant::now() < deadline, "check waited for stdin to end");
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(pipe);
    let said = finish(child).ok();
    assert!(said.text().contains("ok"), "{}", said.text());

    // Plan and preview read this invocation's stdin whole, and say what they found.
    let said = place.elver(&["plan", "import.yaml"], b"id,name\n1,apple\n").ok();
    assert!(said.text().contains("orders"), "{}", said.text());
    let said = place.elver(&["preview", "import.yaml"], b"id,name\n1,apple\n").ok();
    assert!(said.text().contains("apple"), "{}", said.text());
    assert!(said.text().contains("Nothing was written"), "{}", said.text());
}

#[test]
fn empty_input() {
    let place = Place::new();
    place.write("import.yaml", IMPORT);
    place.write("export.yaml", EXPORT);
    // A header and no rows is a table with no rows.
    place.elver(&["run", "import.yaml"], b"id,name\n").ok();
    let said = place.elver(&["run", "export.yaml"], b"").ok();
    assert_eq!(said.text(), "id,name\n");
    // Nothing at all has no columns to load.
    let said = place.elver(&["run", "import.yaml"], b"");
    assert_ne!(said.code, Some(0));
    assert!(said.err.contains("empty") || said.text().contains("empty"), "{}", said.err);
}

#[test]
fn broken_pipe_is_a_clean_failure() {
    let place = Place::new();
    place.write(
        "convert.yaml",
        "from: { stdio: { stream: orders } }\nto: stdio\nstreams: [orders]\n",
    );
    let mut csv = String::from("id,name\n");
    for i in 0..200_000 {
        csv += &format!("{i},name-{i}\n");
    }
    let mut child = place.command(&["run", "convert.yaml"]).spawn().unwrap();
    let mut pipe = child.stdin.take().unwrap();
    let input = csv.into_bytes();
    let writer = std::thread::spawn(move || {
        let _ = pipe.write_all(&input);
    });
    // The reader goes away at once, as `| head -1` does.
    drop(child.stdout.take());
    let said = finish(child);
    let _ = writer.join();
    assert_ne!(said.code, Some(0), "stderr: {}", said.err);
    assert!(!said.err.contains("panic"), "{}", said.err);
    assert!(said.err.contains("stdout") && said.err.contains("Check the output"), "{}", said.err);
}

#[test]
fn what_stdout_cannot_do_is_refused() {
    let place = Place::new();
    place.write("import.yaml", IMPORT);
    place.elver(&["run", "import.yaml"], b"id,name\n1,apple\n").ok();
    let pipeline =
        |rest: &str| format!("from: {{ sqlite: {{ path: app.db }} }}\nto: stdio\n{rest}\n");
    // Several streams into one stdout.
    place.write("many.yaml", &pipeline("streams: [orders, orders]"));
    let said = place.elver(&["run", "many.yaml"], b"");
    assert_ne!(said.code, Some(0), "{}", said.err);
    // Bad rows saved into stdout beside the data.
    place.write("errors.yaml", &pipeline("streams:\n  - orders: { errors: true }"));
    let said = place.elver(&["run", "errors.yaml"], b"");
    assert_ne!(said.code, Some(0), "{}", said.err);
    assert!(said.err.contains("bad rows") || said.text().contains("bad rows"), "{}", said.err);
    // A cursor into stdout, which cannot remember where it stopped.
    place.write(
        "cursor.yaml",
        &pipeline("streams:\n  - orders: { read: { cursor: id }, write: append }"),
    );
    let said = place.elver(&["run", "cursor.yaml"], b"");
    assert_ne!(said.code, Some(0), "{}", said.err);
    assert!(said.err.contains("stdout"), "{}", said.err);
}

#[test]
fn arrow_round_trips() {
    let place = Place::new();
    place.write(
        "to-arrow.yaml",
        "from: { stdio: { stream: orders } }\nto: { stdio: { format: arrow } }\nstreams: [orders]\n",
    );
    place.write(
        "from-arrow.yaml",
        "from: { stdio: { format: arrow, stream: orders } }\nto: stdio\nstreams: [orders]\n",
    );
    let said = place.elver(&["run", "to-arrow.yaml"], b"id,name\n1,apple\n2,pear\n").ok();
    assert!(!said.out.is_empty());
    let said = place.elver(&["run", "from-arrow.yaml"], &said.out).ok();
    assert_eq!(said.text(), "id,name\n1,apple\n2,pear\n");
}

#[test]
fn csv_settings() {
    let place = Place::new();
    // No header, named columns, a tab delimiter, skipped lines, a null text and
    // short rows filled with null.
    place.write(
        "tsv.yaml",
        "from: { stdio: { stream: orders, delimiter: \"\\t\", header: false, \
         columns: [id, name], skip_rows: 1, null: [\"\", \"NULL\"], short_rows: \"null\" } }\n\
         to: stdio\nstreams: [orders]\n",
    );
    let said = place.elver(&["run", "tsv.yaml"], b"a comment\n1\tapple\n2\tNULL\n3\n").ok();
    assert_eq!(said.text(), "id,name\n1,apple\n2,\n3,\n");

    // Declared types and a key; a value that does not fit is a bad row.
    place.write(
        "typed.yaml",
        "from: { stdio: { stream: orders, types: { price: \"decimal(12,2)\" }, key: id } }\n\
         to: { sqlite: { path: app.db } }\nstreams:\n  - orders: { max_rejected: 2 }\n",
    );
    let said = place.elver(&["run", "typed.yaml"], b"id,price\n1,1.50\n2,not-a-price\n3,2\n").ok();
    assert!(said.text().contains("Loaded"), "{}", said.text());
    place.write("export.yaml", EXPORT);
    let said = place.elver(&["run", "export.yaml"], b"").ok();
    assert_eq!(said.text(), "id,price\n1,1.50\n3,2.00\n");
}

#[test]
fn json_settings() {
    let place = Place::new();
    // Records inside an envelope, out as a JSON array.
    place.write(
        "envelope.yaml",
        "from: { stdio: { format: json, stream: orders, records: data.items } }\n\
         to: { stdio: { format: json, json_format: array } }\nstreams: [orders]\n",
    );
    let input = br#"{"data":{"items":[{"id":1,"name":"apple"},{"id":2,"name":"pear"}]}}"#;
    let said = place.elver(&["run", "envelope.yaml"], input).ok();
    assert_eq!(said.text(), "[{\"id\":1,\"name\":\"apple\"},{\"id\":2,\"name\":\"pear\"}]\n");

    // An array in, lines out; a duplicate key and an unknown later key are bad rows.
    place.write(
        "array.yaml",
        "from: { stdio: { format: json, stream: orders, sample_rows: 1 } }\n\
         to: { stdio: { format: json } }\nstreams:\n  - orders: { max_rejected: 2 }\n",
    );
    let input = br#"[{"id":1},{"id":2,"id":3},{"id":4,"extra":true},{"id":5}]"#;
    let said = place.elver(&["run", "array.yaml"], input).ok();
    assert_eq!(said.text(), "{\"id\":1}\n{\"id\":5}\n");

    // Empty JSON with types is an empty table.
    place.write(
        "empty.yaml",
        "from: { stdio: { format: json, stream: orders, types: { id: bigint, name: text } } }\n\
         to: stdio\nstreams: [orders]\n",
    );
    let said = place.elver(&["run", "empty.yaml"], b"[]").ok();
    assert_eq!(said.text(), "id,name\n");
}

#[test]
fn cursor_from_stdin_and_append_to_stdout() {
    let place = Place::new();
    // A cursor from stdin: the destination remembers, stdin is piped whole again.
    place.write(
        "cursor.yaml",
        "from: { stdio: { stream: orders, key: id } }\n\
         to: { sqlite: { path: app.db } }\n\
         streams:\n  - orders: { read: { cursor: id }, write: append }\n",
    );
    place.elver(&["run", "cursor.yaml"], b"id,name\n1,apple\n2,pear\n").ok();
    place.elver(&["run", "cursor.yaml"], b"id,name\n1,apple\n2,pear\n3,plum\n").ok();
    place.write("export.yaml", EXPORT);
    let said = place.elver(&["run", "export.yaml"], b"").ok();
    assert_eq!(said.text(), "id,name\n1,apple\n2,pear\n3,plum\n");

    // Append to stdout with a full read writes the rows once.
    place.write(
        "append.yaml",
        "from: { sqlite: { path: app.db } }\nto: stdio\n\
         streams:\n  - orders: { read: full, write: append }\n",
    );
    let said = place.elver(&["run", "append.yaml"], b"").ok();
    assert_eq!(said.text(), "id,name\n1,apple\n2,pear\n3,plum\n");
}

#[test]
fn bad_rows_saved_to_a_database() {
    let place = Place::new();
    place.write(
        "import.yaml",
        "from: { stdio: { stream: orders, types: { id: bigint } } }\n\
         to: { sqlite: { path: app.db } }\n\
         streams:\n  - orders: { errors: true }\n",
    );
    place.elver(&["run", "import.yaml"], b"id,name\n1,apple\nx,pear\n").ok();
    let said = place.elver(&["errors", "import.yaml", "orders"], b"").ok();
    assert!(said.text().contains("x,pear"), "{}", said.text());
}

#[test]
fn settings_mistakes_are_refused() {
    let place = Place::new();
    for (name, from) in [
        ("delimiter.yaml", "{ stdio: { stream: orders, delimiter: \"::\" } }"),
        ("columns.yaml", "{ stdio: { stream: orders, columns: [id] } }"),
        ("stream.yaml", "{ stdio: { stream: \"*\" } }"),
        ("records.yaml", "{ stdio: { format: json, stream: orders, records: \"data..items\" } }"),
        ("key.yaml", "{ stdio: { stream: orders, key: missing } }"),
        ("types.yaml", "{ stdio: { stream: orders, types: { missing: bigint } } }"),
    ] {
        place.write(name, &format!("from: {from}\nto: stdio\nstreams: [orders]\n"));
        let said = place.elver(&["run", name], b"id,name\n1,apple\n");
        assert_ne!(said.code, Some(0), "{name}: {}", said.err);
        assert!(said.out.is_empty(), "{name} wrote data: {}", said.text());
    }
    // A quote that is never closed fails the whole input.
    place
        .write("quote.yaml", "from: { stdio: { stream: orders } }\nto: stdio\nstreams: [orders]\n");
    let said = place.elver(&["run", "quote.yaml"], b"id,name\n1,\"apple\n");
    assert_ne!(said.code, Some(0));
    assert!(said.err.contains("never closed"), "{}", said.err);
}

#[test]
fn more_formats_and_edges() {
    let place = Place::new();
    let convert = |name: &str, from: &str, to: &str, input: &[u8]| {
        place.write(
            name,
            &format!("from: {{ stdio: {from} }}\nto: {{ stdio: {to} }}\nstreams: [orders]\n"),
        );
        place.elver(&["run", name], input)
    };
    // No inference: numbers stay text, and a quoted null text is null when asked.
    let said = convert(
        "a.yaml",
        "{ stream: orders, infer_types: false, quoted_null: true, null: [\"\", \"NULL\"] }",
        "{}",
        b"id,name\n007,\"NULL\"\n",
    )
    .ok();
    assert_eq!(said.text(), "id,name\n007,\n");
    // No header and no columns: column1, column2.
    let said = convert(
        "b.yaml",
        "{ stream: orders, header: false }",
        "{ header: false, delimiter: \";\", null: \"NULL\" }",
        b"1,apple\n2,\n",
    )
    .ok();
    assert_eq!(said.text(), "1;apple\n2;NULL\n");
    // Empty CSV with named columns is an empty table.
    let said =
        convert("c.yaml", "{ stream: orders, header: false, columns: [id, name] }", "{}", b"").ok();
    assert_eq!(said.text(), "id,name\n");
    // Quotes with no meaning.
    let said =
        convert("d.yaml", "{ stream: orders, quote: \"\" }", "{}", b"id,name\n1,\"apple\"\n").ok();
    assert_eq!(said.text(), "id,name\n1,\"\"\"apple\"\"\"\n");
    // JSON lines that are not objects, and not JSON, are bad rows.
    place.write(
        "e.yaml",
        "from: { stdio: { format: json, stream: orders } }\nto: stdio\n\
         streams:\n  - orders: { max_rejected: 2 }\n",
    );
    let said = place.elver(&["run", "e.yaml"], b"{\"id\":1}\n[1,2]\nnot json\n{\"id\":2}\n").ok();
    assert_eq!(said.text(), "id\n1\n2\n");
    // Refusals, each with nothing on stdout.
    for (name, from, input) in [
        ("f.yaml", "{ stream: orders }", &b"id,id\n1,2\n"[..]),
        ("g.yaml", "{ format: json, stream: orders, records: data.items }", &b"{\"data\":{}}"[..]),
        ("h.yaml", "{ format: json, stream: orders }", &b"[{\"id\":1}] trailing"[..]),
        ("i.yaml", "{ format: arrow, stream: orders }", &b""[..]),
        ("j.yaml", "{ format: arrow, stream: orders }", &b"not arrow"[..]),
        ("k.yaml", "{ format: json, stream: orders }", &b""[..]),
    ] {
        let said = convert(name, from, "{}", input);
        assert_ne!(said.code, Some(0), "{name}");
        assert!(said.out.is_empty(), "{name}: {}", said.text());
    }
}

#[test]
fn still_more_edges() {
    let place = Place::new();
    let convert = |name: &str, from: &str, to: &str, input: &[u8]| {
        place.write(
            name,
            &format!("from: {{ stdio: {from} }}\nto: {{ stdio: {to} }}\nstreams: [orders]\n"),
        );
        place.elver(&["run", name], input)
    };
    // Types and key given for this stream by name, and for another stream only.
    let said = convert(
        "a.yaml",
        "{ stream: orders, types: { orders: { id: bigint } }, key: { orders: id } }",
        "{}",
        b"id,name\n1,apple\n",
    )
    .ok();
    assert_eq!(said.text(), "id,name\n1,apple\n");
    let said = convert(
        "b.yaml",
        "{ stream: orders, types: { other: { id: text } }, key: { other: id } }",
        "{}",
        b"id,name\n1,apple\n",
    )
    .ok();
    assert_eq!(said.text(), "id,name\n1,apple\n");
    // CRLF, a trailing delimiter, and text after a closing quote as a bad row.
    place.write(
        "c.yaml",
        "from: { stdio: { stream: orders } }\nto: stdio\n\
         streams:\n  - orders: { max_rejected: 2 }\n",
    );
    let said =
        place.elver(&["run", "c.yaml"], b"id,name\r\n1,\"apple\"x\r\n2,pear,\r\n3,plum\r\n").ok();
    assert_eq!(said.text(), "id,name\n3,plum\n");
    // JSON numbers in exponent form, nested values, booleans and dates.
    let said = convert(
        "d.yaml",
        "{ format: json, stream: orders }",
        "{ format: json }",
        b"{\"id\":1e2,\"ok\":true,\"day\":\"2024-01-31\",\"nested\":{\"a\":[1,2]}}\n",
    )
    .ok();
    assert!(said.text().contains("\"ok\":true"), "{}", said.text());
    assert!(said.text().contains("\"nested\":{\"a\":[1,2]}"), "{}", said.text());
    // Refusals.
    for (name, from, to, input) in [
        ("e.yaml", "{ stream: orders, delimiter: \",\", quote: \",\" }", "{}", &b"id\n1\n"[..]),
        ("f.yaml", "{ stream: orders }", "{ quote: \"\" }", &b"id\n1\n"[..]),
        ("g.yaml", "{ stream: orders }", "{ null: \",\" }", &b"id\n1\n"[..]),
        ("h.yaml", "{ stream: orders, types: { id: \"nonsense\" } }", "{}", &b"id\n1\n"[..]),
        ("i.yaml", "{ stream: orders, null: 3 }", "{}", &b"id\n1\n"[..]),
        ("j.yaml", "{ stream: orders, key: id }", "{}", &b"id,name\n,apple\n"[..]),
        ("k.yaml", "{ format: json, stream: orders, records: data }", "{}", &b"{\"data\":{}}"[..]),
        ("l.yaml", "{ format: json, stream: orders }", "{}", &b"[{\"id\":1},]"[..]),
    ] {
        let said = convert(name, from, to, input);
        assert_ne!(said.code, Some(0), "{name}: {}", said.err);
        assert!(said.out.is_empty(), "{name}: {}", said.text());
    }
    // A column that does not exist, asked for by name.
    place.write(
        "m.yaml",
        "from: { stdio: { stream: orders } }\nto: stdio\n\
         streams:\n  - orders: { columns: [missing] }\n",
    );
    let said = place.elver(&["run", "m.yaml"], b"id,name\n1,apple\n");
    assert_ne!(said.code, Some(0));
}

#[test]
fn a_named_pipe_instead_of_stdin_and_stdout() {
    let place = Place::new();
    let dir = place.0.path();
    let input = dir.join("in.pipe");
    let output = dir.join("out.pipe");
    place.write(
        "import.yaml",
        &format!(
            "from: {{ stdio: {{ path: {}, stream: orders }} }}\n\
             to: {{ sqlite: {{ path: app.db }} }}\nstreams: [orders]\n",
            input.display()
        ),
    );
    place.write(
        "export.yaml",
        &format!(
            "from: {{ sqlite: {{ path: app.db }} }}\n\
             to: {{ stdio: {{ path: {} }} }}\nstreams: [orders]\n",
            output.display()
        ),
    );

    // Check neither creates nor opens the pipe, and does not wait for a writer.
    let said = place.elver(&["check", "import.yaml"], b"").ok();
    assert!(said.text().contains("ok"), "{}", said.text());
    assert!(!input.exists());

    // Import: stdin is empty and irrelevant; the writer peer feeds the pipe.
    let writing = {
        let input = input.clone();
        std::thread::spawn(move || {
            for _ in 0..500 {
                if input.exists() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            let mut file = std::fs::OpenOptions::new().write(true).open(&input).unwrap();
            file.write_all(b"id,name\n1,apple\n2,pear\n").unwrap();
        })
    };
    let said = place.elver(&["run", "import.yaml"], b"").ok();
    writing.join().unwrap();
    assert!(said.text().contains("Loaded 1 stream"), "{}", said.text());
    assert!(input.exists(), "the pipe is left in place");

    // Export: the reader peer gets the document and its end; the result is on
    // stdout, because stdout is not the destination.
    let reading = {
        let output = output.clone();
        std::thread::spawn(move || {
            for _ in 0..500 {
                if output.exists() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            let mut bytes = vec![];
            std::fs::File::open(&output).unwrap().read_to_end(&mut bytes).unwrap();
            bytes
        })
    };
    let said = place.elver(&["run", "export.yaml"], b"").ok();
    assert_eq!(reading.join().unwrap(), b"id,name\n1,apple\n2,pear\n");
    assert!(said.text().contains("Loaded 1 stream"), "{}", said.text());
}
