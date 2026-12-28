//! What only this connector does: pipes, exit codes, placeholders, stopping programs.

use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, Got};
use serde_json::{json, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tempfile::{tempdir, TempDir};
use ColumnType as T;

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-command");

fn start(role: Role, config: Value) -> Result<Client> {
    driver::start(PROGRAM, role, &config, &[])
}

fn script(dir: &Path, name: &str, body: &str) -> PathBuf {
    let path = dir.join(name);
    fs::write(&path, body).unwrap();
    path
}

fn source_config(run: Value, extra: Value) -> Value {
    let mut config = json!({ "run": run, "format": "json" });
    config.as_object_mut().unwrap().extend(extra.as_object().cloned().unwrap_or_default());
    config
}

fn read(config: Value) -> Result<Got> {
    driver::read_table(&start(Role::Source, config)?, "command", 2, 0)
}

fn pairs() -> TableDef {
    TableDef::new("t", &[("id", T::Int64), ("v", T::Text)], &["id"])
}

fn pair(id: i64, v: &str) -> Row {
    vec![Cell::Int(id), Cell::text(v)]
}

fn load(config: Value, mode: WriteMode, rows: &[Row]) -> Result<()> {
    driver::load(start(Role::Sink, config)?, "run-1", mode, &pairs(), rows)
}

#[test]
fn stderr_is_diagnostics_and_stdout_is_data() {
    let dir = tempdir().unwrap();
    let prog = script(
        dir.path(),
        "export.py",
        "import sys\nsys.stderr.write('noise {\"id\": 99}\\n' * 100)\nprint('{\"id\": 1, \"v\": \"a\"}')\nprint('{\"id\": 2, \"v\": \"b\"}')\n",
    );
    let got = read(source_config(json!(["python3", prog]), json!({}))).unwrap();
    assert_eq!(got.rows, [pair(1, "a"), pair(2, "b")]);
}

#[test]
fn a_failing_source_fails_the_read_with_its_last_words() {
    let dir = tempdir().unwrap();
    let prog = script(
        dir.path(),
        "export.py",
        "import sys\nprint('{\"id\": 1, \"v\": \"a\"}')\nsys.stderr.write('the database is gone\\n')\nsys.exit(3)\n",
    );
    let error = read(source_config(json!(["python3", prog]), json!({}))).unwrap_err();
    assert!(error.message.contains("exited with code 3"), "{error}");
    assert!(error.message.contains("the database is gone"), "{error}");
}

#[test]
fn check_does_not_run_the_command() {
    let dir = tempdir().unwrap();
    let marker = dir.path().join("ran");
    let prog = script(
        dir.path(),
        "export.py",
        &format!("open({marker:?}, 'w').write('ran')\nprint('{{}}')\n"),
    );
    let client = start(Role::Source, source_config(json!(["python3", prog]), json!({}))).unwrap();
    client.call(Request::Check).unwrap();
    assert!(!marker.exists(), "check ran the command");
    let missing =
        start(Role::Source, source_config(json!(["no-such-program-elver"]), json!({}))).unwrap();
    let error = missing.call(Request::Check).unwrap_err();
    assert_eq!(error.class, ErrorClass::Config);
    assert!(error.message.contains("no-such-program-elver"), "{error}");
}

#[test]
fn arguments_are_literal_and_a_shell_is_opt_in() {
    let dir = tempdir().unwrap();
    let prog = script(
        dir.path(),
        "args.py",
        "import json, sys\nprint(json.dumps({'id': 1, 'v': ' '.join(sys.argv[1:])}))\n",
    );
    let tricky = "a b; rm -rf / $(whoami) *";
    let got = read(source_config(json!(["python3", prog, tricky]), json!({}))).unwrap();
    assert_eq!(got.rows, [pair(1, tricky)]);

    let got = read(source_config(
        json!(["printf '{\"id\": 1, \"v\": \"%s\"}\\n' \"$1\"", "sh", "via shell"]),
        json!({ "shell": true }),
    ))
    .unwrap();
    assert_eq!(got.rows, [pair(1, "via shell")]);
}

#[test]
fn placeholders_env_and_cwd_reach_the_program() {
    let dir = tempdir().unwrap();
    let work = dir.path().join("work");
    fs::create_dir(&work).unwrap();
    fs::write(work.join("here.txt"), "from cwd").unwrap();
    let prog = script(
        dir.path(),
        "where.py",
        "import json, os, sys\nprint(json.dumps({'id': 1, 'v': sys.argv[1] + '|' + os.environ['ELVER_STREAM'] + '|' + os.environ['TOKEN'] + '|' + open('here.txt').read()}))\n",
    );
    let config = source_config(
        json!(["python3", prog, "stream={stream}"]),
        json!({ "cwd": work, "env": { "TOKEN": "s3cret" } }),
    );
    let got = read(config).unwrap();
    assert_eq!(got.rows, [pair(1, "stream=command|command|s3cret|from cwd")]);
}

#[test]
fn an_unknown_placeholder_is_a_config_error() {
    let error = match start(Role::Source, source_config(json!(["echo", "{nope}"]), json!({}))) {
        Ok(_) => panic!("an unknown placeholder was accepted"),
        Err(e) => e,
    };
    assert_eq!(error.class, ErrorClass::Config);
    assert!(error.message.contains("{nope}"), "{error}");
}

#[test]
fn env_values_stay_out_of_errors() {
    let dir = tempdir().unwrap();
    let prog =
        script(dir.path(), "fail.py", "import sys\nsys.stderr.write('nope\\n')\nsys.exit(1)\n");
    let config =
        source_config(json!(["python3", prog]), json!({ "env": { "TOKEN": "c4n4ry-secret" } }));
    let error = read(config).unwrap_err();
    assert!(!error.message.contains("c4n4ry"), "{error}");
}

#[test]
fn a_hanging_command_is_stopped_at_the_timeout() {
    let dir = tempdir().unwrap();
    let prog = script(dir.path(), "hang.py", "import time\ntime.sleep(60)\n");
    let began = Instant::now();
    let error = read(source_config(json!(["python3", prog]), json!({ "timeout": 1 }))).unwrap_err();
    assert!(began.elapsed() < Duration::from_secs(20), "took {:?}", began.elapsed());
    assert!(error.message.contains("did not finish in time"), "{error}");
}

#[test]
fn cancelling_stops_the_whole_process_group() {
    let dir = tempdir().unwrap();
    let pid_file = dir.path().join("child.pid");
    let prog = script(
        dir.path(),
        "spawn.py",
        &format!(
            "import subprocess, sys, time\nchild = subprocess.Popen(['sleep', '60'])\nopen({pid_file:?}, 'w').write(str(child.pid))\ntime.sleep(60)\n"
        ),
    );
    let client = start(Role::Source, source_config(json!(["python3", prog]), json!({}))).unwrap();
    let spec = OpenSpec {
        streams: vec![StreamOpen { stream: driver::stream("command"), cursor: None }],
        mode: ReadMode::Table,
    };
    let waiting = client.send(Request::OpenRead(spec)).unwrap();
    for _ in 0..100 {
        if pid_file.exists() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let child_pid: u32 = fs::read_to_string(&pid_file).unwrap().trim().parse().unwrap();
    client.call(Request::Cancel).unwrap();
    assert!(waiting.wait().is_err(), "a cancelled open reported success");
    let deadline = Instant::now() + Duration::from_secs(10);
    while Path::new(&format!("/proc/{child_pid}")).exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(!Path::new(&format!("/proc/{child_pid}")).exists(), "the grandchild survived");
}

#[test]
fn stderr_flooding_does_not_deadlock_a_large_output() {
    let dir = tempdir().unwrap();
    let prog = script(
        dir.path(),
        "flood.py",
        "import sys\nfor i in range(20000):\n    sys.stderr.write('x' * 100 + '\\n')\n    print('{\"id\": %d, \"v\": \"v\"}' % i)\n",
    );
    let got = read(source_config(json!(["python3", prog]), json!({}))).unwrap();
    assert_eq!(got.rows.len(), 20000);
}

#[test]
fn csv_json_array_and_records_read() {
    let dir = tempdir().unwrap();
    let csv = script(
        dir.path(),
        "csv.py",
        "print('id,v,note')\nprint('1,\"a,b\",')\nprint('2,\"say \"\"hi\"\"\",x')\n",
    );
    let got = read(source_config(json!(["python3", csv]), json!({ "format": "csv" }))).unwrap();
    assert_eq!(got.rows[0], [Cell::Int(1), Cell::text("a,b"), Cell::Null]);
    assert_eq!(got.rows[1], [Cell::Int(2), Cell::text("say \"hi\""), Cell::text("x")]);

    let array = script(
        dir.path(),
        "array.py",
        "print('{\"data\": {\"items\": [{\"id\": 1, \"v\": \"a\"}, {\"id\": 2, \"v\": \"b\"}]}}')\n",
    );
    let got =
        read(source_config(json!(["python3", array]), json!({ "records": "data.items" }))).unwrap();
    assert_eq!(got.rows, [pair(1, "a"), pair(2, "b")]);

    let plain = script(dir.path(), "plain.py", "print('[{\"id\": 3, \"v\": \"c\"}]')\n");
    let got = read(source_config(json!(["python3", plain]), json!({}))).unwrap();
    assert_eq!(got.rows, [pair(3, "c")]);
}

#[test]
fn bad_rows_are_rejected_with_their_content() {
    let dir = tempdir().unwrap();
    let prog = script(
        dir.path(),
        "bad.py",
        "print('{\"id\": 1, \"v\": \"a\"}')\nprint('{\"id\": \"no\", \"v\": \"b\"}')\nprint('not json')\nprint('{\"id\": 2, \"v\": \"c\"}')\n",
    );
    let client = start(
        Role::Source,
        source_config(
            json!(["python3", prog]),
            json!({ "types": { "id": "bigint", "v": "text" } }),
        ),
    )
    .unwrap();
    let (good, bad) = driver::bad_rows(&client, "command", None, &[]).unwrap();
    assert_eq!(good, 2);
    assert_eq!(bad.len(), 2, "{bad:?}");
    assert!(bad.iter().any(|row| row.3.contains("\"no\"")), "{bad:?}");
}

#[test]
fn empty_output_needs_declared_types() {
    let dir = tempdir().unwrap();
    let prog = script(dir.path(), "empty.py", "pass\n");
    let error = read(source_config(json!(["python3", prog]), json!({}))).unwrap_err();
    assert!(error.message.contains("no columns"), "{error}");
    let got = read(source_config(
        json!(["python3", prog]),
        json!({ "types": { "id": "bigint", "v": "text" }, "key": ["id"] }),
    ))
    .unwrap();
    assert!(got.rows.is_empty());
    assert_eq!(got.schema.fields.len(), 2);
}

#[test]
fn resume_carries_the_position_and_changes() {
    let dir = tempdir().unwrap();
    let prog = script(
        dir.path(),
        "feed.py",
        "import os, sys\nposition = sys.argv[1]\nif position == '':\n    print('{\"id\": 1, \"v\": \"a\"}')\n    open(os.environ['ELVER_POSITION_OUT'], 'w').write('10')\nelif position == '10':\n    print('{\"id\": 1, \"v\": \"b\", \"_elver_deleted\": false, \"_elver_seq\": 11}')\n    print('{\"id\": 2, \"v\": null, \"_elver_deleted\": true, \"_elver_seq\": 12}')\n    open(os.environ['ELVER_POSITION_OUT'], 'w').write('12')\nelse:\n    sys.stderr.write('ELVER_POSITION_LOST\\n')\n    sys.exit(3)\n",
    );
    let config = source_config(json!(["python3", prog, "{position}"]), json!({ "key": ["id"] }));
    let client = start(Role::Source, config).unwrap();
    let read_resumed = |position: Option<Value>| {
        driver::open(
            &client,
            &[driver::stream("command")],
            None,
            ReadMode::Resume { position, max_rows: None },
        )?;
        let plan = driver::plan(&client, 0, driver::spec(1))?;
        let changes = plan.changes;
        let got = driver::read_to_end(&client, plan)?;
        Ok::<_, Error>((changes, got))
    };
    let (changes, got) = read_resumed(None).unwrap();
    assert!(!changes);
    assert_eq!(got.rows, [pair(1, "a")]);
    assert_eq!(got.end.position, Some(json!("10")));
    let (changes, got) = read_resumed(got.end.position).unwrap();
    assert!(changes);
    assert_eq!(got.rows.len(), 2);
    assert_eq!(got.end.position, Some(json!("12")));
    let error = read_resumed(Some(json!("gone"))).unwrap_err();
    assert_eq!(error.class, ErrorClass::PositionLost);
}

#[test]
fn a_cursor_window_filters_or_is_pushed_down() {
    let dir = tempdir().unwrap();
    let prog = script(
        dir.path(),
        "rows.py",
        "for i in range(10):\n    print('{\"id\": %d, \"v\": \"v%d\"}' % (i, i))\n",
    );
    let client = start(Role::Source, source_config(json!(["python3", prog]), json!({}))).unwrap();
    let bounds = driver::open(&client, &[driver::stream("command")], Some("id"), ReadMode::Table)
        .unwrap()
        .remove(0)
        .unwrap();
    assert_eq!(bounds.max, Some(CursorValue::Int(9)));
    let window = Window {
        cursor: "id".into(),
        lower: Some(Bound { value: CursorValue::Int(2), inclusive: false }),
        upper: Some(Bound { value: CursorValue::Int(5), inclusive: true }),
        include_nulls: false,
    };
    let spec = ReadSpec { window: Some(window), ..driver::spec(2) };
    let plan = driver::plan(&client, 0, spec).unwrap();
    let got = driver::read_to_end(&client, plan).unwrap();
    assert_eq!(got.rows, [pair(3, "v3"), pair(4, "v4"), pair(5, "v5")]);

    // With {lower} and {upper} the program is run again with the window, and prints only it.
    let calls = dir.path().join("calls");
    let prog = script(
        dir.path(),
        "window.py",
        &format!(
            "import sys\nopen({calls:?}, 'a').write(sys.argv[1] + '..' + sys.argv[2] + '\\n')\nlow = int(sys.argv[1]) if sys.argv[1] else 0\nhigh = int(sys.argv[2]) if sys.argv[2] else 9\nfor i in range(low, high + 1):\n    print('{{\"id\": %d, \"v\": \"v\"}}' % i)\n"
        ),
    );
    let client = start(
        Role::Source,
        source_config(json!(["python3", prog, "{lower}", "{upper}"]), json!({})),
    )
    .unwrap();
    driver::open(&client, &[driver::stream("command")], Some("id"), ReadMode::Table).unwrap();
    let window = Window {
        cursor: "id".into(),
        lower: Some(Bound { value: CursorValue::Int(3), inclusive: true }),
        upper: Some(Bound { value: CursorValue::Int(4), inclusive: true }),
        include_nulls: false,
    };
    let plan =
        driver::plan(&client, 0, ReadSpec { window: Some(window), ..driver::spec(1) }).unwrap();
    let got = driver::read_to_end(&client, plan).unwrap();
    assert_eq!(got.rows, [pair(3, "v"), pair(4, "v")]);
    assert_eq!(fs::read_to_string(&calls).unwrap(), "..\n3..4\n");
}

#[test]
fn a_sink_command_acknowledges_with_its_exit_code() {
    let dir = tempdir().unwrap();
    let out = dir.path().join("out.jsonl");
    let prog = script(
        dir.path(),
        "sink.py",
        &format!(
            "import os, sys\ndata = sys.stdin.read()\nprint('took ' + os.environ['ELVER_ROWS'] + ' rows of ' + os.environ['ELVER_STREAM'] + ' by ' + os.environ['ELVER_MODE'])\nsys.stderr.write('diagnostics\\n')\nopen({out:?}, 'w').write(data)\n"
        ),
    );
    let config = json!({
        "run": ["python3", prog],
        "format": "json",
        "state": dir.path().join("state.json"),
    });
    load(config, WriteMode::Append, &[pair(1, "a"), pair(2, "b")]).unwrap();
    assert_eq!(
        fs::read_to_string(&out).unwrap(),
        "{\"id\":1,\"v\":\"a\"}\n{\"id\":2,\"v\":\"b\"}\n"
    );
}

#[test]
fn a_failing_sink_command_is_commit_unknown() {
    let dir = tempdir().unwrap();
    let prog = script(
        dir.path(),
        "sink.py",
        "import sys\nsys.stdin.read()\nsys.stderr.write('half way there\\n')\nsys.exit(1)\n",
    );
    let config = json!({
        "run": ["python3", prog],
        "format": "json",
        "state": dir.path().join("state.json"),
    });
    let error = load(config, WriteMode::Append, &[pair(1, "a")]).unwrap_err();
    assert_eq!(error.class, ErrorClass::CommitUnknown, "{error}");
    assert!(error.message.contains("half way there"), "{error}");
    assert!(error.message.contains("unknown"), "{error}");
}

#[test]
fn receipts_survive_in_the_state_file_and_not_without_it() {
    let dir = tempdir().unwrap();
    let prog = script(dir.path(), "sink.py", "import sys\nsys.stdin.read()\n");
    let config = json!({
        "run": ["python3", prog],
        "format": "json",
        "state": dir.path().join("state.json"),
    });
    load(config.clone(), WriteMode::Append, &[pair(1, "a")]).unwrap();
    // A new process finds the receipt and the schema.
    let client = start(Role::Sink, config).unwrap();
    let (loader, status) = driver::Loader::lock(client, "t", "run-2").unwrap();
    assert!(status.schema.is_some());
    assert_eq!(status.last_commit.as_ref().map(|r| r.run_id.as_str()), Some("run-1"));
    drop(loader);

    let config = json!({ "run": ["python3", prog], "format": "json", "state": "none" });
    load(config.clone(), WriteMode::Append, &[pair(1, "a")]).unwrap();
    let client = start(Role::Sink, config).unwrap();
    let (_loader, status) = driver::Loader::lock(client, "t", "run-2").unwrap();
    assert!(status.schema.is_none(), "state: none remembered a schema");
    assert!(status.last_commit.is_none());
}

#[test]
fn csv_and_arrow_cross_the_pipe_both_ways() {
    let dir = tempdir().unwrap();
    let out = dir.path().join("out.csv");
    let sink = script(
        dir.path(),
        "sink.py",
        &format!("import sys\nopen({out:?}, 'wb').write(sys.stdin.buffer.read())\n"),
    );
    let config = json!({
        "run": ["python3", sink],
        "format": "csv",
        "state": dir.path().join("state.json"),
    });
    load(config, WriteMode::Replace, &[pair(1, "a,b"), pair(2, "")]).unwrap();
    assert_eq!(fs::read_to_string(&out).unwrap(), "id,v\n1,\"a,b\"\n2,\"\"\n");

    // Arrow out of the sink, back into the source: types arrive exactly.
    let arrow = dir.path().join("out.arrow");
    let sink = script(
        dir.path(),
        "sink_arrow.py",
        &format!("import sys\nopen({arrow:?}, 'wb').write(sys.stdin.buffer.read())\n"),
    );
    let config = json!({
        "run": ["python3", sink],
        "format": "arrow",
        "state": dir.path().join("state.json"),
    });
    load(config, WriteMode::Append, &[pair(1, "a"), pair(2, "b")]).unwrap();
    let cat = script(
        dir.path(),
        "cat.py",
        &format!("import sys\nsys.stdout.buffer.write(open({arrow:?}, 'rb').read())\n"),
    );
    let got = read(source_config(json!(["python3", cat]), json!({ "format": "arrow" }))).unwrap();
    assert_eq!(got.rows, [pair(1, "a"), pair(2, "b")]);
    assert_eq!(got.schema.fields[0].ty, T::Int64);
}

#[test]
fn limits_are_declared_with_reasons() {
    let dir: TempDir = tempdir().unwrap();
    let prog = script(dir.path(), "sink.py", "import sys\nsys.stdin.read()\n");
    let client = start(
        Role::Sink,
        json!({ "run": ["python3", prog], "state": dir.path().join("state.json") }),
    )
    .unwrap();
    let limits = &client.info.capabilities.limits;
    for feature in
        [Feature::Merge, Feature::Deletes, Feature::Alter, Feature::Chunks, Feature::CommitTogether]
    {
        let limit = limits.iter().find(|l| l.feature == feature);
        assert!(limit.is_some_and(|l| !l.reason.is_empty()), "no limit for {feature:?}");
    }
    for feature in [
        Feature::Source,
        Feature::ReadTable,
        Feature::Cursor,
        Feature::Resume,
        Feature::ReadTogether,
        Feature::Sink,
        Feature::Append,
        Feature::Replace,
    ] {
        assert!(limits.iter().all(|l| l.feature != feature), "unexpected limit for {feature:?}");
    }
    // Merge is refused before any rows move, not discovered at commit.
    let error = load(
        json!({ "run": ["python3", prog], "state": dir.path().join("state.json") }),
        WriteMode::Merge,
        &[pair(1, "a")],
    )
    .unwrap_err();
    assert_eq!(error.class, ErrorClass::Config);
}

#[test]
fn config_mistakes_are_refused_without_running_anything() {
    let bad = |config: Value| match start(Role::Source, config) {
        Ok(_) => panic!("accepted a bad config"),
        Err(e) => e,
    };
    for (config, part) in [
        (json!({ "run": [] }), "must name a program"),
        (json!({ "run": [[]] }), "list of arguments"),
        (json!({ "run": ["echo"], "env": [] }), "env must be a mapping"),
        (json!({ "run": ["echo"], "env": { "A=B": "x" } }), "env names"),
        (json!({ "run": ["echo"], "env": { "A": [] } }), "env values must be text"),
        (json!({ "run": ["echo"], "delimiter": "ab" }), "one character"),
        (json!({ "run": ["echo"], "delimiter": ",", "quote": "," }), "must differ"),
        (json!({ "run": ["echo"], "columns": ["id"] }), "header: false"),
        (json!({ "run": ["echo"], "header": false, "columns": [1] }), "list of names"),
        (json!({ "run": ["echo"], "null": 3 }), "null must be a text"),
        (json!({ "run": ["echo"], "records": "a..b" }), "records must be keys"),
        (json!({ "run": ["echo"], "streams": [1] }), "list of stream names"),
    ] {
        let error = bad(source_config(config["run"].clone(), {
            let mut extra = config.clone();
            extra.as_object_mut().unwrap().remove("run");
            extra
        }));
        assert!(error.message.contains(part), "{part:?} not in {error}");
    }
    // Numbers and booleans in run and env are taken as their text.
    let dir = tempdir().unwrap();
    let prog = script(
        dir.path(),
        "args.py",
        "import json, os, sys\nprint(json.dumps({'id': 1, 'v': sys.argv[1] + sys.argv[2] + os.environ['N'] + os.environ['B']}))\n",
    );
    let got = read(source_config(
        json!(["python3", prog, 42, true]),
        json!({ "env": { "N": 7, "B": false } }),
    ))
    .unwrap();
    assert_eq!(got.rows, [pair(1, "42true7false")]);
    // Literal braces pass through.
    let prog = script(
        dir.path(),
        "braces.py",
        "import json, sys\nprint(json.dumps({'id': 1, 'v': sys.argv[1]}))\n",
    );
    let got =
        read(source_config(json!(["python3", prog, "{{stream}} {not a placeholder}"]), json!({})))
            .unwrap();
    assert_eq!(got.rows, [pair(1, "{stream} {not a placeholder}")]);
}

#[test]
fn csv_variants_read() {
    let dir = tempdir().unwrap();
    let prog = script(
        dir.path(),
        "csv.py",
        "import sys\nsys.stdout.write('skip me\\n1\\ta\\tNULL\\n2\\t\"\"\\t\"NULL\"\\n3\\tb\\n')\n",
    );
    let got = read(source_config(
        json!(["python3", prog]),
        json!({
            "format": "csv", "header": false, "columns": ["id", "v", "note"],
            "delimiter": "\\t", "skip_rows": 1, "null": ["", "NULL"], "quoted_null": true,
            "short_rows": "null",
        }),
    ))
    .unwrap();
    assert_eq!(got.rows[0], [Cell::Int(1), Cell::text("a"), Cell::Null]);
    assert_eq!(got.rows[1], [Cell::Int(2), Cell::Null, Cell::Null]);
    assert_eq!(got.rows[2], [Cell::Int(3), Cell::text("b"), Cell::Null]);

    // Torn and over-wide records are bad rows; no header and no columns names them.
    let prog = script(
        dir.path(),
        "torn.py",
        "import sys\nsys.stdout.write('1,a\\n2,b,extra\\n3,\"never closed')\n",
    );
    let client = start(
        Role::Source,
        source_config(json!(["python3", prog]), json!({ "format": "csv", "header": false })),
    )
    .unwrap();
    let (good, bad) = driver::bad_rows(&client, "command", None, &[]).unwrap();
    assert_eq!(good, 1);
    assert_eq!(bad.len(), 2, "{bad:?}");
}

#[test]
fn json_and_arrow_mistakes_are_named() {
    let dir = tempdir().unwrap();
    let cases: Vec<(String, Value, &str)> = vec![
        ("print('[1, 2]')\n".into(), json!({}), "not an object"),
        ("print('{\"a\": 1}')\n".into(), json!({ "records": "data.items" }), "no \"data.items\""),
        ("print('{\"data\": 3}')\n".into(), json!({ "records": "data" }), "list of objects"),
        (
            "print('{\"id\": 1, \"id2\": 2}')\nprint('{\"id\": 2}')\n".into(),
            json!({ "sample_rows": 1 }),
            "id",
        ),
        ("print('{\"_elver_deleted\": true, \"id\": 1}')\n".into(), json!({}), "only one of"),
        (
            "print('{\"id\": 1, \"_elver_deleted\": true, \"_elver_seq\": 1}')\n".into(),
            json!({}),
            "key must name",
        ),
        ("print('{\"_elver_other\": 1}')\n".into(), json!({}), "reserved"),
    ];
    for (i, (body, extra, part)) in cases.into_iter().enumerate() {
        let prog = script(dir.path(), &format!("case{i}.py"), &body);
        match read(source_config(json!(["python3", prog]), extra)) {
            Ok(got) => {
                // The sample_rows case reads, with the later key left out.
                assert!(part == "id" && got.schema.fields.len() == 2, "case {i}: {got:?}");
            }
            Err(e) => assert!(e.message.contains(part), "case {i}: {part:?} not in {e}"),
        }
    }
    let prog = script(dir.path(), "notarrow.py", "print('hello')\n");
    let error =
        read(source_config(json!(["python3", prog]), json!({ "format": "arrow" }))).unwrap_err();
    assert!(error.message.contains("Arrow IPC"), "{error}");
    // Duplicate CSV columns are refused.
    let prog = script(dir.path(), "dup.py", "print('id,id')\nprint('1,2')\n");
    let error =
        read(source_config(json!(["python3", prog]), json!({ "format": "csv" }))).unwrap_err();
    assert!(error.message.contains("twice"), "{error}");
}

#[test]
fn discover_names_streams_and_per_stream_settings_apply() {
    let dir = tempdir().unwrap();
    let prog = script(
        dir.path(),
        "streams.py",
        "import json, os\nprint(json.dumps({'id': 1, 'v': os.environ['ELVER_STREAM']}))\n",
    );
    let client = start(
        Role::Source,
        source_config(json!(["python3", prog]), json!({ "streams": ["orders", "customers"] })),
    )
    .unwrap();
    let found = driver::discover(&client).unwrap();
    let names: Vec<&str> = found.iter().map(|s| s.id.name.as_str()).collect();
    assert_eq!(names, ["customers", "orders"]);
    let got = driver::read_table(&client, "orders", 1, 0).unwrap();
    assert_eq!(got.rows, [pair(1, "orders")]);

    // A stream with its own run.
    let other = script(dir.path(), "other.py", "print('{\"id\": 9, \"v\": \"own\"}')\n");
    let client = driver::start(
        PROGRAM,
        Role::Source,
        &source_config(json!(["python3", prog]), json!({})),
        &[("special", json!({ "run": ["python3", other] }))],
    )
    .unwrap();
    let found = driver::discover(&client).unwrap();
    assert!(found.iter().any(|s| s.id.name == "special"), "{found:?}");
    let got = driver::read_table(&client, "special", 1, 0).unwrap();
    assert_eq!(got.rows, [pair(9, "own")]);
}

#[test]
fn sink_variants_and_refusals() {
    let dir = tempdir().unwrap();
    let out = dir.path().join("out.json");
    let prog = script(
        dir.path(),
        "sink.py",
        &format!("import sys\nopen({out:?}, 'w').write(sys.stdin.read())\n"),
    );
    // JSON array shape.
    load(
        json!({ "run": ["python3", prog], "format": "json", "json_format": "array",
                "state": dir.path().join("state.json") }),
        WriteMode::Append,
        &[pair(1, "a")],
    )
    .unwrap();
    assert_eq!(fs::read_to_string(&out).unwrap(), "[\n{\"id\":1,\"v\":\"a\"}\n]\n");
    // Bad sink settings.
    for (config, part) in [
        (
            json!({ "run": ["python3", prog], "format": "csv", "quote": "" }),
            "quote cannot be empty",
        ),
        (json!({ "run": ["python3", prog], "format": "csv", "null": "," }), "null cannot contain"),
    ] {
        match start(Role::Sink, config) {
            Ok(_) => panic!("accepted a bad sink config"),
            Err(e) => assert!(e.message.contains(part), "{part:?} not in {e}"),
        }
    }
    // Check refuses a state file in a missing folder, and a missing cwd.
    let client = start(
        Role::Sink,
        json!({ "run": ["python3", prog], "state": dir.path().join("nope/state.json") }),
    )
    .unwrap();
    assert!(client.call(Request::Check).is_err());
    let client = start(
        Role::Source,
        source_config(json!(["python3", prog]), json!({ "cwd": dir.path().join("nope") })),
    )
    .unwrap();
    assert!(client.call(Request::Check).is_err());
    // A corrupt state file is named at lock, not silently discarded.
    let state = dir.path().join("corrupt.json");
    fs::write(&state, "not json").unwrap();
    let error = load(
        json!({ "run": ["python3", prog], "state": state }),
        WriteMode::Append,
        &[pair(1, "a")],
    )
    .unwrap_err();
    assert!(error.message.contains("state file"), "{error}");
}

#[test]
fn a_sink_timeout_and_a_signal_are_commit_unknown() {
    let dir = tempdir().unwrap();
    let hang =
        script(dir.path(), "hang.py", "import sys, time\nsys.stdin.read()\ntime.sleep(60)\n");
    let error = load(
        json!({ "run": ["python3", hang], "timeout": 1, "state": dir.path().join("s.json") }),
        WriteMode::Append,
        &[pair(1, "a")],
    )
    .unwrap_err();
    assert_eq!(error.class, ErrorClass::CommitUnknown, "{error}");
    let kill = script(
        dir.path(),
        "kill.py",
        "import os, signal, sys\nsys.stdin.read()\nos.kill(os.getpid(), signal.SIGKILL)\n",
    );
    let error = load(
        json!({ "run": ["python3", kill], "state": dir.path().join("s.json") }),
        WriteMode::Append,
        &[pair(1, "a")],
    )
    .unwrap_err();
    assert_eq!(error.class, ErrorClass::CommitUnknown, "{error}");
    assert!(error.message.contains("signal"), "{error}");
}

#[test]
fn resume_bounds_and_projection_mistakes() {
    let dir = tempdir().unwrap();
    let prog = script(
        dir.path(),
        "rows.py",
        "for i in range(5):\n    print('{\"id\": %d, \"v\": \"v\"}' % i)\n",
    );
    let client = start(Role::Source, source_config(json!(["python3", prog]), json!({}))).unwrap();
    // A position this command did not write.
    let error = driver::open(
        &client,
        &[driver::stream("command")],
        None,
        ReadMode::Resume { position: Some(json!(42)), max_rows: None },
    )
    .unwrap_err();
    assert_eq!(error.class, ErrorClass::PositionLost);
    // max_rows cuts a program that ignores it, and the position does not move.
    driver::open(
        &client,
        &[driver::stream("command")],
        None,
        ReadMode::Resume { position: Some(json!("7")), max_rows: Some(2) },
    )
    .unwrap();
    let plan = driver::plan(&client, 0, driver::spec(1)).unwrap();
    let got = driver::read_to_end(&client, plan).unwrap();
    assert_eq!(got.rows.len(), 2);
    assert!(got.end.more);
    assert_eq!(got.end.position, Some(json!("7")));
    // Unknown cursor and unknown projected column.
    let error = driver::open(&client, &[driver::stream("command")], Some("nope"), ReadMode::Table)
        .unwrap_err();
    assert!(error.message.contains("nope"), "{error}");
    driver::open(&client, &[driver::stream("command")], None, ReadMode::Table).unwrap();
    let spec = ReadSpec { columns: Some(vec!["nope".into()]), ..driver::spec(1) };
    let error = driver::plan(&client, 0, spec).unwrap_err();
    assert!(error.message.contains("nope"), "{error}");
}

#[test]
fn saved_rows_cannot_be_read_back() {
    let dir = tempdir().unwrap();
    let prog = script(dir.path(), "sink.py", "import sys\nsys.stdin.read()\n");
    // The saved role is configured from the sink settings it shares with the source.
    let client = driver::start(
        PROGRAM,
        Role::Saved,
        &json!({ "run": ["python3", prog], "format": "json" }),
        &[],
    );
    match client {
        Ok(_) => panic!("saved was accepted"),
        Err(e) => assert!(e.message.contains("no rows"), "{e}"),
    }
}
