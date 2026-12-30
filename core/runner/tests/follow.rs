//! A run that follows, over real connector processes. What happens between two rounds is done
//! while the first of them reports, so nothing here depends on time.

mod common;
use common::*;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::Arc;

const EVERY: Duration = Duration::from_millis(5);

struct Followed {
    ended: Result<Option<Report>, Vec<Failure>>,
    events: Vec<Event>,
    /// Connector processes.
    started: u32,
}

impl Followed {
    fn stopped(self) -> Self {
        assert!(matches!(self.ended, Ok(None)), "{:?}", self.ended);
        self
    }
    /// Rows of each round, and `None` for those without anything new.
    fn rounds(&self) -> Vec<Option<u64>> {
        let round = |e: &Event| match e {
            Event::Round(r) => Some(Some(r.streams.iter().map(|s| s.rows).sum())),
            Event::NothingNew => Some(None),
            _ => None,
        };
        self.events.iter().filter_map(round).collect()
    }
    fn warnings<'a>(&'a self) -> Vec<&'a str> {
        let text = |e: &'a Event| match e {
            Event::Warning { message, .. } => Some(message.as_str()),
            _ => None,
        };
        self.events.iter().filter_map(text).collect()
    }
}

/// Follows with one step after each round, and stops after the last.
fn follow(runner: Runner, p: &Pipeline, every: Duration, steps: &[&dyn Fn()]) -> Followed {
    let (cancel, started) = (Cancel::default(), Arc::new(AtomicU32::new(0)));
    let (mut runner, count) = (runner, started.clone());
    let find = std::mem::replace(&mut runner.find, Box::new(|_| unreachable!()));
    runner.find = Box::new(move |name| {
        count.fetch_add(1, SeqCst);
        find(name)
    });
    let (mut events, mut steps) = (vec![], steps.iter());
    let until = Instant::now() + Duration::from_secs(30);
    let ended = runner.follow(p, every, &cancel, &mut |event| {
        if let Event::Round(_) | Event::NothingNew = event {
            match steps.next() {
                Some(step) => step(),
                None => cancel.cancel(),
            }
        }
        assert!(Instant::now() < until, "it takes too long: {event:?}");
        events.push(event);
    });
    Followed { ended, events, started: started.load(SeqCst) }
}

fn tables(dir: &Path, tables: &[(&str, &[Row], Option<&str>)]) {
    let each = tables.iter().map(|(name, rows, extra)| {
        (name.to_string(), json!({"rows": rows, "unique": true, "extra": extra}))
    });
    write(dir, "source.json", &Value::Object(each.collect()));
}
fn records(dir: &Path) -> Vec<String> {
    let store = Store::open(&dir.join("state.db")).unwrap();
    store.runs("test", 99).unwrap().into_iter().map(|r| r.status).collect()
}
fn receipts(dir: &Path) -> usize {
    read(dir, "target.json")["t"]["receipts"].as_array().unwrap().len()
}

#[test]
fn rounds_load_what_is_new_with_the_same_processes() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    set_source(dir, &rows(0..5));
    let mut p = table(dir, Some(cursor("at")), Some(WriteMode::Append));
    p.streams[0] = Stream { read: Some(cursor("at")), ..stream("*") };
    p.streams[0].write = Some(WriteMode::Append);
    let more = rows(0..8);
    let done = follow(
        runner(dir),
        &p,
        EVERY,
        &[
            &|| set_source(dir, &more),
            &|| {},
            // A new column and a new table.
            &|| tables(dir, &[("t", &rows(0..9), Some("x")), ("u", &rows(0..2), None)]),
            &|| {},
        ],
    )
    .stopped();
    assert_eq!(done.rounds(), [Some(5), Some(3), None, Some(3), None]);
    assert_eq!((target(dir), done.started), (rows(0..9), 2));
    let all = read(dir, "target.json");
    assert_eq!(all["t"]["schema"]["fields"][3]["name"], "x");
    assert_eq!(all["u"]["rows"].as_array().unwrap().len(), 2);
    assert_eq!(records(dir), ["stopped", "succeeded", "succeeded", "succeeded"]);
    // It goes on from there, in either way.
    set_source(dir, &rows(0..10));
    assert_eq!(good(dir, &p).streams[0].rows, 1);
}

#[test]
fn connectors_are_started_anew_after_a_while() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    set_source(dir, &rows(0..5));
    let p = table(dir, Some(cursor("at")), Some(WriteMode::Append));
    let mut runner = runner(dir);
    runner.tuning.renewal = Duration::ZERO;
    let done = follow(runner, &p, EVERY, &[&|| set_source(dir, &rows(0..8))]).stopped();
    assert_eq!(done.rounds(), [Some(5), Some(3)]);
    assert_eq!((target(dir), done.started), (rows(0..8), 4));
}

#[test]
fn a_merge_reads_the_newest_rows_once_more_and_then_is_quiet() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let held = |rows: &[Row]| {
        write(dir, "source.json", &json!({"t": {"rows": rows, "unique": false}}));
    };
    held(&rows(0..5));
    let p = table(dir, Some(cursor("at")), None);
    let mut late = rows(0..5);
    late.push((9, Some(4), "late".into()));
    let nothing = || {};
    let mut steps: Vec<&dyn Fn()> = vec![&nothing; 30];
    let add = || held(&late);
    steps[0] = &add;
    let done = follow(runner(dir), &p, EVERY, &steps).stopped();
    assert_eq!(done.rounds()[..3], [Some(5), None, None]);
    assert_eq!((target(dir), receipts(dir)), (late.clone(), 2));
    assert_eq!(records(dir), ["stopped", "succeeded"]);
    let store = Store::open(&dir.join("state.db")).unwrap();
    assert_eq!(store.latest_commits("test").unwrap()[0].rows, 2);
}

#[test]
fn trouble_that_passes_is_waited_for_and_no_row_is_lost_or_doubled() {
    for name in [
        "read_exit",
        "read_transient",
        "write_exit",
        "open",
        "commit_transient",
        "commit_exit_before",
        "commit_exit_after",
    ] {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path();
        set_source(dir, &rows(0..5));
        let p = table(dir, Some(cursor("at")), Some(WriteMode::Append));
        let add = |to| {
            set_source(dir, &rows(0..to));
            fault(dir, name, 1);
        };
        let nothing = || {};
        let mut steps: Vec<&dyn Fn()> = vec![&nothing; 12];
        let (a, b) = (|| add(20), || add(40));
        (steps[0], steps[6]) = (&a, &b);
        let done = follow(runner(dir), &p, EVERY, &steps).stopped();
        assert_eq!(target(dir), rows(0..40), "{name}");
        assert!(done.started > 2, "{name}");
        let landed = name == "commit_exit_after";
        let tried = done.events.iter().any(|e| matches!(e, Event::Retrying { .. }));
        assert_eq!(tried, !landed, "{name}: {:?}", done.events);
        assert_eq!(records(dir).first().unwrap(), "stopped", "{name}");
    }
}

/// Nothing says so until the next round asks them.
#[test]
fn connectors_that_die_while_nothing_goes_on_are_replaced() {
    for side in ["a", "b"] {
        let d = tempfile::tempdir().unwrap();
        let (a, b) = (d.path().join("a"), d.path().join("b"));
        for dir in [&a, &b] {
            std::fs::create_dir(dir).unwrap();
            std::fs::write(dir.join("exclusive-use"), "").unwrap();
        }
        set_source(&a, &rows(0..5));
        let mut p = pipeline("table", &a, "table", &b, &["t"]);
        p.streams[0].read = Some(cursor("at"));
        let kill = || {
            let pid = std::fs::read_to_string(d.path().join(side).join("exclusive-use")).unwrap();
            assert!(Command::new("kill").args(["-9", &pid]).status().unwrap().success());
            set_source(&a, &rows(0..7));
        };
        let steps: [&dyn Fn(); 4] = [&kill, &|| {}, &|| {}, &|| {}];
        let done = follow(runner(d.path()), &p, EVERY, &steps).stopped();
        assert_eq!((target(&b), done.started), (rows(0..7), 4), "{side}");
        assert!(done.warnings().is_empty(), "{:?}", done.warnings());
    }
}

#[test]
fn a_system_that_is_away_is_waited_for_without_an_end() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    set_source(dir, &rows(0..5));
    fault(dir, "check", 9);
    let p = table(dir, Some(cursor("at")), None);
    let mut r = runner(dir);
    r.tuning.backoff = Duration::from_millis(1);
    let done = follow(r, &p, EVERY, &[]).stopped();
    let waits = done.events.iter().filter_map(|e| match e {
        Event::Reconnecting { wait, .. } => Some(wait.as_millis()),
        _ => None,
    });
    assert_eq!(waits.collect::<Vec<_>>(), [1, 2, 4, 8, 16, 32, 64, 64, 64]);
    assert_eq!(target(dir), rows(0..5));

    // It can be stopped meanwhile.
    fault(dir, "check", 99);
    let (r, cancel) = (runner(dir), Cancel::default());
    let ended = r.follow(&p, EVERY, &cancel, &mut |_| cancel.cancel());
    assert!(matches!(ended, Ok(None)), "{ended:?}");
    assert_eq!(records(dir)[0], "stopped");
}

#[test]
fn a_failure_for_good_ends_it_after_the_other_streams() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    tables(dir, &[("t", &rows(0..2), None), ("u", &rows(0..2), None)]);
    let mut p = pipeline("table", dir, "table", dir, &["t", "u"]);
    p.streams.iter_mut().for_each(|s| s.read = Some(cursor("at")));
    let mut wrong = rows(0..3);
    wrong[2].2 = "BAD".into();
    let step = || tables(dir, &[("t", &wrong, None), ("u", &rows(0..3), None)]);
    let done = follow(runner(dir), &p, EVERY, &[&step]);
    let report = done.ended.unwrap().expect("not stopped");
    assert_eq!(report.streams.len(), 2);
    assert_eq!(report.streams[0].failure.as_ref().unwrap().class, ErrorClass::BadRows);
    assert!(report.streams[1].failure.is_none());
    let u = read(dir, "target.json")["u"]["rows"].as_array().unwrap().len();
    assert_eq!((u, records(dir)), (3, vec!["failed".into(), "succeeded".to_string()]));

    // Nor does it wait for a table that is gone.
    write(dir, "source.json", &json!({"u": {}}));
    let problems = follow(runner(dir), &p, EVERY, &[]).ended.unwrap_err();
    assert!(problems[0].what.contains("no stream"), "{problems:?}");
    assert_eq!(records(dir)[0], "failed");
}

#[test]
fn bad_rows_count_for_each_round_and_are_not_repeated() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let bad = |to: i64, wrong: &[usize]| {
        let mut all = rows(0..to);
        wrong.iter().for_each(|i| all[*i].2 = "BAD".into());
        set_source(dir, &all);
    };
    bad(3, &[1]);
    let mut p = table(dir, Some(cursor("at")), Some(WriteMode::Append));
    p.streams[0].max_rejected = Limit::Rows(1);
    let steps: [&dyn Fn(); 5] = [&|| bad(5, &[1, 3]), &|| bad(6, &[5]), &|| {}, &|| {}, &|| {}];
    let done = follow(runner(dir), &p, EVERY, &steps).stopped();
    assert_eq!(done.rounds()[..3], [Some(2), Some(1), None]);
    let said = done.warnings();
    assert!(said.len() == 1 && said[0].contains("1 bad rows were not loaded"), "{said:?}");
}

#[test]
fn what_cannot_go_on_is_refused() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    set_source(dir, &rows(0..5));
    let refused = |p: &Pipeline, env: Option<&'static str>| {
        let mut r = runner(dir);
        let find = std::mem::replace(&mut r.find, Box::new(|_| unreachable!()));
        r.find = Box::new(move |name| {
            let mut command = find(name)?;
            env.map(|e| command.env(e, "1"));
            Ok(command)
        });
        let mut problems = follow(r, p, EVERY, &[]).ended.unwrap_err();
        assert_eq!((problems.len(), problems[0].class), (1, ErrorClass::Config));
        problems.remove(0)
    };
    let f = refused(&table(dir, None, None), None);
    assert!(f.what.ends_with("cannot be followed: t") && !f.next.contains("resume"), "{f}");
    assert!(f.next.contains("cursor"), "{f}");
    write(
        dir,
        "log.json",
        &json!({"first": 0, "base": {}, "events": [], "tables": {"t": {"schema": {"fields": [
            {"name": "id", "type": {"kind": "int64"}, "nullable": false}]}, "key": ["id"]}}}),
    );
    let mut p = pipeline("ledger", dir, "ledger", dir, &["t"]);
    let f = refused(&p, None);
    assert!(f.next.contains("read: resume"), "{f}");
    p.streams[0].read = Some(Read::Resume);
    let f = refused(&p, Some("LEDGER_FORGETS"));
    assert!(f.what.contains("keeps no record"), "{f}");
    let mut p = table(dir, Some(cursor("at")), None);
    p.source.settings["path"] = "-".into();
    assert!(refused(&p, None).what.contains("standard input"));
    p.source.settings = json!({"run": ["date"]});
    assert!(refused(&p, None).what.contains("programs"));
    assert!(!dir.join("target.json").exists());
}

fn log(dir: &Path, first: u64, ids: &[(&str, i64)]) {
    let column = json!({"name": "id", "type": {"kind": "int64"}, "nullable": false});
    let def = json!({"schema": {"fields": [column]}, "key": ["id"]});
    let event = |(name, id): &(&str, i64)| json!({"stream": name, "row": [{"Int": id}]});
    let events: Vec<_> = ids.iter().map(event).collect();
    let log = json!({"first": first, "tables": {"t": def, "u": def}, "base": {}, "events": events});
    write(dir, "log.json", &log);
}
fn held(dir: &Path, name: &str) -> (usize, usize) {
    let db = read(dir, "db.json");
    let count = |what: &str| db["tables"][name][what].as_array().map_or(0, Vec::len);
    (count("rows"), count("receipts"))
}

/// Every commit may be a file, so a position alone is not worth one until some time has passed.
#[test]
fn changes_of_other_tables_do_not_cause_commits() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    log(dir, 0, &[("t", 1)]);
    let mut p = pipeline("ledger", dir, "ledger", dir, &["t"]);
    p.streams[0].read = Some(Read::Resume);
    let add = |name: &str, id: i64| {
        let mut log = read(dir, "log.json");
        log["events"].as_array_mut().unwrap().push(json!({"stream": name, "row": [{"Int": id}]}));
        write(dir, "log.json", &log);
    };
    let other = || add("u", 1);
    let kept = || {
        assert_eq!(read(dir, "log.json")["first"], 1, "the source keeps what is not committed");
        add("u", 2);
    };
    let ours = || add("t", 2);
    let steps: [&dyn Fn(); 5] = [&other, &kept, &|| {}, &ours, &|| {}];
    let done = follow(runner(dir), &p, EVERY, &steps).stopped();
    assert_eq!(done.rounds(), [Some(1), None, None, None, Some(1), None]);
    assert_eq!((held(dir, "t").0, read(dir, "log.json")["first"].clone()), (2, 4.into()));
    assert_eq!(done.started, 2);
}

/// Two streams that have much to load take turns, and rounds follow at once.
#[test]
fn a_stream_with_more_to_load_does_not_hold_up_the_others() {
    let d = tempfile::tempdir().unwrap();
    let (a, b) = (d.path().join("a"), d.path().join("b"));
    std::fs::create_dir(&a).unwrap();
    std::fs::create_dir(&b).unwrap();
    log(&a, 0, &(0..30).map(|n| ("t", n)).collect::<Vec<_>>());
    let mut p = pipeline("ledger", &a, "ledger", &b, &["t"]);
    p.streams[0].read = Some(Read::Resume);
    let mut r = runner(d.path());
    r.tuning.chunk_rows = 10;
    let began = Instant::now();
    let short = follow(r, &p, Duration::from_nanos(1), &[&|| {}, &|| {}]).stopped();
    assert_eq!(short.rounds(), [Some(10); 3]);
    assert_eq!(held(&b, "t").0, 30);

    log(&a, 30, &(30..60).map(|n| ("t", n)).collect::<Vec<_>>());
    let mut r = runner(d.path());
    r.tuning.chunk_rows = 10;
    let long = follow(r, &p, Duration::from_secs(20), &[]).stopped();
    assert_eq!(long.rounds(), [Some(30)], "within one turn");
    assert!(began.elapsed() < Duration::from_secs(20), "stopped while it waited");
}

#[test]
fn stopping_in_the_middle_of_a_load_is_no_failure() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    set_source(dir, &rows(0..600));
    let mut p = table(dir, Some(cursor("at")), Some(WriteMode::Append));
    p.source.settings["slow"] = 20.into();
    let cancel = Cancel::default();
    let ended = runner(dir).follow(&p, EVERY, &cancel, &mut |event| {
        if matches!(event, Event::Progress { .. }) {
            cancel.cancel();
        }
    });
    assert!(matches!(ended, Ok(None)), "{ended:?}");
    assert_eq!((target(dir), records(dir)), (vec![], vec!["stopped".to_string()]));

    // An answer that does not come in time is found by the next start.
    p.source.settings["slow"] = 0.into();
    fault(dir, "commit_hang_after", 1);
    fault(dir, "lookup", 1);
    let (cancel, mut said) = (Cancel::default(), vec![]);
    let ended = std::thread::scope(|s| {
        s.spawn(|| {
            let file = dir.join("fault-commit_hang_after");
            wait_for(|| std::fs::read(&file).is_ok_and(|n| n == b"0"));
            cancel.cancel();
        });
        runner(dir).follow(&p, EVERY, &cancel, &mut |event| {
            if let Event::Warning { message, .. } = event {
                said.push(message);
            }
        })
    });
    assert!(matches!(ended, Ok(None)), "{ended:?}");
    assert!(said.iter().any(|w| w.contains("The next start reads that")), "{said:?}");
    follow(runner(dir), &p, EVERY, &[]).stopped();
    assert_eq!(target(dir), rows(0..600));
}
