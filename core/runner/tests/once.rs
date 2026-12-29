//! A destination without receipts, such as a pipe or a program: whatever goes wrong, nothing is
//! sent to it twice.

mod common;
use common::*;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::Arc;

const ROWS: u64 = 1000;

/// Adds the numbers to a target of the fake connector, so that sending them twice shows.
fn forgetful(dir: &Path, fault: Option<&str>) -> Pipeline {
    let mut p = pipeline("fake", dir, "fake", dir, &["numbers"]);
    p.source.settings = json!({ "rows": ROWS });
    p.sink.settings = json!({ "dir": dir, "forgets": true, "fault": fault });
    (p.streams[0].read, p.streams[0].write) = (Some(Read::Full), Some(WriteMode::Append));
    p
}

fn sent(dir: &Path) -> u64 {
    let there = dir.join("numbers.json").exists();
    if there {
        read(dir, "numbers.json")["rows"].as_u64().unwrap()
    } else {
        0
    }
}

/// Runs, and returns how many processes that took as well.
fn counted(dir: &Path, p: &Pipeline) -> (Report, u32) {
    let (mut runner, started) = (runner(dir), Arc::new(AtomicU32::new(0)));
    let (find, count) = (runner.find, started.clone());
    runner.find = Box::new(move |name| {
        count.fetch_add(1, SeqCst);
        find(name)
    });
    let report = runner.run(p, &Cancel::default(), &mut |_| {}).unwrap();
    (report, started.load(SeqCst))
}

#[test]
fn a_commit_without_a_known_end_is_never_repeated() {
    for (fault, landed) in [
        ("exit_before_commit", false),
        ("exit_after_commit", true),
        ("panic_after_commit", true),
        ("wrong_receipt", true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        let (report, processes) = counted(dir, &forgetful(dir, Some(fault)));
        let s = &report.streams[0];
        let f = s.failure.as_ref().unwrap();
        assert_eq!((s.retries, processes), (0, 2), "{fault}: {f}");
        assert_eq!(f.class, ErrorClass::CommitUnknown, "{fault}");
        let Changed::Unknown(how) = &f.changed else { panic!("{fault}: {f}") };
        assert!(how.contains("no record") && f.next.contains("check what arrived"), "{f}");
        let before = if landed { ROWS } else { 0 };
        assert_eq!(sent(dir), before, "{fault}");

        // Only a run that somebody starts sends them again, and it asks about nothing.
        let (report, processes) = counted(dir, &forgetful(dir, None));
        assert!(report.succeeded(), "{fault}: {report:?}");
        assert_eq!((sent(dir), processes), (before + ROWS, 2), "{fault}");
    }
}

#[test]
fn failures_before_the_commit_are_retried_as_everywhere() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let mut p = forgetful(dir, None);
    p.sink.settings["fault"] = json!("write_exit");
    let (report, _) = counted(dir, &p);
    assert_eq!((report.streams[0].retries, sent(dir)), (3, 0));
}

#[test]
fn a_killed_run_leaves_no_question_open() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    good(dir, &forgetful(dir, None));
    let db = rusqlite::Connection::open(dir.join("state.db")).unwrap();
    db.execute("UPDATE commits SET status = 'pending'", []).unwrap();
    good(dir, &forgetful(dir, None));
    let mut q = db.prepare("SELECT status FROM commits ORDER BY rowid").unwrap();
    let all: Vec<String> = q.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
    assert_eq!(all, ["unknown", "committed"]);
    assert_eq!(sent(dir), 2 * ROWS);
}

#[test]
fn what_needs_receipts_is_refused_and_the_plan_says_that_it_is_tried_once() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let plan = |p: &Pipeline| runner(dir).plan(p, &Cancel::default(), &mut |_| {});
    let once = plan(&forgetful(dir, None)).unwrap();
    let said = once.units[0].streams[0].choices.iter().any(|c| c.chosen == "tried once");
    assert!(said, "{once:?}");

    let mut p = forgetful(dir, None);
    p.streams[0].errors = Some(id("bad"));
    let f = plan(&p).unwrap_err().remove(0);
    assert!(f.what.contains("bad rows cannot be saved here"), "{f}");
}
