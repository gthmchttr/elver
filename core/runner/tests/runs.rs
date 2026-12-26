//! Whole runs over real processes, including everything that can go wrong in between.

mod common;
use common::*;

fn dir() -> tempfile::TempDir {
    tempfile::tempdir().unwrap()
}
fn append() -> Option<WriteMode> {
    Some(WriteMode::Append)
}

#[test]
fn by_default_the_whole_table_is_replaced() {
    let d = dir();
    let p = table(d.path(), None, None);
    for ids in [0..25, 5..12, 0..0] {
        set_source(d.path(), &rows(ids.clone()));
        let report = good(d.path(), &p);
        assert_eq!((target(d.path()), report.streams[0].commits), (rows(ids), 1));
    }
}

#[test]
fn append_by_cursor_adds_only_what_is_new_even_without_the_local_database() {
    let d = dir();
    let p = table(d.path(), Some(cursor("at")), append());
    for (n, commits) in [(0, 1), (30, 1), (30, 0), (31, 1), (64, 1)] {
        set_source(d.path(), &rows(0..n));
        let report = good(d.path(), &p);
        assert_eq!((target(d.path()), report.streams[0].commits), (rows(0..n), commits), "{n}");
        forget(d.path());
    }
}

#[test]
fn append_holds_back_ties_until_a_newer_value_appears() {
    let row = |id, at| (id, Some(at), format!("v{id}"));
    let all = [row(1, 5), row(2, 7), row(3, 7), row(4, 8)];
    for profile in [Profile::Small, Profile::Large] {
        let d = dir();
        let mut p = table(d.path(), Some(cursor("at")), append());
        p.options.profile = profile;
        // The last run finds nothing new, but still says that a row waits.
        for (have, expect, waits) in [(2, 1, 7), (3, 1, 7), (4, 3, 8), (4, 3, 8)] {
            let t = json!({"t": {"rows": all[..have], "unique": false}});
            write(d.path(), "source.json", &t);
            let report = good(d.path(), &p);
            assert_eq!(target(d.path()), all[..expect]);
            let waiting = report.streams[0].waiting.as_ref().unwrap();
            let expect = ("at", CursorValue::Int(waits), true);
            assert_eq!((&*waiting.column, waiting.value.clone(), waiting.certain), expect);
        }
        // Nothing is left out once the source rules out ties, or if rows are merged.
        write(d.path(), "source.json", &json!({"t": {"rows": all, "unique": true}}));
        assert!(good(d.path(), &p).streams[0].waiting.is_none());
        assert_eq!(target(d.path()), all);
        let d2 = dir();
        write(d2.path(), "source.json", &json!({"t": {"rows": all, "unique": false}}));
        let mut merge = table(d2.path(), Some(cursor("at")), None);
        merge.options.profile = profile;
        assert!(good(d2.path(), &merge).streams[0].waiting.is_none());
        assert_eq!(target(d2.path()), all);
    }
}

#[test]
fn an_append_of_nothing_but_ties_says_so_every_time() {
    let d = dir();
    let row = |id| (id, Some(7), "v".to_string());
    write(d.path(), "source.json", &json!({"t": {"rows": [row(1), row(2)], "unique": false}}));
    for _ in 0..3 {
        let report = good(d.path(), &table(d.path(), Some(cursor("at")), append()));
        let s = &report.streams[0];
        assert_eq!((s.rows, s.waiting.as_ref().map(|w| w.certain)), (0, Some(true)));
    }
}

#[test]
fn append_refuses_rows_without_a_cursor_value() {
    let d = dir();
    set_source(d.path(), &[(1, Some(1), "a".into()), (2, None, "b".into())]);
    let f = bad(d.path(), &table(d.path(), Some(cursor("at")), append()));
    assert_eq!(f.class, ErrorClass::Config);
    assert!(f.to_string().contains("merge by key"), "{f}");
    assert!(target(d.path()).is_empty());
}

#[test]
fn merge_by_cursor_updates_rows_and_looks_back() {
    let d = dir();
    let p = table(d.path(), Some(cursor("at")), None);
    let set =
        |rows: &[Row]| write(d.path(), "source.json", &json!({"t": {"rows": rows, "time": true}}));
    let row = |id, at, v: &str| (id, Some(at), v.to_string());
    set(&[row(1, 100, "a"), row(2, 200, "b"), (3, None, "n".into())]);
    good(d.path(), &p);
    // Row 4 arrived late, row 1 changed, and row 3 has no cursor at all.
    let now = [row(1, 300, "A"), row(2, 200, "b"), (3, None, "N".into()), row(4, 160, "late")];
    set(&now);
    good(d.path(), &p);
    assert_eq!(target(d.path()), now);
}

#[test]
fn a_large_load_commits_in_chunks_and_continues_after_a_crash() {
    let d = dir();
    set_source(d.path(), &rows(0..95));
    let mut p = table(d.path(), Some(cursor("at")), append());
    p.options.profile = Profile::Large;
    // More crashes than retries, but there are commits in between.
    let mut chunks = 0;
    let report = runner(d.path())
        .run(&p, &Cancel::default(), &mut |e| {
            if let Event::Committed { .. } = e {
                chunks += 1;
                fault(d.path(), "read_exit", 1);
            }
        })
        .unwrap();
    std::fs::remove_file(d.path().join("fault-read_exit")).unwrap();
    assert!(report.succeeded(), "{report:?}");
    assert!(chunks >= 9 && report.streams[0].retries > 3, "{report:?}");
    assert_eq!(target(d.path()), rows(0..95));
    assert_eq!(report.streams[0].rows, 95);
}

#[test]
fn a_failed_large_load_says_what_stayed_and_the_next_run_finishes_it() {
    let d = dir();
    set_source(d.path(), &rows(0..95));
    let mut p = table(d.path(), Some(cursor("at")), append());
    p.options.profile = Profile::Large;
    let mut armed = false;
    let mut report = runner(d.path())
        .run(&p, &Cancel::default(), &mut |e| {
            if matches!(e, Event::Committed { chunk: 3, .. }) && !armed {
                armed = true;
                fault(d.path(), "write_error", 1);
            }
        })
        .unwrap();
    let f = report.streams.remove(0).failure.unwrap();
    assert!(f.what.contains("sink table: injected write_error"), "{f}");
    assert!(matches!(&f.changed, Changed::Yes(how) if how.contains("3 commits")), "{f}");
    let part = target(d.path());
    assert!(!part.is_empty() && part.len() < 95);
    assert_eq!(part, rows(0..part.len() as i64));
    forget(d.path());
    good(d.path(), &p);
    assert_eq!(target(d.path()), rows(0..95));
}

/// Each of these passes after a retry, and none may duplicate or lose a row.
#[test]
fn passing_failures_are_retried() {
    for (name, retries) in [
        ("read_exit", 1),
        ("read_transient", 1),
        ("write_exit", 1),
        ("open", 1),
        ("commit_transient", 1),
        ("commit_exit_before", 1),
        ("commit_exit_after", 0),
        ("check", 0),
    ] {
        let d = dir();
        set_source(d.path(), &rows(0..40));
        fault(d.path(), name, 1);
        // Appending everything is the one load that a blind retry would get wrong.
        let report = good(d.path(), &table(d.path(), Some(Read::Full), append()));
        assert_eq!(target(d.path()), rows(0..40), "{name}");
        assert_eq!((report.streams[0].retries, report.streams[0].rows), (retries, 40), "{name}");
    }
}

#[test]
fn retries_have_a_limit_and_other_failures_get_none() {
    let d = dir();
    set_source(d.path(), &rows(0..40));
    let p = table(d.path(), Some(Read::Full), append());
    fault(d.path(), "read_transient", 99);
    let report = run(d.path(), &p).unwrap();
    assert_eq!(report.streams[0].retries, 3);
    let f = report.streams[0].failure.as_ref().unwrap();
    assert_eq!(
        (f.class, &f.changed),
        (ErrorClass::Transient, &Changed::No("nothing was committed".into()))
    );

    fault(d.path(), "read_transient", 0);
    fault(d.path(), "write_error", 1);
    let report = run(d.path(), &p).unwrap();
    assert_eq!(report.streams[0].retries, 0);
    assert!(target(d.path()).is_empty());
}

#[test]
fn an_unresolved_commit_is_unknown_and_never_retried() {
    let d = dir();
    set_source(d.path(), &rows(0..40));
    let p = table(d.path(), Some(Read::Full), append());
    fault(d.path(), "commit_exit_after", 1);
    fault(d.path(), "lookup", 1);
    let f = bad(d.path(), &p);
    assert_eq!(f.class, ErrorClass::CommitUnknown);
    assert!(matches!(f.changed, Changed::Unknown(_)) && f.next.contains("check whether"), "{f}");
    assert_eq!(target(d.path()), rows(0..40));

    // The next run settles the record. With a cursor it would also continue in the right place.
    let store = Store::open(&d.path().join("state.db")).unwrap();
    assert!(store.latest_commits("test").unwrap().is_empty());
    set_source(d.path(), &rows(100..101));
    good(d.path(), &p);
    assert_eq!(store.runs("test", 9).unwrap().len(), 2);
    assert_eq!(target(d.path()).len(), 41);
}

#[test]
fn cancel_stops_quickly_even_if_a_connector_does_not_listen() {
    for (name, landed) in [
        ("read_freeze", Some(false)),
        ("commit_hang_before", Some(false)),
        ("commit_hang_after", Some(true)),
    ] {
        let d = dir();
        set_source(d.path(), &rows(0..40));
        fault(d.path(), name, 1);
        let (cancel, runner) = (Cancel::default(), runner(d.path()));
        let p = table(d.path(), Some(Read::Full), append());
        let (report, took) = std::thread::scope(|s| {
            let running = s.spawn(|| runner.run(&p, &cancel, &mut |_| {}).unwrap());
            let fired = || std::fs::read(d.path().join(format!("fault-{name}"))).unwrap() == b"0";
            wait_for(fired);
            std::thread::sleep(Duration::from_millis(100));
            let began = Instant::now();
            cancel.cancel();
            (running.join().unwrap(), began.elapsed())
        });
        assert!(took < Duration::from_secs(3), "{name}: {took:?}");
        assert_eq!(!target(d.path()).is_empty(), landed.unwrap(), "{name}");
        match &report.streams[0].failure {
            // The only commit turned out to have landed, so nothing was left to cancel.
            None => assert!(landed.unwrap(), "{name}"),
            Some(f) => {
                assert_eq!(f.class, ErrorClass::Cancelled, "{name}: {f}");
                assert!(matches!(f.changed, Changed::No(_)), "{name}: {f}");
            }
        }
        // Everything was let go.
        fault(d.path(), name, 0);
        if landed == Some(false) {
            good(d.path(), &p);
            assert_eq!(target(d.path()), rows(0..40), "{name}");
        }
    }
}

#[test]
fn bad_rows_are_counted_over_the_whole_stream() {
    let d = dir();
    let mut all = rows(0..60);
    // One for each lane, and with chunks also in different commits.
    for i in [0, 1, 2, 40, 41] {
        all[i].2 = "BAD".into();
    }
    set_source(d.path(), &all);
    let mut p = table(d.path(), Some(Read::Full), None);
    p.streams[0].max_rejected = Limit::Rows(4);
    let f = bad(d.path(), &p);
    assert!(f.class == ErrorClass::BadRows && target(d.path()).is_empty(), "{f}");

    p.streams[0] = Stream { read: Some(cursor("at")), write: append(), ..p.streams[0].clone() };
    p.options.profile = Profile::Large;
    let f = bad(d.path(), &p);
    assert_eq!(f.class, ErrorClass::BadRows);
    assert!(matches!(f.changed, Changed::Yes(_)), "{f}");

    p.streams[0].max_rejected = Limit::Rows(5);
    let mut p = p.clone();
    p.streams[0].target.name = "t2".into();
    let report = good(d.path(), &p);
    assert_eq!((report.streams[0].rejected.count, report.streams[0].rows), (5, 55));
}

/// `ids` of the rows `with_bad` makes bad.
fn with_bad(ids: std::ops::Range<i64>, bad: &[i64]) -> Vec<Row> {
    let mut all = rows(ids);
    all.iter_mut().filter(|r| bad.contains(&r.0)).for_each(|r| r.2 = "BAD".into());
    all
}
fn without(ids: std::ops::Range<i64>, bad: &[i64]) -> Vec<Row> {
    rows(ids).into_iter().filter(|r| !bad.contains(&r.0)).collect()
}
/// The numbers of the rows that were saved as bad, sorted.
fn saved(dir: &std::path::Path) -> Vec<i64> {
    let all = read(dir, "target.json");
    let rows: Vec<Row> = serde_json::from_value(all["t_errors"]["rows"].clone()).unwrap();
    assert!(rows.iter().all(|r| r.2 == format!("{{\"id\":{}}}", r.1.unwrap())), "{rows:?}");
    let mut ids: Vec<_> = rows.iter().map(|r| r.1.unwrap()).collect();
    ids.sort();
    ids
}
fn saving(mut p: Pipeline, apart: bool) -> Pipeline {
    p.streams[0].errors = Some(id("{stream}_errors"));
    p.streams[0].max_rejected = Limit::SAVED;
    if apart {
        p.sink.connector = "apart".into();
    }
    p
}

#[test]
fn bad_rows_are_saved_with_every_way_to_write() {
    for apart in [false, true] {
        // Those of a replace are of the table as it is now.
        let d = dir();
        let p = saving(table(d.path(), None, None), apart);
        for (n, bad) in [(20, &[3, 7][..]), (30, &[7, 25]), (30, &[])] {
            set_source(d.path(), &with_bad(0..n, bad));
            let report = good(d.path(), &p);
            assert_eq!((target(d.path()), saved(d.path())), (without(0..n, bad), bad.to_vec()));
            assert_eq!(report.streams[0].errors.as_deref(), Some("t_errors"));
        }

        // Everything else adds them. A load with nothing but bad rows must also move on.
        let d = dir();
        let p = saving(table(d.path(), Some(cursor("at")), append()), apart);
        let bad = [3, 7, 20, 21];
        for (n, commits) in [(20, 1), (22, 1), (22, 0), (24, 1)] {
            set_source(d.path(), &with_bad(0..n, &bad));
            assert_eq!(good(d.path(), &p).streams[0].commits, commits, "{n}");
            assert_eq!(target(d.path()), without(0..n, &bad));
            let expected: Vec<_> = bad.iter().copied().filter(|b| *b < n).collect();
            assert_eq!(saved(d.path()), expected, "{n}");
        }
    }
    // Looking back reads the same bad row again.
    let d = dir();
    let p = saving(table(d.path(), Some(cursor("at")), Some(WriteMode::Merge)), false);
    for n in [20, 21, 22] {
        set_source(d.path(), &with_bad(0..n, &[18]));
        good(d.path(), &p);
        assert_eq!((target(d.path()), saved(d.path())), (without(0..n, &[18]), vec![18]));
    }
}

#[test]
fn bad_rows_are_never_lost_whatever_crashes() {
    let bad: Vec<i64> = (0..60).filter(|i| i % 7 == 0).collect();
    let crash = |apart, read: Option<elver_config::Read>, write: Option<WriteMode>, name| {
        let d = dir();
        set_source(d.path(), &with_bad(0..60, &bad));
        let mut p = saving(table(d.path(), read, write), apart);
        p.options.profile = Profile::Large;
        fault(d.path(), name, 1);
        let mut commits = 0;
        let report = runner(d.path())
            .run(&p, &Cancel::default(), &mut |e| {
                if let Event::Committed { .. } = e {
                    commits += 1;
                    fault(d.path(), name, 1);
                }
            })
            .unwrap();
        assert!(report.succeeded() && (commits > 1 || apart), "{name}: {report:?}");
        assert_eq!(target(d.path()), without(0..60, &bad), "{name} {apart}");
        let mut saved = saved(d.path());
        if apart && write.is_some() {
            saved.dedup(); // Files cannot be merged into.
        }
        assert_eq!(saved, bad, "{name} {apart} {write:?}");
    };
    // Most of the time is spent waiting before the next attempt.
    std::thread::scope(|s| {
        for apart in [false, true] {
            for (read, write) in [(None, None), (Some(cursor("at")), append())] {
                let crash = &crash;
                s.spawn(move || {
                    for name in
                        ["read_exit", "write_exit", "commit_exit_before", "commit_exit_after"]
                    {
                        crash(apart, read.clone(), write, name);
                    }
                });
            }
        }
    });
}

#[test]
fn a_limit_holds_for_the_whole_table_even_if_the_load_is_continued() {
    let d = dir();
    let mut p = table(d.path(), None, None);
    p.options.profile = Profile::Large;
    set_source(d.path(), &with_bad(0..95, &[1, 2, 80, 81]));
    p.streams[0].max_rejected = Limit::Rows(3);
    for _ in 0..3 {
        // Continuing must not begin to count again.
        assert_eq!(bad(d.path(), &p).class, ErrorClass::BadRows);
        assert_eq!(target(d.path()), []);
    }
    p.streams[0].max_rejected = Limit::Rows(4);
    good(d.path(), &p);
    assert_eq!(target(d.path()), without(0..95, &[1, 2, 80, 81]));
}

#[test]
fn a_percentage_is_of_all_rows_and_all_means_all() {
    let d = dir();
    set_source(d.path(), &with_bad(0..50, &[4, 5]));
    let mut p = table(d.path(), None, None);
    p.streams[0].max_rejected = Limit::Percent(3.9);
    assert_eq!(bad(d.path(), &p).class, ErrorClass::BadRows);
    p.streams[0].max_rejected = Limit::Percent(4.0);
    good(d.path(), &p);

    // A table that suddenly has only bad rows must not empty the target.
    set_source(d.path(), &with_bad(0..2, &[0, 1]));
    for limit in [Limit::Rows(9), Limit::SAVED] {
        p.streams[0].max_rejected = limit;
        let f = bad(d.path(), &p);
        assert!(f.class == ErrorClass::BadRows && f.what.contains("every row is bad"), "{f}");
        assert_eq!(target(d.path()), without(0..50, &[4, 5]));
    }
    p.streams[0].max_rejected = Limit::All;
    good(d.path(), &p);
    assert_eq!(target(d.path()), []);
}

#[test]
fn bad_rows_never_go_into_a_table_that_is_something_else() {
    for apart in [false, true] {
        let d = dir();
        let mut other = table(d.path(), None, None);
        set_source(d.path(), &rows(0..5));
        other.streams[0].target = id("t_errors");
        good(d.path(), &other);
        set_source(d.path(), &with_bad(0..5, &[1]));
        let p = saving(table(d.path(), None, None), apart);
        let why = match run(d.path(), &p) {
            Ok(mut report) => report.streams.remove(0).failure.unwrap(),
            Err(mut early) => early.remove(0),
        };
        assert!(why.what.contains("holds something else"), "{why}");
        assert_eq!(target(d.path()), []);
    }
}

/// The user's own rule, which the source knows nothing about.
#[test]
fn a_column_that_forbids_nulls_keeps_doing_so() {
    let d = dir();
    set_source(d.path(), &rows(0..5));
    let mut p = table(d.path(), Some(Read::Full), append());
    good(d.path(), &p);
    let mut all = read(d.path(), "target.json");
    assert_eq!(all["t"]["schema"]["fields"][1]["name"], "at");
    all["t"]["schema"]["fields"][1]["nullable"] = false.into();
    write(d.path(), "target.json", &all);

    set_source(d.path(), &[(7, None, "x".into()), (8, Some(8), "y".into())]);
    let f = bad(d.path(), &p);
    assert!(f.class == ErrorClass::BadRows && f.what.contains("needs a value"), "{f}");
    p.streams[0].max_rejected = Limit::Rows(1);
    let report = good(d.path(), &p);
    assert_eq!((report.streams[0].rows, report.streams[0].rejected.count), (1, 1));
    assert_eq!(target(d.path()).last().unwrap().0, 8);
}

#[test]
fn a_group_is_committed_together() {
    let d = dir();
    let t = |n| json!({"rows": rows(0..n), "unique": true});
    write(d.path(), "source.json", &json!({"a": t(20), "b": t(30)}));
    let mut p = pipeline("table", d.path(), "table", d.path(), &["*"]);
    p.options.together = true;
    fault(d.path(), "commit_exit_after", 1);
    let report = good(d.path(), &p);
    assert_eq!(report.streams.iter().map(|s| s.rows).collect::<Vec<_>>(), [20, 30]);
    let all = read(d.path(), "target.json");
    assert_eq!(all["a"]["receipts"][0][1]["run_id"], all["b"]["receipts"][0][1]["run_id"]);
}

#[test]
fn a_new_column_is_added_and_an_unsafe_change_refused() {
    let d = dir();
    set_source(d.path(), &rows(0..5));
    let p = table(d.path(), Some(cursor("at")), None);
    good(d.path(), &p);
    let mut t = json!({"t": {"rows": rows(0..9), "unique": true, "extra": "note"}});
    write(d.path(), "source.json", &t);
    let plan = runner(d.path()).plan(&p, &Cancel::default(), &mut |_| {}).unwrap();
    let field = Field::new("note", ColumnType::Text, true);
    let s = &plan.units[0].streams[0];
    assert_eq!(s.alter, Some(vec![SchemaChange::AddColumn { field }]));
    assert!(s.choices.iter().any(|c| c.what == "start" && c.chosen == "continue"), "{s:?}");
    good(d.path(), &p);
    assert_eq!(target(d.path()), rows(0..9));

    t["t"]["time"] = true.into();
    write(d.path(), "source.json", &t);
    let f = runner(d.path()).run(&p, &Cancel::default(), &mut |_| {}).unwrap_err().remove(0);
    assert_eq!(f.class, ErrorClass::Schema, "{f}");
}

#[test]
fn columns_that_differ_only_in_case_are_refused() {
    let d = dir();
    let set = |extra| {
        write(d.path(), "source.json", &json!({"t": {"rows": rows(0..3), "extra": extra}}));
    };
    set("note");
    let p = table(d.path(), None, None);
    good(d.path(), &p);
    set("Note");
    let f = run(d.path(), &p).unwrap_err().remove(0);
    assert_eq!(f.class, ErrorClass::Schema);
    assert!(f.what.contains(r#""Note""#) && f.what.contains(r#""note""#), "{f}");
}

/// A replace in several commits stays invisible until the last, and survives a restart as long as
/// the local database remembers it. Otherwise it starts again, and is still right.
#[test]
fn a_large_replace_continues_or_starts_again() {
    for (lose, continues) in [(None, true), (Some("database"), false), (Some("staging"), false)] {
        let d = dir();
        let mut p = table(d.path(), None, None);
        set_source(d.path(), &rows(0..5));
        good(d.path(), &p);
        p.options.profile = Profile::Large;
        set_source(d.path(), &rows(0..95));
        let mut armed = false;
        let mut report = runner(d.path())
            .run(&p, &Cancel::default(), &mut |e| {
                if matches!(e, Event::Committed { chunk: 4, .. }) && !armed {
                    armed = true;
                    fault(d.path(), "write_error", 1);
                }
            })
            .unwrap();
        let first = report.streams.remove(0);
        let f = first.failure.unwrap();
        assert!(matches!(&f.changed, Changed::No(how) if how.contains("4 commits")), "{f}");
        assert_eq!(target(d.path()), rows(0..5), "readers must not see a part");

        // Planning in between must not disturb it, and new rows are picked up.
        set_source(d.path(), &rows(0..99));
        match lose {
            Some("database") => forget(d.path()),
            Some(_) => fault(d.path(), "lose_pending", 1),
            None => drop(runner(d.path()).plan(&p, &Cancel::default(), &mut |_| {}).unwrap()),
        }
        let report = good(d.path(), &p);
        assert_eq!(target(d.path()), rows(0..99), "{lose:?}");
        let expected = if continues { 99 - first.rows } else { 99 };
        assert_eq!(report.streams[0].rows, expected, "{lose:?}");
        // Done is done: the next run is a new load.
        assert_eq!(good(d.path(), &p).streams[0].rows, 99);
        assert_eq!(target(d.path()), rows(0..99), "{lose:?}");
    }
}

#[test]
fn a_large_replace_survives_crashes_at_every_step() {
    for name in ["read_exit", "write_exit", "commit_exit_before", "commit_exit_after"] {
        let d = dir();
        set_source(d.path(), &rows(0..60));
        let mut p = table(d.path(), None, None);
        p.options.profile = Profile::Large;
        let mut commits = 0;
        let report = runner(d.path())
            .run(&p, &Cancel::default(), &mut |e| {
                if let Event::Committed { .. } = e {
                    commits += 1;
                    fault(d.path(), name, 1);
                }
            })
            .unwrap();
        assert!(report.succeeded() && commits > 4, "{name}: {report:?}");
        assert_eq!((target(d.path()), report.streams[0].rows), (rows(0..60), 60), "{name}");
    }
}

/// The parts read so far lack the new column, so they cannot be completed.
#[test]
fn a_large_replace_starts_again_if_the_columns_change() {
    let d = dir();
    set_source(d.path(), &rows(0..60));
    let mut p = table(d.path(), None, None);
    p.options.profile = Profile::Large;
    let mut changed = false;
    let report = runner(d.path())
        .run(&p, &Cancel::default(), &mut |e| {
            if matches!(e, Event::Committed { chunk: 2, .. }) && !changed {
                changed = true;
                let t = json!({"rows": rows(0..60), "unique": true, "extra": "note"});
                write(d.path(), "source.json", &json!({ "t": t }));
            }
        })
        .unwrap();
    assert!(report.succeeded(), "{report:?}");
    assert_eq!((target(d.path()), report.streams[0].rows), (rows(0..60), 60));
    let fields =
        |d: &Path| read(d, "target.json")["t"]["schema"]["fields"].as_array().unwrap().len();
    assert_eq!(fields(d.path()), 4);

    // The same between two runs.
    let mut armed = false;
    let report = runner(d.path()).run(&p, &Cancel::default(), &mut |e| {
        if matches!(e, Event::Committed { chunk: 2, .. }) && !armed {
            armed = true;
            fault(d.path(), "write_error", 1);
        }
    });
    assert!(!report.unwrap().succeeded());
    let t = json!({"rows": rows(0..60), "unique": true, "extra": "other"});
    write(d.path(), "source.json", &json!({ "t": t }));
    assert_eq!(good(d.path(), &p).streams[0].rows, 60);
    assert_eq!(target(d.path()), rows(0..60));
}

#[test]
fn a_large_replace_includes_rows_added_meanwhile_and_rows_without_a_key() {
    let d = dir();
    let all = |n| rows(0..n).into_iter().chain([(999, None, "no key".into())]).collect::<Vec<_>>();
    set_source(d.path(), &all(60));
    let mut p = table(d.path(), None, None);
    p.streams[0].key = Some(vec!["at".into()]);
    p.options.profile = Profile::Large;
    let report = runner(d.path()).run(&p, &Cancel::default(), &mut |e| {
        if matches!(e, Event::Committed { chunk: 2, .. }) {
            set_source(d.path(), &all(65));
        }
    });
    assert!(report.unwrap().succeeded());
    assert_eq!(target(d.path()), all(65));
}

/// Losing the parts again and again must not go on forever just because each try commits some.
#[test]
fn a_large_replace_that_keeps_losing_its_parts_gives_up() {
    let d = dir();
    set_source(d.path(), &rows(0..60));
    let mut p = table(d.path(), None, None);
    p.options.profile = Profile::Large;
    let report = runner(d.path()).run(&p, &Cancel::default(), &mut |e| {
        if matches!(e, Event::Committed { .. }) {
            fault(d.path(), "write_exit", 1);
            fault(d.path(), "lose_pending", 1);
        }
    });
    let f = report.unwrap().streams.remove(0).failure.unwrap();
    assert!(f.what.contains("lost too often"), "{f}");
    assert!(target(d.path()).is_empty());
}

#[test]
fn a_changed_pipeline_never_appends_twice() {
    let d = dir();
    set_source(d.path(), &rows(0..9));
    good(d.path(), &table(d.path(), None, None));
    let p = table(d.path(), Some(cursor("at")), append());
    let f = run(d.path(), &p).unwrap_err().remove(0);
    assert!(f.what.contains("different `read`"), "{f}");
    good(d.path(), &table(d.path(), Some(cursor("at")), Some(WriteMode::Merge)));
    assert_eq!(target(d.path()), rows(0..9));
}

#[test]
fn a_changed_filter_is_never_ignored() {
    let d = dir();
    set_source(d.path(), &rows(0..9));
    let with = |write, filter: Option<&str>| {
        let mut p = table(d.path(), Some(cursor("at")), Some(write));
        p.streams[0].own.from = json!({ "where": filter });
        p
    };
    let few = with(WriteMode::Append, Some("id < 5"));
    for commits in [1, 0] {
        assert_eq!(good(d.path(), &few).streams[0].commits, commits);
        assert_eq!(target(d.path()), rows(0..5));
    }
    for (other, says) in [(None, "`where` \"id < 5\""), (Some("id < 7"), "drop the target")] {
        let f = run(d.path(), &with(WriteMode::Append, other)).unwrap_err().remove(0);
        assert!(f.what.contains(says), "{f}");
        assert_eq!(target(d.path()), rows(0..5));
    }

    // Merging reads the rows that were left out, whatever their cursor is.
    let more = with(WriteMode::Merge, Some("id < 7"));
    let plan = |p| runner(d.path()).plan(p, &Cancel::default(), &mut |_| {}).unwrap();
    let choices = |p| {
        let s = plan(p).units.remove(0).streams.remove(0);
        (s.last_filter, s.choices.iter().map(|c| format!("{c}\n")).collect::<String>())
    };
    let (last, said) = choices(&more);
    assert_eq!(last, Some(Some("id < 5".into())));
    assert!(said.contains("where: id < 7") && said.contains("The last load had \"id < 5\""));
    assert!(said.contains("start: from the beginning"), "{said}");
    good(d.path(), &more);
    assert_eq!(target(d.path()), rows(0..7));
    assert_eq!(choices(&more).0, None);
    let (last, said) = choices(&with(WriteMode::Merge, None));
    assert_eq!(last, Some(Some("id < 7".into())));
    assert!(said.contains("where: none (the last load had"), "{said}");

    let f = run(d.path(), &with(WriteMode::Merge, Some("oops"))).unwrap_err().remove(0);
    assert_eq!((f.stream.as_deref(), &*f.what), (Some("t"), "no such condition"));
}

/// What was collected under another condition is not part of the table.
#[test]
fn a_large_replace_starts_again_with_another_filter() {
    let d = dir();
    set_source(d.path(), &rows(0..35));
    let with = |filter: &str| {
        let mut p = table(d.path(), Some(Read::Full), None);
        p.options.profile = Profile::Large;
        p.source.settings["where"] = filter.into();
        p
    };
    let mut armed = false;
    let report = runner(d.path()).run(&with("id < 30"), &Cancel::default(), &mut |e| {
        if matches!(e, Event::Committed { chunk: 2, .. }) && !armed {
            armed = true;
            fault(d.path(), "write_error", 1);
        }
    });
    assert!(!report.unwrap().succeeded());
    assert_eq!(good(d.path(), &with("id < 12")).streams[0].rows, 12);
    assert_eq!(target(d.path()), rows(0..12));
}

#[test]
fn a_renamed_pipeline_is_told_how_to_continue() {
    let d = dir();
    set_source(d.path(), &rows(0..9));
    let mut p = table(d.path(), Some(cursor("at")), append());
    good(d.path(), &p);
    set_source(d.path(), &rows(0..12));
    p.name = "new".into();
    for f in [
        run(d.path(), &p).unwrap_err().remove(0),
        runner(d.path()).plan(&p, &Cancel::default(), &mut |_| {}).unwrap_err().remove(0),
    ] {
        assert!(f.what.contains("another pipeline, \"test\"") && f.what.contains("`name: test`"));
    }
    assert_eq!(target(d.path()), rows(0..9));

    // A merge may go ahead, but the plan says what it costs.
    let merge = Pipeline {
        name: "merged".into(),
        ..table(d.path(), Some(cursor("at")), Some(WriteMode::Merge))
    };
    let plan = runner(d.path()).plan(&merge, &Cancel::default(), &mut |_| {}).unwrap();
    let start = plan.units[0].streams[0].choices.iter().find(|c| c.what == "start").unwrap();
    assert!(start.why.contains("everything is read again") && start.why.contains("`name: test`"));

    // The same name in another destination is no reason to refuse.
    let other = dir();
    set_source(other.path(), &rows(0..5));
    let mut q = table(other.path(), Some(cursor("at")), append());
    q.name = "third".into(); // Unknown to the first database.
    good(other.path(), &q);
    write(other.path(), "source.json", &json!({"t": {"rows": rows(5..9), "unique": true}}));
    q.name = "elsewhere".into();
    good(d.path(), &q);
    assert_eq!(target(other.path()), rows(0..9));

    p.name = "test".into();
    good(d.path(), &p);
    assert_eq!(target(d.path()), rows(0..12));
}

/// The plan could not look at a busy target, so the load itself has to.
#[test]
fn a_renamed_pipeline_is_refused_even_if_the_target_was_busy_while_planning() {
    let d = dir();
    set_source(d.path(), &rows(0..9));
    let mut p = table(d.path(), Some(cursor("at")), append());
    good(d.path(), &p);
    p.name = "new".into();
    let held = std::fs::File::create(d.path().join("target.lock")).unwrap();
    held.lock().unwrap();
    let mut held = Some(held);
    let report = runner(d.path()).run(&p, &Cancel::default(), &mut |e| {
        if matches!(e, Event::Planned(_)) {
            held = None;
        }
    });
    let f = report.unwrap().streams.remove(0).failure.unwrap();
    assert!(f.what.contains("`name: test`"), "{f}");
    assert_eq!(target(d.path()), rows(0..9));
}

#[test]
fn trying_to_connect_again_is_said() {
    let d = dir();
    set_source(d.path(), &rows(0..5));
    for run in [true, false] {
        fault(d.path(), "check", 2);
        let (mut said, p) = (vec![], table(d.path(), None, None));
        let mut events = |e| {
            if let Event::Reconnecting { error, wait } = e {
                said.push((error, wait));
            }
        };
        let (runner, cancel) = (runner(d.path()), Cancel::default());
        match run {
            true => assert!(runner.run(&p, &cancel, &mut events).unwrap().succeeded()),
            false => drop(runner.plan(&p, &cancel, &mut events).unwrap()),
        }
        assert_eq!(said.len(), 2);
        assert!(said[0].0.contains("source table: injected check") && said[1].1 == 2 * said[0].1);
    }
}

#[test]
fn the_same_pipeline_cannot_run_twice_but_others_can() {
    let d = dir();
    set_source(d.path(), &rows(0..200));
    let p = table(d.path(), None, None);
    let (begun, has_begun) = std::sync::mpsc::channel();
    let (end, may_end) = std::sync::mpsc::channel::<()>();
    let (path, first) = (d.path(), &p);
    std::thread::scope(|s| {
        // The first run stops at its commit until the others are done, or have failed.
        let running = s.spawn(move || {
            let mut events = |e| {
                if let Event::Committed { .. } = e {
                    let _ = begun.send(());
                    let _ = may_end.recv();
                }
            };
            runner(path).run(first, &Cancel::default(), &mut events).unwrap()
        });
        let end = end; // Dropped if a check below fails, so that the run can end.
        has_begun.recv_timeout(Duration::from_secs(60)).unwrap();
        let f = run(d.path(), &p).unwrap_err().remove(0);
        assert!(f.what.contains("already running"), "{f}");

        let other = dir();
        set_source(other.path(), &rows(0..5));
        let mut q = table(other.path(), None, None);
        q.name = "other".into();
        good(d.path(), &q);
        assert!(!running.is_finished());
        drop(end);
        assert!(running.join().unwrap().succeeded());
    });
    let store = Store::open(&d.path().join("state.db")).unwrap();
    assert_eq!(store.runs("test", 9).unwrap().len(), 1);
}

#[test]
fn the_record_tells_what_happened() {
    let d = dir();
    set_source(d.path(), &rows(0..9));
    let p = table(d.path(), Some(cursor("at")), append());
    let run_id = good(d.path(), &p).run_id;
    fault(d.path(), "write_error", 1);
    set_source(d.path(), &rows(0..12));
    bad(d.path(), &p);
    let store = Store::open(&d.path().join("state.db")).unwrap();
    let runs = store.runs("test", 9).unwrap();
    assert_eq!(runs.iter().map(|r| r.status.as_str()).collect::<Vec<_>>(), ["failed", "succeeded"]);
    let s = store.streams(&run_id).unwrap().remove(0);
    assert_eq!((s.status.as_str(), s.rows, s.read.as_str()), ("loaded", 9, "cursor at"));
    let s = store.streams(&runs[0].id).unwrap().remove(0);
    assert!(s.error.unwrap().contains("write_error") && s.next.is_some());
    assert!(matches!(s.changed, Some(Changed::No(_))));
    let commit = store.latest_commits("test").unwrap().remove(0);
    assert!(commit.rows == 9 && commit.state.contains(r#""value":8"#), "{commit:?}");
}

#[test]
fn problems_of_both_sides_are_reported_at_once() {
    let d = dir();
    let mut p = table(d.path(), None, None);
    p.source.settings = json!({"dirr": "x"});
    p.sink.settings = json!({"dir": 5});
    let f = run(d.path(), &p).unwrap_err();
    assert_eq!(f.len(), 2, "{f:?}");
    assert!(f[0].what.contains("source table") && f[1].what.contains("sink table"), "{f:?}");
}

/// For a program that does not wait for the run to end.
#[test]
fn kill_ends_stuck_connectors_at_once_and_lets_no_others_start() {
    let d = dir();
    set_source(d.path(), &rows(0..40));
    fault(d.path(), "commit_hang_before", 1);
    let (cancel, runner) = (Cancel::default(), runner(d.path()));
    let p = table(d.path(), None, None);
    std::thread::scope(|s| {
        let running = s.spawn(|| runner.run(&p, &cancel, &mut |_| {}).unwrap());
        let file = d.path().join("fault-commit_hang_before");
        wait_for(|| std::fs::read(&file).unwrap() == b"0");
        cancel.kill();
        // Its lock is gone as soon as the process is.
        let lock = std::fs::File::open(d.path().join("target.lock")).unwrap();
        std::thread::sleep(Duration::from_millis(50));
        assert!(lock.try_lock().is_ok());
        let f = running.join().unwrap().streams.remove(0).failure.unwrap();
        assert_eq!(f.class, ErrorClass::Cancelled, "{f}");
    });
    assert!(target(d.path()).is_empty());
}

/// Whoever writes gets a broken lane, which must not hide what really happened.
#[test]
fn the_side_that_failed_is_the_one_that_is_reported() {
    let d = dir();
    // More than fits into any buffer, so the source is still writing.
    let big = |i| (i, Some(i), "x".repeat(20_000));
    set_source(d.path(), &(0..600).map(big).collect::<Vec<_>>());
    fault(d.path(), "write_error", 1);
    let mut p = table(d.path(), None, None);
    p.source.settings["slow"] = 5.into();
    let f = bad(d.path(), &p);
    assert!(f.what.contains("sink table: injected write_error"), "{f}");
}

#[test]
fn one_database_on_both_ends_is_refused_at_once_if_it_opens_only_once() {
    for name in ["exclusive-check", "exclusive-use"] {
        let d = dir();
        set_source(d.path(), &rows(0..5));
        std::fs::write(d.path().join(name), "").unwrap();
        let p = table(d.path(), None, None);
        let mut again = 0;
        let mut events = |e| {
            again += u32::from(matches!(e, Event::Reconnecting { .. } | Event::Retrying { .. }));
        };
        let f = match runner(d.path()).run(&p, &Cancel::default(), &mut events) {
            Err(mut problems) => problems.remove(0),
            Ok(mut report) => report.streams.remove(0).failure.unwrap(),
        };
        assert!(f.class == ErrorClass::Config && f.what.contains("the same table database"), "{f}");
        assert_eq!(again, 0, "{name}");

        // Someone else has it open: that may pass.
        let path = d.path().join(name);
        std::fs::write(&path, "1").unwrap();
        let other = std::fs::File::open(path).unwrap();
        other.lock().unwrap();
        let f = match run(d.path(), &p) {
            Err(mut problems) => problems.remove(0),
            Ok(mut report) => report.streams.remove(0).failure.unwrap(),
        };
        assert_eq!(f.class, ErrorClass::Transient, "{f}");
    }
}

/// Each connector gets what a stream has for itself under the name the stream has there.
#[test]
fn settings_of_one_stream_reach_only_that_stream() {
    let d = dir();
    set_source(d.path(), &with_bad(0..9, &[3]));
    let refuse = |why: &str| json!({ "refuse": why });
    let mut p = table(d.path(), Some(Read::Full), None);
    p.streams[0].target.name = "copy".into();
    p.streams[0].errors = Some(id("{stream}_bad"));
    p.streams[0].max_rejected = Limit::SAVED;
    let mut other = stream("u");
    other.errors = p.streams[0].errors.clone();
    other.own = Own { from: refuse("not u"), to: refuse("not u") };
    // The source has no `u`, so only `t` is loaded; what is for `u` does not matter to it.
    let configured = |p: &Pipeline, role| match p.configure(role, &Names::default()) {
        Request::Configure { streams, .. } => streams,
        other => panic!("{other:?}"),
    };
    assert!(configured(&p, Role::Sink).is_empty());
    let mut both = p.clone();
    both.streams.push(other);
    let of = |role| configured(&both, role).into_iter().map(|s| s.stream.name).collect::<Vec<_>>();
    assert_eq!(of(Role::Source), ["t", "u"]);
    assert_eq!(of(Role::Sink), ["copy", "u", "copy_bad", "u_bad"]);
    assert_eq!(of(Role::Errors), ["copy_bad", "u_bad"]);

    let refused = |p: &Pipeline| run(d.path(), p).unwrap_err().remove(0).what;
    p.streams[0].own.from = refuse("source says no");
    // A source is only asked for a stream when that is loaded.
    assert!(bad(d.path(), &p).what.contains("source says no"));
    p.streams[0].own = Own { from: Value::Null, to: refuse("sink says no") };
    assert!(refused(&p).contains("sink says no"));
    // Others win over those for all.
    p.sink.settings["refuse"] = "all".into();
    p.streams[0].own.to = json!({ "refuse": null });
    good(d.path(), &p);
    p.streams[0].own.to = json!({ "dir": "/" });
    let e = refused(&p);
    assert!(e.contains("\"copy\"") && e.contains("for the whole connection"), "{e}");
}
