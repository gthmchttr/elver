//! How to reach object stores is told to the connectors that use them, and to no other.

mod common;
use common::*;

/// The table connector, one side of which says that it uses object stores.
fn run(dir: &Path, p: &Pipeline, uses: bool) -> Result<Vec<Event>, String> {
    run_as(dir, p, uses.then_some("files"))
}

fn run_as(dir: &Path, p: &Pipeline, uses: Option<&'static str>) -> Result<Vec<Event>, String> {
    let mut runner = runner(dir);
    let find = runner.find;
    runner.find = Box::new(move |name| {
        let mut command = find(name)?;
        if let Some(what) = uses {
            command.env("TABLE_STORAGE", what);
        }
        Ok(command)
    });
    let mut events = vec![];
    match runner.run(p, &Cancel::default(), &mut |e| events.push(e)) {
        Ok(report) if report.succeeded() => Ok(events),
        Ok(mut report) => Err(report.streams.remove(0).failure.unwrap().to_string()),
        Err(failures) => Err(failures[0].to_string()),
    }
}

fn with_storage(dir: &Path, write_mode: WriteMode) -> Pipeline {
    let t = json!({"t": {"rows": [(1, 1, "a")], "unique": true}});
    write(dir, "source.json", &t);
    let mut p = table(dir, Some(Read::Full), Some(write_mode));
    let settings = json!({"access_key_id": "me", "secret_access_key": "hunter2"});
    p.storage.add("s3://lake", settings).unwrap();
    p
}

#[test]
fn only_connectors_that_use_it_get_it() {
    let d = tempfile::tempdir().unwrap();
    let p = with_storage(d.path(), WriteMode::Replace);
    let e = run(d.path(), &p, false).unwrap_err();
    assert!(e.contains("neither the source table nor the destination table"), "{e}");
    let told = || {
        let files = d.path().read_dir().unwrap().map(|f| f.unwrap().file_name().into_string());
        files.map(Result::unwrap).filter(|f| f.starts_with("storage-")).collect::<Vec<_>>()
    };
    assert!(told().is_empty());

    run(d.path(), &p, true).unwrap();
    assert_eq!(told().len(), 2, "both sides");
    for file in told() {
        assert_eq!(read(d.path(), &file)["s3://lake"]["secret_access_key"], "hunter2");
    }
}

#[test]
fn nested_secrets_are_hidden_by_the_connector() {
    let d = tempfile::tempdir().unwrap();
    let mut p = with_storage(d.path(), WriteMode::Replace);
    p.source.settings["refuse"] = "login with hunter2 failed".into();
    let e = run(d.path(), &p, true).unwrap_err();
    assert!(e.contains("login with *** failed"), "{e}");
}

#[test]
fn tables_in_a_store_are_changed_in_one_step() {
    let d = tempfile::tempdir().unwrap();
    let mut p = with_storage(d.path(), WriteMode::Replace);
    p.source.settings["note"] = "https://catalog.example.com/api".into();
    p.sink.settings["note"] = "s3://lake/raw".into();
    let events = run_as(d.path(), &p, Some("tables")).unwrap();
    let plan = events.into_iter().find_map(|e| match e {
        Event::Planned(plan) => Some(plan),
        _ => None,
    });
    let choices = plan.unwrap().units.remove(0).streams.remove(0).choices;
    let has = |what| choices.iter().any(|c| c.what == what);
    assert!(has("store") && !has("several files"));
    assert!(!has("web (beta)"), "the address is not a path");
}

#[test]
fn the_plan_says_that_it_is_beta_and_what_readers_see() {
    for (mode, expected) in
        [(WriteMode::Replace, "NOT IN ONE STEP"), (WriteMode::Append, "not in one step")]
    {
        let d = tempfile::tempdir().unwrap();
        let mut p = with_storage(d.path(), mode);
        let choices = |p: &Pipeline, uses| {
            let events = run(d.path(), p, uses).unwrap();
            let plan = events.into_iter().find_map(|e| match e {
                Event::Planned(plan) => Some(plan),
                _ => None,
            });
            plan.unwrap().units.remove(0).streams.remove(0).choices
        };
        let has = |c: &[elver_runner::Choice], what| c.iter().any(|c| c.what == what);
        // The connector never looks at this one, but it could be a path.
        p.sink.settings["note"] = "s3://lake/raw/{stream}".into();
        let to = choices(&p, true);
        let cloud = to.iter().find(|c| c.what == "store").unwrap();
        assert_eq!(cloud.chosen, "s3://lake");
        assert_eq!(to.iter().find(|c| c.what == "several files").unwrap().chosen, expected);

        // One stream may go somewhere else, or only come from there.
        p.streams[0].own.to = json!({"note": "here"});
        assert!(!has(&choices(&p, true), "store"));
        p.streams[0].own.from = json!({"note": "gs://raw/x"});
        let from = choices(&p, true);
        assert!(has(&from, "store") && !has(&from, "several files"));
        p.storage = Storage::default();
        assert!(!has(&choices(&p, false), "store"));
    }
}
