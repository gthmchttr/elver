use super::*;
use crate::memory::{faulty, Fate, Memory, Quirks};
use serde_json::json;

fn quick() -> Options {
    let ms = Duration::from_millis;
    Options { beat: Duration::MAX, patience: ms(60), poll: ms(10), part: 8, ..Options::default() }
}

fn target(store: Arc<dyn Objects>) -> Target {
    Target { store, address: Address::parse("s3://lake/raw/orders").unwrap() }
}

fn lock(store: &Arc<Memory>, pipeline: &str, run: &str) -> Result<Held> {
    Held::lock(&target(store.clone()), pipeline, run, quick(), &Cancel::default())
}

fn receipt(run: &str, chunk: u32, last: bool) -> CommitReceipt {
    CommitReceipt { run_id: run.into(), chunk, last, rows: 1, state: json!({"to": chunk}) }
}

fn file(held: &Held, key: &str, takes_place: bool, body: &str) -> Ready {
    let mut file = held.upload(key, takes_place, 0, &Cancel::default());
    file.write(body.as_bytes()).unwrap();
    assert_eq!(file.size(), body.len() as u64);
    file.finish().unwrap()
}

fn add(held: &Held, run: &str, files: Vec<Ready>) -> Result<CommitReceipt> {
    let data = json!({ "by": run });
    held.commit(Commit { receipt: receipt(run, 0, true), data, files, replaces: None })
}

fn data(store: &Memory) -> Vec<(String, String)> {
    let all = store.objects().into_iter().filter(|(k, _)| !k.contains(HOME));
    all.map(|(k, v)| (k, String::from_utf8(v.to_vec()).unwrap())).collect()
}

#[test]
fn a_target_has_its_private_place_beside_it() {
    let home_of = |a: &str| home(&Address::parse(a).unwrap());
    assert_eq!(home_of("s3://lake/raw/orders"), "raw/.elver/orders");
    assert_eq!(home_of("s3://lake/orders.csv"), ".elver/orders.csv");
    assert_eq!(home_of("s3://lake"), ".elver/.bucket");
}

#[test]
fn files_appear_with_the_commit_and_old_ones_go() {
    let store = Arc::new(Memory::default());
    let held = lock(&store, "p", "r1").unwrap();
    assert_eq!(held.data().unwrap(), Value::Null);
    let files = vec![
        file(&held, "raw/orders/1", false, "a body in several parts"),
        file(&held, "raw/orders/2", false, ""),
    ];
    assert_eq!((files[0].key(), files[0].size), ("raw/orders/1", 23));
    assert!(data(&store).is_empty());
    assert_eq!(add(&held, "r1", files).unwrap(), receipt("r1", 0, true));
    let both = [("raw/orders/1", "a body in several parts"), ("raw/orders/2", "")];
    assert_eq!(data(&store), both.map(|(k, v)| (k.into(), v.into())));
    drop(held);

    let held = lock(&store, "p", "r2").unwrap();
    assert_eq!(held.data().unwrap(), json!({"by": "r1"}));
    assert_eq!(held.last_commit().unwrap(), Some(receipt("r1", 0, true)));
    assert_eq!(held.lookup("r1", 0).unwrap(), Some(receipt("r1", 0, true)));
    assert_eq!(held.lookup("r1", 1).unwrap(), None);
    // One file in the place of another one, and the second goes.
    let new = file(&held, "raw/orders/1", true, "new");
    let commit = Commit {
        receipt: receipt("r2", 0, true),
        data: json!(2),
        files: vec![new],
        replaces: Some(vec!["raw/orders/1".into(), "raw/orders/2".into()]),
    };
    held.commit(commit).unwrap();
    assert_eq!(data(&store), [("raw/orders/1".into(), "new".into())]);
    drop(held);

    let seen = look(&target(store.clone()), &Cancel::default()).unwrap().unwrap();
    assert_eq!(seen, Look { data: json!(2), adding: vec![], removing: vec![] });
    assert_eq!(store.unfinished(), 0);
    let private: Vec<_> = store.objects().into_keys().filter(|k| k.contains(HOME)).collect();
    assert_eq!(private, ["raw/.elver/orders/state"]);
}

#[test]
fn nobody_gets_the_receipt_of_another_pipeline() {
    let store = Arc::new(Memory::default());
    add(&lock(&store, "p", "r1").unwrap(), "r1", vec![]).unwrap();
    let held = lock(&store, "q", "r1").unwrap();
    assert_eq!(held.last_commit().unwrap(), None);
    assert_eq!(held.lookup("r1", 0).unwrap(), None);
    // Only so many are kept, and those of others do not count.
    for i in 0..RECEIPTS + 5 {
        add(&held, &format!("q{i}"), vec![]).unwrap();
    }
    assert_eq!(held.lookup("q4", 0).unwrap(), None);
    assert!(held.lookup("q5", 0).unwrap().is_some());
    drop(held);
    assert!(lock(&store, "p", "r2").unwrap().lookup("r1", 0).unwrap().is_some());
}

#[test]
fn chunks_of_a_replace_appear_with_the_last_one() {
    let store = Arc::new(Memory::default());
    let held = lock(&store, "p", "r0").unwrap();
    let old = file(&held, "raw/orders/0", false, "old");
    add(&held, "r0", vec![old]).unwrap();
    drop(held);
    let chunk = |held: &Held, n: u32, last| {
        let files = vec![file(held, &format!("raw/orders/{}", n + 1), false, "new")];
        let replaces = Some(vec!["raw/orders/0".to_owned()]);
        held.commit(Commit { receipt: receipt("r1", n, last), data: json!(n), files, replaces })
    };
    let held = lock(&store, "p", "r1").unwrap();
    assert_eq!(held.chunk_data().unwrap(), None);
    chunk(&held, 0, false).unwrap();
    // What is only for this run survives as long as the chunks.
    let own = file(&held, &held.private("a"), false, "private");
    held.finish(&own, &Cancel::default()).unwrap();
    held.abort();
    drop(held);
    assert_eq!(data(&store).len(), 1);

    let held = lock(&store, "p", "r1").unwrap();
    assert!(held.chunk_data().unwrap().is_some() && store.objects().contains_key(own.key()));
    assert_eq!(held.last_commit().unwrap(), Some(receipt("r1", 0, false)));
    assert_eq!(held.chunk_data().unwrap(), Some(json!(0)));
    let mixed = add(&held, "r1", vec![]).unwrap_err();
    assert!(mixed.message.contains("cannot add"), "{mixed}");
    chunk(&held, 1, true).unwrap();
    let keys: Vec<_> = data(&store).into_iter().map(|(k, _)| k).collect();
    assert_eq!(keys, ["raw/orders/1", "raw/orders/2"]);
    assert!(held.chunk_data().unwrap().is_none() && !store.objects().contains_key(own.key()));
    drop(held);

    // Another run, or this one starting over, forgets them.
    let held = lock(&store, "p", "r2").unwrap();
    held.restart().unwrap();
    for again in 0..2 {
        let files = vec![file(&held, &format!("raw/orders/x{again}"), false, "x")];
        let first = receipt("r2", 0, false);
        let commit = Commit { receipt: first, data: json!(1), files, replaces: Some(vec![]) };
        held.commit(commit).unwrap();
        if again == 0 {
            held.restart().unwrap();
            assert_eq!(held.chunk_data().unwrap(), None);
        }
    }
    held.shared.lost.store(true, SeqCst); // Killed.
    drop(held);
    assert_eq!(store.unfinished(), 1);
    assert_eq!(lock(&store, "p", "r3").unwrap().chunk_data().unwrap(), None);
    assert_eq!((store.unfinished(), data(&store).len()), (0, 2));
}

#[test]
fn only_one_file_of_a_replace_can_take_a_place() {
    let store = Arc::new(Memory::default());
    let held = lock(&store, "p", "r").unwrap();
    let files = vec![file(&held, "raw/orders", true, "x")];
    assert!(add(&held, "r", files).unwrap_err().message.contains("only one file of a replace"));
    held.abort();
    assert_eq!(store.unfinished(), 0);
}

/// A load that rolls over into several files still keeps the old name for the first of them,
/// as a folder of workbooks does: a sheet holds only so many rows.
#[test]
fn one_of_several_files_can_take_a_place() {
    let store = Arc::new(Memory::default());
    let held = lock(&store, "p", "r1").unwrap();
    add(&held, "r1", vec![file(&held, "raw/orders/1", false, "old")]).unwrap();
    drop(held);

    let held = lock(&store, "p", "r2").unwrap();
    let files = vec![
        file(&held, "raw/orders/1", true, "new first"),
        file(&held, "raw/orders/2", false, "new second"),
    ];
    let commit = Commit {
        receipt: receipt("r2", 0, true),
        data: json!(2),
        files,
        replaces: Some(vec!["raw/orders/1".into()]),
    };
    held.commit(commit).unwrap();
    let both = [("raw/orders/1", "new first"), ("raw/orders/2", "new second")];
    assert_eq!(data(&store), both.map(|(k, v)| (k.into(), v.into())));
}

/// And if another file of such a load is gone, undoing it leaves the old file untouched,
/// because the one taking its place is finished last.
#[test]
fn undoing_a_load_that_takes_a_place_leaves_the_old_file() {
    let store = Arc::new(Memory::default());
    let held = lock(&store, "p", "r1").unwrap();
    add(&held, "r1", vec![file(&held, "raw/orders/1", false, "old")]).unwrap();
    drop(held);

    let held = lock(&store, "p", "r2").unwrap();
    let taking = file(&held, "raw/orders/1", true, "new first");
    let gone = file(&held, "raw/orders/2", false, "new second");
    held.shared.store.give_up(gone.key(), &gone.upload.id, &Cancel::default()).unwrap();
    let commit = Commit {
        receipt: receipt("r2", 0, true),
        data: json!(2),
        files: vec![taking, gone],
        replaces: Some(vec!["raw/orders/1".into()]),
    };
    let e = held.commit(commit).unwrap_err();
    assert_eq!(e.class, ErrorClass::Transient);
    assert_eq!(data(&store), [("raw/orders/1".into(), "old".into())]);
    assert_eq!(held.last_commit().unwrap(), Some(receipt("r1", 0, true)));
}

#[test]
fn a_run_waits_for_one_that_may_be_dead_and_not_for_one_that_is_alive() {
    let store = Arc::new(Memory::default());
    let first = lock(&store, "p", "r1").unwrap();
    let start = Instant::now();
    let second = lock(&store, "p", "r2").unwrap();
    assert!(start.elapsed() >= quick().patience);
    // The first notices when it wants something.
    let e = add(&first, "r1", vec![]).unwrap_err();
    assert_eq!(e.class, ErrorClass::Transient);
    assert!(e.message.contains("another run is loading s3://lake/raw/orders"), "{e}");
    assert!(first.last_commit().is_err() && first.forget().is_err());
    let mut late = first.upload("raw/orders/1", false, 0, &Cancel::default());
    assert!(late.write(b"more than one part").is_err());
    drop(first);

    // The same run starts again at once.
    let start = Instant::now();
    let again = lock(&store, "p", "r2").unwrap();
    assert!(start.elapsed() < quick().patience);
    drop(second);
    drop(again);

    let options = Options { beat: Duration::from_millis(5), ..quick() };
    let target = target(store.clone());
    let alive = Held::lock(&target, "p", "r3", options, &Cancel::default()).unwrap();
    let e = lock(&store, "p", "r4").err().unwrap();
    assert!(e.message.contains("another run"), "{e}");
    add(&alive, "r3", vec![]).unwrap();
    drop(alive);
    lock(&store, "p", "r4").unwrap();
}

#[test]
fn waiting_ends_with_a_cancel() {
    let store = Arc::new(Memory::default());
    let _first = lock(&store, "p", "r1").unwrap();
    let options = Options { patience: Duration::MAX, ..quick() };
    let wait = |c: &Cancel| Held::lock(&target(store.clone()), "p", "r2", options.clone(), c);
    let e = within(Duration::from_millis(30), wait).err().unwrap();
    assert_eq!(e.class, ErrorClass::Cancelled);
}

#[test]
fn a_store_that_ignores_conditions_is_refused() {
    let careless = Quirks { careless: true, ..Quirks::default() };
    let e = lock(&Arc::new(Memory::new(careless)), "p", "r").err().unwrap();
    assert_eq!(e.class, ErrorClass::Config);
    assert!(e.message.contains("Loads there are not safe"), "{e}");
}

#[test]
fn a_state_that_cannot_be_read_is_not_overwritten() {
    for (body, why) in
        [("{", "damaged"), ("{\"format\": 2}", "newer version"), ("{\"format\": 1}", "damaged")]
    {
        let store = Arc::new(Memory::default());
        let key = "raw/.elver/orders/state";
        store.put(key, body.into(), When::Always, &Cancel::default()).unwrap();
        let e = lock(&store, "p", "r").err().unwrap();
        assert!(e.message.contains(why) && e.message.contains(key), "{e}");
        assert_eq!(store.objects()[key], body);
        assert!(look(&target(store), &Cancel::default()).is_err());
    }
    assert_eq!(look(&target(Arc::new(Memory::default())), &Cancel::default()).unwrap(), None);
}

#[test]
fn a_target_without_files_is_forgotten() {
    let store = Arc::new(Memory::default());
    let held = lock(&store, "p", "r").unwrap();
    add(&held, "r", vec![]).unwrap();
    held.forget().unwrap();
    assert_eq!((held.data().unwrap(), held.last_commit().unwrap()), (Value::Null, None));
}

#[test]
fn an_unknown_outcome_is_found_out() {
    let mut unknown = 0;
    for at in 0..20 {
        let store = Arc::new(Memory::default());
        let client = faulty(&store, at, Fate::NoAnswer);
        let cancel = Cancel::default();
        let options = Options { parts: 0, ..quick() };
        let Ok(held) = Held::lock(&target(client.clone()), "p", "r", options, &cancel) else {
            continue;
        };
        let mut up = held.upload("raw/orders/1", false, 0, &cancel);
        if up.write(b"[1]").is_err() {
            continue;
        }
        let Ok(up) = up.finish() else { continue };
        if let Err(e) = add(&held, "r", vec![up]) {
            assert_eq!(e.class, ErrorClass::CommitUnknown, "{e}");
            unknown += 1;
            let found = held.lookup("r", 0).unwrap();
            assert_eq!(found.is_some(), !data(&store).is_empty());
            // What was still under way changes nothing any more.
            while client.network.arrive(0) {}
            assert_eq!(held.lookup("r", 0).unwrap(), found);
            assert_eq!(found.is_some(), !data(&store).is_empty());
        }
    }
    assert!(unknown >= 3, "{unknown}");
}

#[test]
fn a_commit_whose_uploads_expired_is_undone() {
    let store = Arc::new(Memory::default());
    let held = lock(&store, "p", "r").unwrap();
    let one = file(&held, "raw/orders/1", false, "1");
    let two = file(&held, "raw/orders/2", false, "2");
    // The second is gone.
    held.shared.store.give_up(two.key(), &two.upload.id, &Cancel::default()).unwrap();
    let e = add(&held, "r", vec![one, two]).unwrap_err();
    assert_eq!(e.class, ErrorClass::Transient);
    assert!(e.message.contains("load it again"), "{e}");
    assert!(data(&store).is_empty());
    assert_eq!(held.last_commit().unwrap(), None);
    let three = file(&held, "raw/orders/3", false, "3");
    add(&held, "r", vec![three]).unwrap();
    assert_eq!(data(&store).len(), 1);

    let mut gone = held.upload("raw/orders/4", false, 0, &Cancel::default());
    gone.write(b"12345678").unwrap();
    store.expire(u64::MAX);
    let e = gone.write(b"12345678").and_then(|()| gone.finish().map(drop)).unwrap_err();
    assert!(e.message.contains("forgotten"), "{e}");
    let own = Ready {
        upload: crate::Upload { key: held.private("x"), id: "?".into(), parts: vec![] },
        size: 0,
        load: "?".into(),
        was: None,
        takes_place: false,
    };
    assert!(held.finish(&own, &Cancel::default()).unwrap_err().message.contains("forgotten"));
}

#[test]
fn a_file_has_so_many_parts_at_most() {
    let store = Arc::new(Memory::default());
    let options = Options { part: 1, parts: 0, ..quick() };
    let target = target(store.clone());
    let cancel = Cancel::default();
    let held = Held::lock(&target, "p", "r", options, &cancel).unwrap();
    let mut file = held.upload("raw/orders/1", false, 0, &cancel);
    file.write(&[0; 10_000]).unwrap();
    assert!(file.write(&[0]).unwrap_err().message.contains("max_file_size"));
    // If it is known to get large, its parts are large.
    let large = held.upload("raw/orders/2", false, 1 << 40, &cancel);
    assert!(large.part as u64 * 10_000 > 2 << 40, "{}", large.part);
}
