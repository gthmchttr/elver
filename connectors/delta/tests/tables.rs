//! What the conformance suite cannot know about Delta and its other programs.

mod common;

use common::{columns, log, now, read, unescape, Maker};
use elver_sdk::protocol::{client::Client, *};
use elver_testkit::conformance::Change;
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, spec, stream as id, Got, Loader};
use elver_testkit::files::{self, Format};
use serde_json::{json, Value};
use std::fs;
use std::path::{Path, PathBuf};
use tempfile::{tempdir, TempDir};
use ColumnType as T;
use WriteMode::{Append, Merge, Replace};

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-delta");

fn start(role: Role, config: &Value) -> Result<Client> {
    driver::start(PROGRAM, role, config, &[])
}

fn int(v: i64) -> Cell {
    Cell::Int(v)
}

fn t(v: &str) -> Cell {
    Cell::text(v)
}

fn pairs() -> TableDef {
    TableDef::new("t", &[("id", T::Int64), ("v", T::Text)], &["id"])
}

fn pair(i: i64, v: &str) -> Row {
    vec![int(i), t(v)]
}

fn many(ids: std::ops::Range<i64>, v: &str) -> Vec<Row> {
    ids.map(|i| pair(i, v)).collect()
}

/// A folder with tables, loaded with these settings.
struct Lake {
    dir: TempDir,
    config: Value,
    runs: std::cell::Cell<u32>,
}

impl Lake {
    fn new(settings: Value) -> Self {
        let dir = tempdir().unwrap();
        let mut config = settings;
        config["path"] = json!(dir.path());
        Self { dir, config, runs: 0.into() }
    }

    fn table(&self) -> PathBuf {
        self.dir.path().join("t")
    }

    fn sink(&self) -> Client {
        start(Role::Sink, &self.config).unwrap()
    }

    fn load(&self, mode: WriteMode, table: &TableDef, rows: &[Row]) -> Result<()> {
        self.runs.set(self.runs.get() + 1);
        driver::load(self.sink(), &format!("run {}", self.runs.get()), mode, table, rows)
    }

    fn rows(&self, table: &TableDef) -> Vec<Row> {
        sorted(read(&self.table(), table).unwrap())
    }

    /// What Elver reads.
    fn read(&self, key: Value) -> Result<Got> {
        let config = json!({"path": self.dir.path(), "key": key});
        driver::read_table(&start(Role::Source, &config)?, "t", 3, 0)
    }
}

fn sorted(mut rows: Vec<Row>) -> Vec<Row> {
    rows.sort();
    rows
}

fn refused<T>(result: Result<T>, class: ErrorClass, part: &str) {
    let e = result.err().expect("it is refused");
    assert!(e.class == class && e.message.contains(part), "{e:?}");
}

/// Changes the properties and columns of the next version of a table.
fn alter(maker: &mut Maker, change: impl FnOnce(&mut Value, &mut Value)) {
    let mut actions = maker.begin();
    let mut schema: Value =
        serde_json::from_str(actions[1]["metaData"]["schemaString"].as_str().unwrap()).unwrap();
    change(&mut actions[1]["metaData"]["configuration"], &mut schema["fields"]);
    actions[1]["metaData"]["schemaString"] = schema.to_string().into();
    maker.commit(actions).unwrap();
}

#[test]
fn tables_of_others_keep_what_they_are() {
    let lake = Lake::new(json!({}));
    let mut maker = Maker::new(&lake.table(), &pairs(), false).unwrap();
    alter(&mut maker, |properties, _| {
        properties["delta.enableDeletionVectors"] = "true".into();
        properties["mine"] = "stays".into();
    });
    maker.append(&many(0..5, "old")).unwrap();
    lake.load(Append, &pairs(), &[pair(9, "new")]).unwrap();
    lake.load(Merge, &pairs(), &[pair(1, "merged"), pair(7, "new")]).unwrap();
    let mut expected = many(0..5, "old");
    expected[1] = pair(1, "merged");
    expected.extend([pair(7, "new"), pair(9, "new")]);
    assert_eq!(lake.rows(&pairs()), expected);
    assert_eq!(sorted(lake.read(json!("id")).unwrap().rows), expected);
    let after = now(&lake.table());
    assert_eq!(after.meta["id"], "id of t");
    assert_eq!(after.meta["configuration"]["mine"], "stays");
    // The whole merge was one version, and the first file only lost a row.
    let last = log(&lake.table()).pop().unwrap();
    let count = |kind| last.iter().filter(|a| !a[kind].is_null()).count();
    assert_eq!((count("add"), count("remove"), count("domainMetadata")), (2, 1, 1));

    lake.load(Replace, &pairs(), &[pair(1, "all")]).unwrap();
    assert_eq!(lake.rows(&pairs()), [pair(1, "all")]);
    assert_eq!(now(&lake.table()).meta["configuration"]["mine"], "stays");
}

/// Copies a folder and all that is in it.
fn copy(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy(&entry.path(), &to);
        } else {
            fs::copy(entry.path(), to).unwrap();
        }
    }
}

/// `tests/data/delta-rs` was written by delta-rs 1.7.0: rows 0 to 3, rows 4 and 5, then 0 deleted.
#[test]
fn a_table_of_delta_rs_is_read_and_merged_into() {
    let lake = Lake::new(json!({}));
    copy(&Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/delta-rs"), &lake.table());
    let columns = [
        ("id", T::Int64),
        ("part", T::Text),
        ("price", T::Decimal { precision: 12, scale: 2 }),
        ("at", T::Timestamp { utc: true }),
        ("local", T::Timestamp { utc: false }),
        ("größe", T::Text),
    ];
    let table = TableDef::new("t", &columns, &["id", "part"]);
    let row = |i: i64, size: Cell| {
        let noon = int((19723 + i) * 86_400_000_000 + 43_200_000_000);
        let part = if i % 2 == 0 { "z" } else { "x y" };
        vec![int(i), t(part), Cell::decimal(i128::from(i) * 25), noon.clone(), noon, size]
    };
    let size = |i: i64| if i == 3 { Cell::Null } else { t(&format!("v{i}")) };
    let mut expected: Vec<Row> = (1..6).map(|i| row(i, size(i))).collect();
    let got = lake.read(json!(null)).unwrap();
    assert_eq!(sorted(got.rows), expected);

    lake.load(Merge, &table, &[row(2, t("merged")), row(6, t("new"))]).unwrap();
    expected[1] = row(2, t("merged"));
    expected.push(row(6, t("new")));
    assert_eq!(sorted(lake.read(json!(null)).unwrap().rows), expected);
}

#[test]
fn a_merge_reads_only_keys_that_may_match() {
    let lake = Lake::new(json!({}));
    for i in 0..3 {
        lake.load(Append, &pairs(), &many(i * 100..i * 100 + 50, "old")).unwrap();
    }
    let first = |i: i64| {
        let files = now(&lake.table()).files;
        let ours = files.iter().find(|(_, add)| {
            let stats: Value = serde_json::from_str(add["stats"].as_str().unwrap()).unwrap();
            stats["minValues"]["id"] == i
        });
        lake.table().join(ours.unwrap().0)
    };
    // One is out of reach, and of the other the values are damaged.
    let (far, near) = (first(200), first(100));
    fs::rename(&far, far.with_extension("away")).unwrap();
    let whole = fs::read(&near).unwrap();
    let meta = parquet::file::metadata::ParquetMetaDataReader::new();
    let meta = meta.parse_and_finish(&bytes(&whole)).unwrap();
    let (start, length) = meta.row_group(0).column(1).byte_range();
    let mut damaged = whole.clone();
    damaged[start as usize..(start + length) as usize].fill(0xff);
    fs::write(&near, damaged).unwrap();
    lake.load(Merge, &pairs(), &[pair(110, "new"), pair(160, "new")]).unwrap();
    fs::write(&near, whole).unwrap();
    fs::rename(far.with_extension("away"), &far).unwrap();
    let rows = lake.rows(&pairs());
    assert_eq!(rows.len(), 151);
    assert_eq!(rows.iter().filter(|r| r[1] == t("new")).count(), 2);
}

fn bytes(of: &[u8]) -> bytes::Bytes {
    bytes::Bytes::copy_from_slice(of)
}

/// Another program commits while a load has written its rows, but not committed them.
#[test]
fn other_writers_come_in_between() {
    for (mode, others) in [(Append, 3), (Merge, 3), (Replace, 0)] {
        let lake = Lake::new(json!({}));
        lake.load(Append, &pairs(), &many(0..3, "old")).unwrap();
        let (loader, status) = Loader::lock(lake.sink(), "t", "late").unwrap();
        loader.prepare(&pairs(), mode, &status).unwrap();
        loader.write(&pairs(), 0, &[pair(1, "late"), pair(12, "late")]).unwrap();
        let files = now(&lake.table()).files.len();
        assert_eq!(files, 1, "nobody sees it yet");
        // The lock is only for one program at a time.
        let locked = Loader::lock(lake.sink(), "t", "other");
        assert!(locked.is_err(), "{mode:?}");
        // One that knows nothing of the lock.
        append_by_hand(&lake, &many(10..13, "other"));
        loader.commit(0, true, 2).unwrap();
        let rows = lake.rows(&pairs());
        let count = |v: &str| rows.iter().filter(|r| r[1] == t(v)).count();
        assert_eq!(count("late"), 2, "{mode:?}");
        let expected = if mode == Merge { 2 } else { others };
        assert_eq!(count("other"), expected, "{mode:?}: {rows:?}");
    }
}

/// A version by another program: a file like those that are there.
fn append_by_hand(lake: &Lake, rows: &[Row]) {
    let table = lake.table();
    let side = Lake::new(json!({}));
    side.load(Append, &pairs(), rows).unwrap();
    let versions = log(&side.table());
    let add = versions[0].iter().find(|a| !a["add"].is_null()).unwrap();
    let path = add["add"]["path"].as_str().unwrap();
    fs::copy(side.table().join(path), table.join(path)).unwrap();
    let next = log(&table).len();
    fs::write(table.join(format!("_delta_log/{next:020}.json")), format!("{add}\n")).unwrap();
}

/// 100 commits of another program, some of them right before one of ours.
#[test]
fn faster_writers_are_waited_for() {
    let lake = Lake::new(json!({}));
    lake.load(Merge, &pairs(), &many(0..10, "old")).unwrap();
    let side = Lake::new(json!({}));
    side.load(Append, &pairs(), &[pair(1, "other")]).unwrap();
    let add = log(&side.table())[0].iter().find(|a| !a["add"].is_null()).unwrap().clone();
    let data = fs::read(side.table().join(add["add"]["path"].as_str().unwrap())).unwrap();
    let table = lake.table();
    let others = 100;
    std::thread::scope(|s| {
        s.spawn(|| {
            for n in 0..others {
                let (mut add, name) = (add.clone(), format!("other-{n}.parquet"));
                add["add"]["path"] = name.clone().into();
                fs::write(table.join(name), &data).unwrap();
                let new = table.join("other.json");
                fs::write(&new, format!("{add}\n")).unwrap();
                let mut version = 0;
                // Only one program can make a name.
                while fs::hard_link(&new, table.join(format!("_delta_log/{version:020}.json")))
                    .is_err()
                {
                    version += 1;
                }
                fs::remove_file(new).unwrap();
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        });
        for i in 0..10 {
            lake.load(Merge, &pairs(), &many(5..15, &format!("run {i}"))).unwrap();
        }
    });
    let rows = lake.rows(&pairs());
    // Theirs all have the key 1, which no load of ours has.
    let expected = [many(0..5, "old"), vec![pair(1, "other"); others], many(5..15, "run 9")];
    assert_eq!(rows, sorted(expected.concat()));
}

#[test]
fn a_table_that_changed_meanwhile_is_loaded_again() {
    let lake = Lake::new(json!({}));
    let mut maker = Maker::new(&lake.table(), &pairs(), false).unwrap();
    let (loader, status) = Loader::lock(lake.sink(), "t", "late").unwrap();
    loader.prepare(&pairs(), Append, &status).unwrap();
    loader.write(&pairs(), 0, &[pair(1, "late")]).unwrap();
    alter(&mut maker, |properties, fields| {
        properties["delta.columnMapping.maxColumnId"] = "3".into();
        let mut new = fields[1].clone();
        new["name"] = "new".into();
        new["metadata"]["delta.columnMapping.physicalName"] = "c9".into();
        new["metadata"]["delta.columnMapping.id"] = 3.into();
        fields.as_array_mut().unwrap().push(new);
    });
    refused(loader.commit(0, true, 1), ErrorClass::Transient, "load it again");
    loader.client.call(Request::Abort).unwrap();
    // What was written is gone too.
    let left = |e: fs::DirEntry| e.path().extension().is_some_and(|e| e == "parquet");
    assert!(!fs::read_dir(lake.table()).unwrap().any(|e| left(e.unwrap())));
    // New columns get names that nobody has.
    let more = TableDef::new(
        "t",
        &[("id", T::Int64), ("v", T::Text), ("new", T::Text), ("a b", T::Text)],
        &["id"],
    );
    let row = [vec![int(1), t("x"), t("y"), t("z")]];
    lake.load(Append, &more, &row).unwrap();
    assert_eq!(lake.rows(&more), row);
}

#[test]
fn a_newer_run_ends_an_older_one() {
    let lake = Lake::new(json!({}));
    lake.load(Append, &pairs(), &[pair(0, "old")]).unwrap();
    let (loader, status) = Loader::lock(lake.sink(), "t", "slow").unwrap();
    loader.prepare(&pairs(), Append, &status).unwrap();
    loader.write(&pairs(), 0, &[pair(1, "slow")]).unwrap();
    // As if the lock was lost.
    let side = Lake { dir: tempdir().unwrap(), config: lake.config.clone(), runs: 7.into() };
    fs::rename(lake.dir.path().join(".elver"), side.dir.path().join("elver")).unwrap();
    side.load(Append, &pairs(), &[pair(2, "newer")]).unwrap();
    refused(loader.commit(0, true, 1), ErrorClass::Transient, "another run");
    assert_eq!(lake.rows(&pairs()), [pair(0, "old"), pair(2, "newer")]);
}

#[test]
fn what_would_damage_a_table_is_refused() {
    type Change = fn(&mut Value, &mut Value);
    let vectors = "delta.enableDeletionVectors";
    let cases: Vec<(&str, WriteMode, Change, &str)> = vec![
        ("feed", Merge, |p, _| p["delta.enableChangeDataFeed"] = "true".into(), "Change Data Feed"),
        ("vectors", Merge, |_, _| (), vectors),
        ("append", Merge, |p, _| p["delta.appendOnly"] = "true".into(), "delta.appendOnly"),
        ("append", Replace, |p, _| p["delta.appendOnly"] = "true".into(), "delta.appendOnly"),
        ("check", Append, |p, _| p["delta.constraints.few"] = "id < 5".into(), "\"few\""),
        (
            "generated",
            Append,
            |_, f| f[1]["metadata"]["delta.generationExpression"] = "'a'".into(),
            "generated",
        ),
        (
            "numbered",
            Append,
            |_, f| f[0]["metadata"]["delta.identity.start"] = 1.into(),
            "numbered",
        ),
        (
            "default",
            Append,
            |p, f| {
                p["delta.columnMapping.maxColumnId"] = "3".into();
                let mut new = f[1].clone();
                new["name"] = "new".into();
                new["metadata"]["delta.columnMapping.physicalName"] = "c9".into();
                new["metadata"]["delta.columnMapping.id"] = 3.into();
                new["metadata"]["CURRENT_DEFAULT"] = "'a'".into();
                f.as_array_mut().unwrap().push(new);
            },
            "has a default",
        ),
        (
            "invariant",
            Append,
            |_, f| f[0]["metadata"]["delta.invariants"] = "{}".into(),
            "cannot check",
        ),
    ];
    for (name, mode, change, part) in cases {
        let lake = Lake::new(json!({}));
        let mut maker = Maker::new(&lake.table(), &pairs(), false).unwrap();
        alter(&mut maker, change);
        maker.append(&[pair(1, "old")]).unwrap();
        refused(lake.load(mode, &pairs(), &[pair(2, "x")]), ErrorClass::Config, part);
        assert_eq!(log(&lake.table()).len(), 3, "{name}");
    }

    // A table that cannot keep a receipt, and one whose features nobody here knows.
    for (from, to, part) in [
        ("domainMetadata", "changeDataFeed", "'delta.feature.domainMetadata' = 'supported'"),
        ("domainMetadata", "fromTheFuture", ""),
    ] {
        let lake = Lake::new(json!({}));
        let maker = Maker::new(&lake.table(), &pairs(), false).unwrap();
        let path = maker.folder.join(format!("_delta_log/{:020}.json", 0));
        fs::write(&path, fs::read_to_string(&path).unwrap().replace(from, to)).unwrap();
        let failed = lake.load(Append, &pairs(), &[pair(2, "x")]).unwrap_err();
        assert!(failed.message.contains(part), "{failed}");
        assert_eq!(log(&lake.table()).len(), 1);
    }

    // A row whose partition the load does not say cannot be replaced.
    let lake = Lake::new(json!({"partition_by": "v"}));
    lake.load(Merge, &pairs(), &[pair(2, "x")]).unwrap();
    let ids = TableDef::new("t", &[("id", T::Int64)], &["id"]);
    refused(lake.load(Merge, &ids, &[vec![int(2)]]), ErrorClass::Config, "divided by \"v\"");

    // The files of a new table are divided, not those of one that is there.
    let lake = Lake::new(json!({}));
    lake.load(Append, &pairs(), &[pair(2, "x")]).unwrap();
    let by = Lake { config: json!({"path": lake.dir.path(), "partition_by": ["v"]}), ..lake };
    refused(by.load(Append, &pairs(), &[pair(2, "x")]), ErrorClass::Config, "partition_by");
}

#[test]
fn columns_come_but_do_not_change() {
    let lake = Lake::new(json!({}));
    lake.load(Append, &pairs(), &[pair(1, "old"), pair(2, "old")]).unwrap();
    let wide = TableDef::new("t", &[("id", T::Int64), ("v", T::Text), ("w", T::Date)], &["id"]);
    lake.load(Merge, &wide, &[vec![int(1), t("new"), int(5)]]).unwrap();
    let null = Cell::Null;
    let two = vec![int(2), t("old"), null.clone()];
    assert_eq!(lake.rows(&wide), [vec![int(1), t("new"), int(5)], two.clone()]);
    // A merge without a column leaves it as it is, and one that nobody knew is null.
    lake.load(Merge, &pairs(), &[pair(1, "newer"), pair(3, "new")]).unwrap();
    let three = vec![int(3), t("new"), null];
    assert_eq!(lake.rows(&wide), [vec![int(1), t("newer"), int(5)], two, three]);

    let other = |ty| TableDef::new("t", &[("id", T::Int64), ("v", ty)], &["id"]);
    let row = |v| [vec![int(1), v]];
    refused(lake.load(Append, &other(T::Bool), &row(Cell::Bool(true))), ErrorClass::Schema, "");
    let small = Lake::new(json!({}));
    let narrow = TableDef::new("t", &[("id", T::Int32), ("v", T::Text)], &["id"]);
    small.load(Append, &narrow, &[pair(1, "x")]).unwrap();
    refused(small.load(Append, &pairs(), &[pair(1, "x")]), ErrorClass::Schema, "\"id\" is integer");
    let odd = TableDef::new("t", &[("id", T::Int32), ("v", T::Text), ("a b", T::Text)], &["id"]);
    let row = [vec![int(1), t("x"), t("y")]];
    refused(small.load(Append, &odd, &row), ErrorClass::Config, "columnMapping");
    let time = T::Timestamp { utc: false };
    let time = TableDef::new("t", &[("id", T::Int32), ("v", T::Text), ("at", time)], &["id"]);
    let row = [vec![int(1), t("x"), int(5)]];
    refused(small.load(Append, &time, &row), ErrorClass::Config, "timestampNtz");
}

#[test]
fn rows_go_into_partitions_and_come_back() {
    let table = TableDef::new(
        "t",
        &[
            ("id", T::Int64),
            ("place", T::Text),
            ("day", T::Date),
            ("at", T::Timestamp { utc: true }),
            ("n", T::Decimal { precision: 9, scale: 2 }),
            ("v", T::Text),
        ],
        &["id"],
    );
    let row = |i: i64, place: Cell, v: &str| {
        let at = int(i * 1_000_003);
        vec![int(i), place, int(i % 2), at, Cell::decimal(i.into()), t(v)]
    };
    let places = [t("a b/c=d%:é"), t("__HIVE_DEFAULT_PARTITION__"), Cell::Null, t("x")];
    let rows: Vec<_> = (0..40).map(|i| row(i, places[i as usize % 4].clone(), "old")).collect();
    for by in [json!("place"), json!(["place", "day"]), json!(["at", "n"])] {
        let lake = Lake::new(json!({"partition_by": by, "max_file_rows": 7}));
        lake.load(Append, &table, &rows).unwrap();
        assert_eq!(lake.rows(&table), rows, "{by}");
        assert_eq!(sorted(lake.read(json!(null)).unwrap().rows), rows, "{by}");
        // Another place for a row, and the same for another.
        let changed = [row(3, t("a b/c=d%:é"), "new"), row(4, places[0].clone(), "new")];
        lake.load(Merge, &table, &changed).unwrap();
        let mut expected = rows.clone();
        expected[3..5].clone_from_slice(&changed);
        assert_eq!(lake.rows(&table), expected, "{by}");
        assert_eq!(sorted(lake.read(json!(null)).unwrap().rows), expected, "{by}");
        lake.load(Replace, &table, &rows[..2]).unwrap();
        assert_eq!(lake.rows(&table), rows[..2]);
        let bys = now(&lake.table()).meta["partitionColumns"].clone();
        assert_eq!(bys, if by.is_string() { json!([by]) } else { by });
    }
    let lake = Lake::new(json!({"partition_by": "place"}));
    let empty = lake.load(Append, &table, &[row(1, t(""), "x")]);
    refused(empty, ErrorClass::BadData, "empty text");
    let lake = Lake::new(json!({"partition_by": "nowhere"}));
    refused(lake.load(Append, &pairs(), &[pair(1, "x")]), ErrorClass::Config, "nowhere");
}

/// Files end at `max_file_rows`, and later rows of the load replace those in earlier ones.
#[test]
fn the_last_row_of_a_key_wins() {
    let lake = Lake::new(json!({"max_file_rows": 100, "compression": "snappy"}));
    lake.load(Merge, &pairs(), &many(0..1000, "old")).unwrap();
    let (loader, status) = Loader::lock(lake.sink(), "t", "again").unwrap();
    loader.prepare(&pairs(), Merge, &status).unwrap();
    let rows = [many(500..1500, "first"), many(1400..1600, "second")].concat();
    loader.write(&pairs(), 0, &rows).unwrap();
    loader.commit(0, true, rows.len()).unwrap();
    let expected =
        [many(0..500, "old"), many(500..1400, "first"), many(1400..1600, "second")].concat();
    assert_eq!(lake.rows(&pairs()), expected);
    // No file of the first load but those with rows below 500 is left.
    assert!(now(&lake.table()).files.values().all(|add| add["deletionVector"].is_null()));
}

#[test]
fn keys_of_any_type_are_found() {
    let text = "a text that is longer than what statistics keep of it, which is sixty-four bytes";
    let cases: Vec<(T, [Cell; 3])> = vec![
        (T::Text, [t(text), t("é"), t("")]),
        (T::Date, [int(-1), int(0), int(20_000)]),
        (T::Timestamp { utc: true }, [int(-1), int(0), int(1_700_000_000_123_456)]),
        (T::Timestamp { utc: false }, [int(-1), int(0), int(1_700_000_000_123_456)]),
        (T::Decimal { precision: 38, scale: 3 }, [-5, 0, 10i128.pow(37)].map(Cell::decimal)),
        (T::Float64, [-0.5, 0.0, f64::NAN].map(Cell::float)),
        (T::Binary, [vec![], vec![0], vec![255, 0]].map(Cell::Bytes)),
        (T::Bool, [Cell::Bool(true), Cell::Bool(false), Cell::Bool(true)]),
    ];
    for (ty, values) in cases {
        let lake = Lake::new(json!({}));
        let table =
            TableDef::new("t", &[("k", ty.clone()), ("i", T::Int16), ("v", T::Text)], &["k", "i"]);
        let row = |i: usize, v: &str| vec![values[i].clone(), int(i as i64), t(v)];
        lake.load(Append, &table, &[row(0, "old"), row(1, "old"), row(2, "old")]).unwrap();
        lake.load(Merge, &table, &[row(0, "new"), row(2, "new")]).unwrap();
        let expected = sorted(vec![row(0, "new"), row(1, "old"), row(2, "new")]);
        assert_eq!(lake.rows(&table), expected, "{ty:?}");
        let mut null = row(0, "x");
        null[0] = Cell::Null;
        let mut loose = table.clone();
        loose.schema.fields[0].nullable = true;
        refused(lake.load(Merge, &loose, &[null]), ErrorClass::BadData, "key is null");
    }
}

#[test]
fn long_logs_have_checkpoints() {
    let lake = Lake::new(json!({}));
    let names = &["v"];
    let odd = TableDef::new("t", &[("a key, (odd)", T::Int64), ("v", T::Text)], &["a key, (odd)"]);
    for i in 0..23 {
        let mode = if i % 5 == 4 { Merge } else { Append };
        lake.load(mode, &odd, &[pair(i, "x"), pair(100 + i, "y")]).unwrap();
    }
    assert!(!columns(&now(&lake.table()).meta).iter().any(|(_, n)| names.contains(&n.as_str())));
    let rows = lake.rows(&odd);
    assert_eq!(rows.len(), 46);
    for version in 0..20 {
        fs::remove_file(lake.table().join(format!("_delta_log/{version:020}.json"))).unwrap();
    }
    assert_eq!(sorted(lake.read(json!(null)).unwrap().rows), rows);
    lake.load(Merge, &odd, &[pair(3, "new")]).unwrap();
    let got = sorted(lake.read(json!(null)).unwrap().rows);
    assert_eq!((got.len(), &got[3]), (46, &pair(3, "new")));
}

fn resume(lake: &Lake, position: Option<Value>, most: Option<u64>) -> Result<Got> {
    let config = json!({"path": lake.dir.path(), "key": {"t": "id"}});
    driver::resume(&start(Role::Source, &config)?, "t", position, most, false)
}

#[test]
fn added_rows_are_followed() {
    let lake = Lake::new(json!({}));
    let mut maker = Maker::new(&lake.table(), &pairs(), false).unwrap();
    maker.append(&many(0..3, "a")).unwrap();
    let first = resume(&lake, None, None).unwrap();
    assert_eq!(first.rows.len(), 3);
    let at = first.end.position.clone().unwrap();
    assert!(resume(&lake, Some(at.clone()), None).unwrap().rows.is_empty());
    maker.append(&many(3..5, "b")).unwrap();
    maker.compact().unwrap();
    maker.append(&many(5..9, "c")).unwrap();
    // Whole versions, until there are enough rows.
    let some = resume(&lake, Some(at.clone()), Some(2)).unwrap();
    assert_eq!((some.rows, some.end.more), (many(3..5, "b"), true));
    let rest = resume(&lake, some.end.position, None).unwrap();
    assert_eq!((rest.rows, rest.end.more), (many(5..9, "c"), false));
    assert_eq!(resume(&lake, Some(at.clone()), None).unwrap().rows.len(), 6);

    let lost = |at: &Value, part| {
        let e = resume(&lake, Some(at.clone()), None).err().unwrap();
        assert!(e.message.contains("read in full again"), "{e}");
        refused(Err::<(), _>(e), ErrorClass::PositionLost, part);
    };
    // VACUUM removes what the compaction has replaced.
    let gone = maker.folder.join("part-2-1.parquet");
    fs::rename(&gone, gone.with_extension("away")).unwrap();
    lost(&at, "VACUUM");
    fs::rename(gone.with_extension("away"), &gone).unwrap();
    let now = rest.end.position.unwrap();
    maker.change(&Change::Delete(pair(1, "a"))).unwrap();
    lost(&now, "enableChangeDataFeed");
    refused(resume(&lake, Some(json!(5)), None), ErrorClass::PositionLost, "this connector");
}

#[test]
fn changes_are_followed_with_a_feed() {
    let lake = Lake::new(json!({}));
    let mut maker = Maker::new(&lake.table(), &pairs(), true).unwrap();
    maker.append(&many(0..3, "a")).unwrap();
    let first = resume(&lake, None, None).unwrap();
    let at = first.end.position.clone().unwrap();
    // The lane says whether a row is gone, and when it changed.
    let seen = |got: &Got| -> Vec<Row> { got.rows.clone() };
    assert_eq!(seen(&first)[0], [pair(0, "a"), vec![Cell::Bool(false), int(3)]].concat());
    maker.change(&Change::Update(pair(1, "b"))).unwrap();
    maker.change(&Change::Delete(pair(2, "a"))).unwrap();
    maker.append(&[pair(7, "new")]).unwrap();
    let got = resume(&lake, Some(at.clone()), None).unwrap();
    let mark = |i, v: Cell, gone, when| vec![int(i), v, Cell::Bool(gone), int(when)];
    let mut expected =
        vec![mark(1, t("b"), false, 5), mark(2, Cell::Null, true, 6), mark(7, t("new"), false, 9)];
    expected.sort();
    assert_eq!(sorted(seen(&got)), expected);
    let part = resume(&lake, Some(at.clone()), Some(1)).unwrap();
    assert!(part.end.more && part.rows.len() == 1);
    // The old key has to go if an update changes it.
    let at = got.end.position.clone();
    maker.change(&Change::Rekey { from: pair(7, "new"), to: pair(8, "new") }).unwrap();
    let rekeyed = resume(&lake, at, None).unwrap();
    let expected = [mark(7, Cell::Null, true, 10), mark(8, t("new"), false, 11)];
    assert_eq!(sorted(seen(&rekeyed)), expected);

    let at = first.end.position.clone().unwrap();
    fs::remove_file(maker.folder.join("_change_data/cdc-3.parquet")).unwrap();
    refused(resume(&lake, Some(at.clone()), None), ErrorClass::PositionLost, "read in full");
    fs::remove_file(maker.folder.join(format!("_delta_log/{:020}.json", 0))).unwrap();
    // Without its key, only added rows can be followed.
    let config = json!({"path": lake.dir.path()});
    let source = start(Role::Source, &config).unwrap();
    assert!(driver::resume(&source, "t", Some(at), None, false).is_err());
}

#[test]
fn windows_of_small_types() {
    for (ty, cursor) in [
        (T::Int16, CursorValue::Int as fn(i64) -> CursorValue),
        (T::Int32, CursorValue::Int),
        (T::Date, |i| CursorValue::Date(i as i32)),
        (T::Decimal { precision: 5, scale: 0 }, |i| CursorValue::Decimal(i.to_string())),
    ] {
        let lake = Lake::new(json!({}));
        let table = TableDef::new("t", &[("id", T::Int64), ("c", ty.clone())], &["id"]);
        let value =
            |i: i64| if matches!(ty, T::Decimal { .. }) { Cell::decimal(i.into()) } else { int(i) };
        for i in 0..3 {
            lake.load(Append, &table, &[vec![int(i), value(i * 10)]]).unwrap();
        }
        let source = start(Role::Source, &json!({"path": lake.dir.path()})).unwrap();
        driver::open(&source, &[id("t")], Some("c"), ReadMode::Table).unwrap();
        let window = Window {
            cursor: "c".into(),
            lower: Some(Bound { value: cursor(0), inclusive: false }),
            upper: Some(Bound { value: cursor(10), inclusive: true }),
            include_nulls: false,
        };
        let plan = driver::plan(&source, 0, ReadSpec { window: Some(window), ..spec(1) }).unwrap();
        assert_eq!(plan.partitions[0].descriptor["pieces"].as_array().unwrap().len(), 1, "{ty:?}");
        assert_eq!(driver::read(&source, 0, &plan).unwrap().0, [vec![int(1), value(10)]]);
    }
}

#[test]
fn windows_skip_files() {
    let lake = Lake::new(json!({}));
    let time = T::Timestamp { utc: true };
    let table = TableDef::new("t", &[("id", T::Int64), ("at", time), ("n", T::Text)], &["id"]);
    let row = |i: i64| vec![int(i), int(i * 1000), t(&format!("{i:04}"))];
    for i in 0..4 {
        let rows: Vec<_> = (i * 10..i * 10 + 10).map(row).collect();
        lake.load(Merge, &table, &rows).unwrap();
    }
    // The highest one is deleted.
    let keep: Vec<_> = (38..40).map(|i| vec![int(i), int(1), t("0001")]).collect();
    lake.load(Merge, &table, &keep).unwrap();
    let config = json!({"path": lake.table()});
    for (cursor, max) in [
        ("id", CursorValue::Int(39)),
        ("at", CursorValue::TimestampMicros { micros: 37_000, utc: true }),
        ("n", CursorValue::Text("0037".into())),
    ] {
        let source = start(Role::Source, &config).unwrap();
        let bounds = driver::open(&source, &[id("t")], Some(cursor), ReadMode::Table).unwrap();
        assert_eq!(bounds[0].clone().unwrap().max.unwrap(), max, "{cursor}");
        let edge = |i: i64, inclusive| {
            let value = match cursor {
                "id" => CursorValue::Int(i),
                "at" => CursorValue::TimestampMicros { micros: i * 1000, utc: true },
                _ => CursorValue::Text(format!("{i:04}")),
            };
            Some(Bound { value, inclusive })
        };
        let window = Window {
            cursor: cursor.into(),
            lower: edge(18, false),
            upper: edge(21, true),
            include_nulls: false,
        };
        let plan = driver::plan(&source, 0, ReadSpec { window: Some(window), ..spec(1) }).unwrap();
        assert_eq!(plan.partitions[0].descriptor["pieces"].as_array().unwrap().len(), 2);
        let rows = driver::read(&source, 0, &plan).unwrap().0;
        assert_eq!(sorted(rows), [row(19), row(20), row(21)], "{cursor}");
    }
    let source = start(Role::Source, &config).unwrap();
    assert!(driver::open(&source, &[id("t")], Some("none"), ReadMode::Table).is_err());
}

#[derive(Clone)]
struct Whole;

/// For tests that hand over what is in the folder of a table.
impl Format for Whole {
    fn extension(&self) -> &'static str {
        "parquet"
    }
    fn encode(&self, _: &TableDef, _: &[Row]) -> Result<Vec<u8>> {
        unreachable!("tables are not made of single files")
    }
    fn read(&self, table: &TableDef, files: &[PathBuf]) -> Result<Vec<Row>> {
        read(files[0].parent().unwrap(), table)
    }
    fn corrupt(&self, _: &TableDef) -> Result<Vec<u8>> {
        unreachable!("tables are not made of single files")
    }
}

#[test]
fn a_replace_in_chunks_goes_on_after_a_crash() {
    files::a_replace_goes_on_after_a_crash(PROGRAM, &Whole, &[("out", json!({}))]);
}

#[test]
fn saved_rows_are_found_again() {
    let dir = tempdir().unwrap();
    let data = dir.path().join("data");
    driver::load(
        start(Role::Sink, &json!({"path": dir.path()})).unwrap(),
        "r",
        Append,
        &TableDef { name: "data".into(), ..pairs() },
        &[pair(1, "x")],
    )
    .unwrap();
    // In a folder of tables, and beside a table.
    for (path, table) in [(dir.path().join("lake"), "lake/t_errors"), (data, "t_errors")] {
        let config = json!({"path": path, "partition_by": "v"});
        let errors = driver::start(PROGRAM, Role::Errors, &config, &[]).unwrap();
        let lanes = tempdir().unwrap();
        let log = dir.path().join(table).join("_delta_log");
        let saved = || driver::start(PROGRAM, Role::Saved, &json!({"path": path}), &[]);
        files::saved_rows_are_found_again(&errors, saved, lanes.path(), &log);
    }
}

#[test]
fn settings_are_checked() {
    let dir = tempdir().unwrap();
    let path = dir.path();
    for (config, part) in [
        (json!({"path": ""}), "path"),
        (json!({"path": "-"}), "path"),
        (json!({"path": "https://example.org/t"}), "web server"),
        (json!({"path": path, "partition_by": 5}), "partition_by"),
        (json!({"path": path, "max_file_size": "x"}), "max_file_size"),
        (json!({"path": path, "compression": "x"}), "compression"),
    ] {
        refused(start(Role::Sink, &config), ErrorClass::Config, part);
    }
    let source = |config: Value| driver::discover(&start(Role::Source, &config)?);
    refused(source(json!({"path": path})), ErrorClass::Config, "no Delta tables");
    refused(source(json!({"path": path, "key": 5})), ErrorClass::Config, "key");
    Maker::new(&path.join("t"), &pairs(), false).unwrap();
    refused(source(json!({"path": path, "key": {"x": "id"}})), ErrorClass::Config, "\"x\"");
    refused(source(json!({"path": path, "key": {"t": "x"}})), ErrorClass::Config, "\"x\"");
    let found = source(json!({"path": path, "key": "x"})).unwrap();
    assert!(found[0].primary_key.is_empty());
    let found = source(json!({"path": path.join("t"), "key": ["id"]})).unwrap();
    assert_eq!((found[0].id.name.as_str(), found[0].primary_key.len()), ("t", 1));
    let source = start(Role::Source, &json!({"path": path})).unwrap();
    let wrong = driver::open(&source, &[id("other")], None, ReadMode::Table);
    refused(wrong, ErrorClass::Config, "no table \"other\"");
    // A table is for one stream.
    let one = json!({"path": path.join("t")});
    let load = |name: &str| {
        let table = TableDef { name: name.into(), ..pairs() };
        driver::load(start(Role::Sink, &one).unwrap(), name, Append, &table, &[pair(1, "x")])
    };
    load("t").unwrap();
    refused(load("u"), ErrorClass::Config, "path to a folder");
}

#[test]
fn types_that_nobody_can_load_are_refused() {
    let lake = Lake::new(json!({}));
    let mut maker = Maker::new(&lake.table(), &pairs(), false).unwrap();
    alter(&mut maker, |_, fields| fields[1]["type"] = "void".into());
    let failed = lake.read(json!(null)).err().unwrap();
    assert!(matches!(failed.class, ErrorClass::Schema | ErrorClass::Fatal), "{failed}");
    let lake = Lake::new(json!({}));
    let huge = TableDef::new("t", &[("n", T::Decimal { precision: 38, scale: -1 })], &[]);
    refused(lake.load(Append, &huge, &[vec![Cell::decimal(1)]]), ErrorClass::Schema, "as text");
}

/// All paths of a table are names in it, whatever they look like.
#[test]
fn files_keep_to_their_folder() {
    let lake = Lake::new(json!({"partition_by": "v"}));
    lake.load(Append, &pairs(), &[pair(1, "../../x"), pair(2, "a%2Fb")]).unwrap();
    for path in now(&lake.table()).files.keys() {
        assert!(lake.table().join(unescape(path)).exists(), "{path}");
        assert_eq!(Path::new(&unescape(path)).components().count(), 2);
    }
    assert_eq!(lake.rows(&pairs()), [pair(1, "../../x"), pair(2, "a%2Fb")]);
}
