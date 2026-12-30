//! What the conformance suite cannot know about Iceberg and its other programs.

mod common;

use common::{catalog, current, serve, Call, Kind, Maker, Place, ID, PROGRAM};
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::buffer::OffsetBuffer;
use elver_sdk::arrow::datatypes::{DataType, Field as ArrowField, Schema as ArrowSchema};
use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, spec, stream as id, Got, Loader};
use elver_testkit::files;
use serde_json::{json, Value};
use std::ops::Range;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;
use tempfile::{tempdir, TempDir};
use ColumnType as T;
use WriteMode::{Append, Merge, Replace};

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

fn many(ids: Range<i64>, v: &str) -> Vec<Row> {
    ids.map(|i| pair(i, v)).collect()
}

/// A place for tables, and settings to load them with.
struct Lake {
    place: Place,
    config: Value,
    /// Where the loads go: `out`, or `in` to share tables with another program.
    part: &'static str,
    runs: AtomicU32,
    dir: TempDir,
}

impl Lake {
    /// `None` if there is no catalog to test with.
    fn new(part: &'static str, settings: Value) -> Option<Self> {
        let dir = tempdir().unwrap();
        let place = Place::new(&catalog()?, dir.path(), None);
        let mut config = place.config(part);
        for (name, value) in settings.as_object().unwrap() {
            config[name] = value.clone();
        }
        Some(Self { place, config, part, runs: 0.into(), dir })
    }

    fn sink(&self) -> Client {
        start(Role::Sink, &self.config).unwrap()
    }

    fn load(&self, mode: WriteMode, table: &TableDef, rows: &[Row]) -> Result<()> {
        let run = format!("run {}", self.runs.fetch_add(1, SeqCst));
        driver::load(self.sink(), &run, mode, table, rows)
    }

    fn rows(&self, table: &TableDef) -> Vec<Row> {
        sorted(self.place.read(self.part, table).unwrap().unwrap())
    }

    fn source(&self, more: Value) -> Result<Client> {
        let mut config = self.place.config(self.part);
        for (name, value) in more.as_object().unwrap() {
            config[name] = value.clone();
        }
        start(Role::Source, &config)
    }

    /// What Elver reads.
    fn read(&self, more: Value) -> Result<Got> {
        driver::read_table(&self.source(more)?, "t", 3, 0)
    }

    fn resume(&self, position: &Option<Value>, most: Option<u64>) -> Result<Got> {
        driver::resume(&self.source(json!({}))?, "t", position.clone(), most, false)
    }

    fn meta(&self) -> Value {
        self.place.table(self.part, "t").unwrap()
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

#[test]
fn deleted_rows_are_not_read() {
    for (version, kinds) in [
        (2, vec![Kind::Positions]),
        (2, vec![Kind::Values]),
        (3, vec![Kind::Vectors]),
        (3, vec![Kind::Positions, Kind::Vectors, Kind::Values]),
    ] {
        let Some(lake) = Lake::new("in", json!({})) else { return };
        let mut maker = Maker::new(&lake.place, &pairs(), version).unwrap();
        maker.kinds = kinds.clone();
        maker.append(&many(0..10, "a")).unwrap();
        maker.append(&[many(10..20, "b"), many(3..5, "again")].concat()).unwrap();
        for i in 2..8 {
            // Rows that come with a delete stay, also if they have its key.
            maker.delete(&vec![int(i)], &[pair(i, "new"), pair(i + 100, "more")]).unwrap();
        }
        maker.delete(&vec![int(3)], &[]).unwrap();
        let got = sorted(lake.read(json!({})).unwrap().rows);
        assert_eq!(got, sorted(maker.rows()), "{kinds:?}");
        assert_eq!(got.iter().filter(|r| r[0] == int(3)).count(), 0);
        assert_eq!(got.iter().filter(|r| r[0] == int(4)).count(), 1);
    }
}

#[test]
fn a_merge_into_a_table_of_others_keeps_their_deletes() {
    let Some(lake) = Lake::new("in", json!({})) else { return };
    let mut maker = Maker::new(&lake.place, &pairs(), 2).unwrap();
    maker.append(&many(0..10, "a")).unwrap();
    for i in 0..4 {
        maker.delete(&vec![int(i)], &[]).unwrap();
    }
    lake.load(Merge, &pairs(), &many(3..6, "b")).unwrap();
    let expected = [many(3..6, "b"), many(6..10, "a")].concat();
    assert_eq!(sorted(lake.read(json!({})).unwrap().rows), expected);
    lake.load(Replace, &pairs(), &many(0..2, "c")).unwrap();
    assert_eq!(sorted(lake.read(json!({})).unwrap().rows), many(0..2, "c"));
    assert_eq!(lake.rows(&pairs()), many(0..2, "c"));
    let summary = current(&lake.meta()).unwrap()["summary"].clone();
    assert_eq!(
        (&summary["total-records"], &summary["total-delete-files"]),
        (&json!("2"), &json!("0"))
    );
}

#[test]
fn a_merge_reads_only_files_that_may_match() {
    let Some(lake) = Lake::new("out", json!({})) else { return };
    for i in 0..3 {
        lake.load(Append, &pairs(), &many(i * 10..i * 10 + 10, "old")).unwrap();
    }
    let live = lake.place.live(&lake.meta());
    let first = live.iter().find(|(_, f)| f["lower_bounds"][0]["value"][0] == 0).unwrap();
    let path = first.1["file_path"].as_str().unwrap().to_string();
    let content = lake.place.get(&path);
    // It would fail if it looked.
    lake.place.put(&path, b"broken").unwrap();
    lake.load(Merge, &pairs(), &many(15..25, "new")).unwrap();
    lake.place.put(&path, &content).unwrap();
    let expected = [many(0..15, "old"), many(15..25, "new"), many(25..30, "old")].concat();
    assert_eq!(lake.rows(&pairs()), expected);
    assert_eq!(sorted(lake.read(json!({})).unwrap().rows), expected);
}

/// The catalog, whose answer to the first commit is lost. With `never`, so is the commit. With
/// `dead`, nothing answers after it.
fn forgetful(server: String, never: bool, dead: bool) -> (String, Arc<AtomicU32>) {
    let seen = Arc::new(AtomicU32::new(0));
    let count = seen.clone();
    let address = serve(move |call: Call| {
        let commit = call.method == "POST" && call.path.contains("/tables/");
        let lost = commit && count.fetch_add(1, SeqCst) == 0;
        if dead && !lost && count.load(SeqCst) > 0 {
            return None;
        }
        if lost && never {
            return None;
        }
        let answer = call.send(&server);
        (!lost).then_some(answer)
    });
    (address, seen)
}

#[test]
fn a_commit_whose_answer_is_lost_happens_once() {
    for mode in [Append, Merge, Replace] {
        let Some(mut lake) = Lake::new("out", json!({})) else { return };
        for run in 0..3 {
            // The first makes the table.
            let (server, seen) = forgetful(lake.place.server.clone(), false, false);
            lake.config["catalog"] = server.into();
            lake.load(mode, &pairs(), &many(run * 5..run * 5 + 10, &format!("{run}"))).unwrap();
            assert!(seen.load(SeqCst) > 0);
        }
        let load = |run: i64, ids| many(ids, &run.to_string());
        let expected = match mode {
            Append => [load(0, 0..10), load(1, 5..15), load(2, 10..20)].concat(),
            Merge => [load(0, 0..5), load(1, 5..10), load(2, 10..20)].concat(),
            Replace => load(2, 10..20),
        };
        assert_eq!(lake.rows(&pairs()), sorted(expected), "{mode:?}");
        assert_eq!(lake.meta()["snapshots"].as_array().unwrap().len(), 3);
    }
}

#[test]
fn a_sink_that_dies_around_a_commit_loads_once() {
    for (never, there) in [(false, true), (true, false)] {
        let Some(mut lake) = Lake::new("out", json!({})) else { return };
        lake.load(Merge, &pairs(), &many(0..5, "old")).unwrap();
        let real = lake.config["catalog"].take();
        let (server, seen) = forgetful(lake.place.server.clone(), never, true);
        lake.config["catalog"] = server.into();
        let (loader, status) = Loader::lock(lake.sink(), "t", "dies").unwrap();
        loader.prepare(&pairs(), Merge, &status).unwrap();
        loader.write(&pairs(), 0, &many(3..8, "new")).unwrap();
        let waiting = loader.send_commit(0, true, 5).unwrap();
        while seen.load(SeqCst) == 0 {
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis(100));
        loader.client.kill();
        assert!(waiting.wait().is_err());
        lake.config["catalog"] = real;
        let (loader, status) = Loader::lock(lake.sink(), "t", "dies").unwrap();
        assert_eq!(status.last_commit.as_ref().is_some_and(|c| c.run_id == "dies"), there);
        if !there {
            assert_eq!(lake.rows(&pairs()), many(0..5, "old"));
            loader.prepare(&pairs(), Merge, &status).unwrap();
            loader.write(&pairs(), 0, &many(3..8, "new")).unwrap();
            loader.commit(0, true, 5).unwrap();
        }
        let expected = [many(0..3, "old"), many(3..8, "new")].concat();
        assert_eq!(lake.rows(&pairs()), expected);
    }
}

#[test]
fn faster_writers_are_waited_for() {
    let Some(lake) = Lake::new("in", json!({})) else { return };
    let mut maker = Maker::new(&lake.place, &pairs(), 2).unwrap();
    lake.load(Merge, &pairs(), &many(0..10, "old")).unwrap();
    let others = 40;
    std::thread::scope(|s| {
        s.spawn(|| {
            for _ in 0..others {
                // Its key is one that no load of ours has.
                maker.append(&[pair(1, "other")]).unwrap();
            }
        });
        for i in 0..6 {
            lake.load(Merge, &pairs(), &many(5..15, &format!("run {i}"))).unwrap();
        }
    });
    let expected = [many(0..5, "old"), vec![pair(1, "other"); others], many(5..15, "run 5")];
    assert_eq!(lake.rows(&pairs()), sorted(expected.concat()));
}

#[test]
fn a_merge_sees_rows_that_came_meanwhile() {
    let Some(lake) = Lake::new("in", json!({})) else { return };
    let mut maker = Maker::new(&lake.place, &pairs(), 2).unwrap();
    maker.append(&many(0..3, "old")).unwrap();
    let (loader, status) = Loader::lock(lake.sink(), "t", "late").unwrap();
    loader.prepare(&pairs(), Merge, &status).unwrap();
    loader.write(&pairs(), 0, &[pair(2, "ours"), pair(5, "ours")]).unwrap();
    maker.append(&[pair(5, "theirs")]).unwrap();
    loader.commit(0, true, 2).unwrap();
    assert_eq!(
        lake.rows(&pairs()),
        [many(0..2, "old"), vec![pair(2, "ours"), pair(5, "ours")]].concat()
    );
}

/// The columns of a table with one more.
fn with_column(meta: &Value, name: &str, ty: &str) -> Value {
    let mut schema = meta["schemas"].as_array().unwrap().last().unwrap().clone();
    let last = meta["last-column-id"].as_i64().unwrap() + 1;
    schema["schema-id"] = (schema["schema-id"].as_i64().unwrap() + 1).into();
    let new = json!({"id": last, "name": name, "required": false, "type": ty});
    schema["fields"].as_array_mut().unwrap().push(new);
    json!([{"action": "add-schema", "schema": schema, "last-column-id": last},
           {"action": "set-current-schema", "schema-id": -1}])
}

#[test]
fn a_table_that_changed_meanwhile_is_loaded_again() {
    let Some(lake) = Lake::new("in", json!({})) else { return };
    let maker = Maker::new(&lake.place, &pairs(), 2).unwrap();
    let (loader, status) = Loader::lock(lake.sink(), "t", "late").unwrap();
    loader.prepare(&pairs(), Append, &status).unwrap();
    loader.write(&pairs(), 0, &[pair(1, "late")]).unwrap();
    maker.update(with_column(&lake.meta(), "new", "string")).unwrap();
    refused(loader.commit(0, true, 1), ErrorClass::Transient, "load it again");
    loader.client.call(Request::Abort).unwrap();
    // What was written is gone too.
    let left = files::below(lake.dir.path());
    assert!(!left.iter().any(|f| f.ends_with(".parquet")), "{left:?}");
    let columns = [("id", T::Int64), ("v", T::Text), ("new", T::Text), ("a b", T::Json)];
    let more = TableDef::new("t", &columns, &["id"]);
    let row = [vec![int(1), t("x"), t("y"), t("{}")]];
    lake.load(Append, &more, &row).unwrap();
    assert_eq!(lake.rows(&more), row);
    let ids: Vec<_> = lake.meta()["schemas"].as_array().unwrap().last().unwrap()["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["id"].clone())
        .collect();
    assert_eq!(ids, [1, 2, 3, 4]);
    // JSON comes back as what it was.
    let got = lake.read(json!({})).unwrap();
    assert_eq!(got.schema.fields[3].ty, T::Json);
}

#[test]
fn a_newer_run_ends_an_older_one() {
    let Some(lake) = Lake::new("out", json!({})) else { return };
    lake.load(Append, &pairs(), &[pair(0, "old")]).unwrap();
    let (loader, status) = Loader::lock(lake.sink(), "t", "slow").unwrap();
    loader.prepare(&pairs(), Append, &status).unwrap();
    loader.write(&pairs(), 0, &[pair(1, "slow")]).unwrap();
    // As if the lock was lost.
    let folder = lake.dir.path().join("out/t/.elver");
    std::fs::rename(folder, lake.dir.path().join("away")).unwrap();
    lake.load(Append, &pairs(), &[pair(2, "newer")]).unwrap();
    refused(loader.commit(0, true, 1), ErrorClass::Transient, "another run");
    assert_eq!(lake.rows(&pairs()), [pair(0, "old"), pair(2, "newer")]);
}

#[test]
fn columns_become_wider() {
    let decimal = |precision| T::Decimal { precision, scale: 2 };
    let table = |types: [T; 4]| {
        let [a, b, c, d] = types;
        TableDef::new("t", &[("id", a), ("n", b), ("d", c), ("f", d)], &["id"])
    };
    let old = table([T::Int32, T::Int16, decimal(9), T::Float32]);
    let new = table([T::Int64, T::Int64, decimal(20), T::Float64]);
    let row = |id, n, d, f| vec![int(id), int(n), Cell::decimal(d), Cell::float(f)];
    let big = 1 << 40;
    for mode in [Append, Merge] {
        let Some(lake) = Lake::new("out", json!({})) else { return };
        lake.load(mode, &old, &[row(1, 1, 1, 0.5), row(2, 2, 2, 1.5)]).unwrap();
        let more = [row(2, big, 1 << 50, 0.1), row(big, 3, 3, 0.2)];
        lake.load(mode, &new, &more).unwrap();
        let mut expected = vec![row(1, 1, 1, 0.5)];
        if mode == Append {
            expected.push(row(2, 2, 2, 1.5));
        }
        expected.extend(more);
        assert_eq!(lake.rows(&new), sorted(expected.clone()));
        assert_eq!(sorted(lake.read(json!({"key": "id"})).unwrap().rows), sorted(expected.clone()));
        // Narrower ones fit.
        lake.load(mode, &old, &[row(7, 7, 7, 7.5)]).unwrap();
        expected.push(row(7, 7, 7, 7.5));
        assert_eq!(lake.rows(&new), sorted(expected));
        let wrong = table([T::Int64, T::Text, decimal(20), T::Float64]);
        let text = vec![int(1), t("x"), Cell::decimal(1), Cell::float(0.5)];
        refused(lake.load(mode, &wrong, &[text]), ErrorClass::Schema, "Text does not fit Int64");
    }
}

#[test]
fn columns_come_and_may_be_missing() {
    let Some(lake) = Lake::new("in", json!({})) else { return };
    let mut table = pairs();
    table.schema.fields[1].nullable = false;
    let mut maker = Maker::new(&lake.place, &table, 2).unwrap();
    maker.append(&[pair(1, "a")]).unwrap();
    let less = TableDef::new("t", &[("id", T::Int64), ("w", T::Text)], &["id"]);
    lake.load(Append, &less, &[pair(2, "b")]).unwrap();
    let columns = [("id", T::Int64), ("v", T::Text), ("w", T::Text)];
    let both = TableDef::new("t", &columns, &["id"]);
    let expected = [vec![int(1), t("a"), Cell::Null], vec![int(2), Cell::Null, t("b")]];
    assert_eq!(lake.rows(&both), expected);
    let got = lake.read(json!({})).unwrap();
    assert_eq!(sorted(got.rows), expected);
    assert!(got.schema.fields[1].nullable);
}

#[test]
fn files_of_older_columns_are_read() {
    let Some(lake) = Lake::new("in", json!({})) else { return };
    let mut maker = Maker::new(&lake.place, &pairs(), 2).unwrap();
    maker.append(&many(0..3, "a")).unwrap();
    // Another name, and a column that comes and goes.
    let schema = json!({"type": "struct", "schema-id": 1, "identifier-field-ids": [], "fields": [
        {"id": 2, "name": "text", "required": false, "type": "string"},
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 4, "name": "v", "required": false, "type": "int"},
        {"id": 5, "name": "deep", "required": false, "type": {"type": "struct", "fields": [
            {"id": 6, "name": "x", "required": false, "type": "int"}]}}]});
    let updates = json!([{"action": "add-schema", "schema": schema, "last-column-id": 6},
                         {"action": "set-current-schema", "schema-id": -1}]);
    maker.update(updates).unwrap();
    // A delete by a column that has another name now.
    maker.kinds = vec![Kind::Values];
    maker.delete(&vec![int(1)], &[]).unwrap();
    let got = lake.read(json!({})).unwrap();
    let row = |i| vec![t("a"), int(i), Cell::Null, Cell::Null];
    assert_eq!(sorted(got.rows), [row(0), row(2)]);
    assert_eq!(got.schema.fields[3].ty, T::Json);
}

#[test]
fn columns_within_others_are_found_by_id() {
    let Some(lake) = Lake::new("in", json!({})) else { return };
    let mut maker = Maker::new(&lake.place, &pairs(), 3).unwrap();
    // As the file has them: a list of structs, and a map.
    let field = |name: &str, ty, id: i32| {
        let id = std::collections::HashMap::from([(ID.to_string(), id.to_string())]);
        Arc::new(ArrowField::new(name, ty, true).with_metadata(id))
    };
    let (x, y) = (field("x", DataType::Int32, 7), field("y", DataType::Utf8, 8));
    let ints = |v: Vec<i32>| Arc::new(Int32Array::from(v)) as ArrayRef;
    let texts = |v: Vec<&str>| Arc::new(StringArray::from(v)) as ArrayRef;
    let pairs = [(x, ints(vec![1, 2, 3])), (y, texts(vec!["a", "b", "c"]))];
    let structs = StructArray::from(pairs.to_vec());
    let element = field("element", structs.data_type().clone(), 6);
    let ends = OffsetBuffer::new(vec![0, 2, 3].into());
    let list = ListArray::new(element, ends.clone(), Arc::new(structs), None);
    let key = Arc::new(ArrowField::clone(&field("key", DataType::Utf8, 10)).with_nullable(false));
    let value = field("value", DataType::Int32, 11);
    let entries =
        StructArray::from(vec![(key, texts(vec!["k", "l", "m"])), (value, ints(vec![7, 8, 9]))]);
    let inner = Arc::new(ArrowField::new("entries", entries.data_type().clone(), false));
    let map = MapArray::new(inner, ends, entries, None, false);
    let schema = ArrowSchema::new(vec![
        field("id", DataType::Int64, 1),
        field("list", list.data_type().clone(), 5),
        field("map", map.data_type().clone(), 9),
    ]);
    let ids = Arc::new(Int64Array::from(vec![1, 2]));
    maker.append_file(schema, vec![ids, Arc::new(list), Arc::new(map)]).unwrap();
    // As the table has them now: wider, renamed, in another order, and with one more.
    let with = |default: Value| {
        let mut new = json!({"id": 12, "name": "z", "required": false, "type": "string"});
        if !default.is_null() {
            new["initial-default"] = default;
        }
        let element = json!({"type": "struct", "fields": [
            {"id": 8, "name": "why", "required": false, "type": "string"}, new,
            {"id": 7, "name": "x", "required": false, "type": "long"}]});
        let fields = json!([
            {"id": 1, "name": "id", "required": false, "type": "long"},
            {"id": 5, "name": "l", "required": false, "type": {"type": "list", "element-id": 6,
                "element": element, "element-required": false}},
            {"id": 9, "name": "m", "required": false, "type": {"type": "map", "key-id": 10,
                "key": "string", "value-id": 11, "value": "long", "value-required": false}}]);
        let schema = json!({"type": "struct", "schema-id": 1, "fields": fields});
        json!([{"action": "add-schema", "schema": schema, "last-column-id": 12},
               {"action": "set-current-schema", "schema-id": -1}])
    };
    maker.update(with(Value::Null)).unwrap();
    let json = |cell: &Cell| -> Value {
        let Cell::Text(text) = cell else { panic!("{cell:?}") };
        serde_json::from_str(text).unwrap()
    };
    let rows = sorted(lake.read(json!({})).unwrap().rows);
    let one = |x: i64, why: &str| json!({"why": why, "z": null, "x": x});
    let got: Vec<_> = rows.iter().map(|r| (json(&r[1]), json(&r[2]))).collect();
    let expected = [
        (json!([one(1, "a"), one(2, "b")]), json!({"k": 7, "l": 8})),
        (json!([one(3, "c")]), json!({"m": 9})),
    ];
    assert_eq!(got, expected);
    // Rows without it would have the default.
    maker.update(with("d".into())).unwrap();
    refused(lake.read(json!({})), ErrorClass::Config, "\"z\" has a default");
}

/// JSON has no such number, and a null in its place would be another value.
#[test]
fn a_nested_value_that_json_cannot_have_is_refused() {
    let Some(lake) = Lake::new("in", json!({})) else { return };
    let mut maker = Maker::new(&lake.place, &pairs(), 2).unwrap();
    let field = |name: &str, ty, id: i32| {
        let id = std::collections::HashMap::from([(ID.to_string(), id.to_string())]);
        Arc::new(ArrowField::new(name, ty, true).with_metadata(id))
    };
    let element = field("element", DataType::Float64, 6);
    let numbers = Arc::new(Float64Array::from(vec![1.5, f64::NAN]));
    let list = ListArray::new(element, OffsetBuffer::new(vec![0, 2].into()), numbers, None);
    let schema = ArrowSchema::new(vec![
        field("id", DataType::Int64, 1),
        field("list", list.data_type().clone(), 5),
    ]);
    maker.append_file(schema, vec![Arc::new(Int64Array::from(vec![1])), Arc::new(list)]).unwrap();
    let fields = json!([
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 5, "name": "l", "required": false, "type": {"type": "list", "element-id": 6,
            "element": "double", "element-required": false}}]);
    let schema = json!({"type": "struct", "schema-id": 1, "fields": fields});
    let updates = json!([{"action": "add-schema", "schema": schema, "last-column-id": 6},
                         {"action": "set-current-schema", "schema-id": -1}]);
    maker.update(updates).unwrap();
    refused(lake.read(json!({})), ErrorClass::BadData, "column \"l\"");
}

#[test]
fn files_without_ids_need_the_names_of_the_table() {
    let Some(lake) = Lake::new("in", json!({})) else { return };
    let mut maker = Maker::new(&lake.place, &pairs(), 2).unwrap();
    maker.ids = false;
    maker.append(&many(0..3, "a")).unwrap();
    refused(lake.read(json!({})), ErrorClass::Config, "schema.name-mapping.default");
    let names = json!([{"field-id": 1, "names": ["id", "c0"]}, {"field-id": 2, "names": ["c1"]}]);
    let updates = json!({"schema.name-mapping.default": names.to_string()});
    maker.update(json!([{"action": "set-properties", "updates": updates}])).unwrap();
    assert_eq!(lake.read(json!({})).unwrap().rows, many(0..3, "a"));
}

#[test]
fn rows_go_into_partitions_and_come_back() {
    let time = T::Timestamp { utc: true };
    let columns = [("id", T::Int64), ("at", time), ("v", T::Text)];
    let table = TableDef::new("t", &columns, &["id"]);
    const DAY: i64 = 86_400_000_000;
    let row = |i: i64, day: i64, v: &str| vec![int(i), int(day * DAY + i), t(v)];
    let rows = [row(1, 0, "abc"), row(2, 40, "abd"), row(3, 400, "x"), row(4, -1, "abc")];
    let null = vec![int(5), Cell::Null, Cell::Null];
    let rows = [rows.to_vec(), vec![null]].concat();
    for (by, name, values) in [
        ("v", "v", json!(["abc", "abc", "abd", "x", null])),
        ("year(at)", "at_year", json!([-1, 0, 0, 1, null])),
        ("month(at)", "at_month", json!([-1, 0, 1, 13, null])),
        ("day(at)", "at_day", json!([-1, 0, 40, 400, null])),
        ("hour(at)", "at_hour", json!([-24, 0, 960, 9600, null])),
        ("truncate(2, v)", "v_trunc", json!(["ab", "ab", "ab", "x", null])),
    ] {
        let Some(lake) = Lake::new("out", json!({"partition_by": by})) else { return };
        lake.load(Merge, &table, &rows).unwrap();
        let spec = lake.meta()["partition-specs"][0]["fields"][0].clone();
        assert_eq!((&spec["name"], &spec["field-id"]), (&json!(name), &json!(1000)));
        let live = lake.place.live(&lake.meta());
        let parts = live.iter().map(|(_, f)| {
            // A day is a date in the manifest.
            let value = f["partition"].as_object().unwrap().values().next().unwrap().clone();
            (value, f["record_count"].as_i64().unwrap())
        });
        let mut parts: Vec<_> =
            parts.flat_map(|(value, n)| vec![value.to_string(); n as usize]).collect();
        let mut values: Vec<_> = values.as_array().unwrap().iter().map(|v| v.to_string()).collect();
        parts.sort();
        values.sort();
        assert_eq!(parts, values, "{by}");
        assert_eq!(lake.rows(&table), sorted(rows.clone()));
        // A row moves to another partition, and one stays.
        lake.load(Merge, &table, &[row(1, 41, "x"), row(3, 400, "y")]).unwrap();
        let mut now = rows.clone();
        (now[0], now[2]) = (row(1, 41, "x"), row(3, 400, "y"));
        assert_eq!(lake.rows(&table), sorted(now.clone()), "{by}");
        assert_eq!(sorted(lake.read(json!({})).unwrap().rows), sorted(now));
        lake.load(Replace, &table, &rows[..2]).unwrap();
        assert_eq!(lake.rows(&table), rows[..2]);
    }
    let settings = json!({"partition_by": ["bucket(4, id)", "v"]});
    let Some(lake) = Lake::new("out", settings) else { return };
    lake.load(Append, &table, &rows).unwrap();
    let mut other = lake.config.clone();
    other["partition_by"] = "v".into();
    let load = |config: &Value| {
        driver::load(start(Role::Sink, config).unwrap(), "r", Append, &table, &rows)
    };
    refused(load(&other), ErrorClass::Config, "divided by [bucket(4, id), v]");
    other.as_object_mut().unwrap().remove("partition_by");
    load(&other).unwrap();
    assert_eq!(lake.rows(&table).len(), 10);
    let less = TableDef::new("t", &[("id", T::Int64)], &["id"]);
    refused(lake.load(Merge, &less, &[vec![int(1)]]), ErrorClass::Config, "\"v\"");
}

#[test]
fn partitions_of_new_tables_are_checked() {
    for (by, part) in [
        (json!("day(v)"), "day(v), but the column is string"),
        (json!("none"), "\"none\", which is not loaded"),
        (json!(["v", "v"]), "twice"),
    ] {
        let Some(lake) = Lake::new("out", json!({"partition_by": by})) else { return };
        refused(lake.load(Append, &pairs(), &[pair(1, "a")]), ErrorClass::Config, part);
        assert!(lake.place.table("out", "t").is_none());
    }
}

#[test]
fn added_rows_are_followed() {
    let Some(lake) = Lake::new("in", json!({})) else { return };
    let mut maker = Maker::new(&lake.place, &pairs(), 2).unwrap();
    let empty = lake.resume(&None, None).unwrap().end.position;
    maker.append(&many(0..3, "a")).unwrap();
    assert_eq!(lake.resume(&empty, None).unwrap().rows.len(), 3);
    let first = lake.resume(&None, None).unwrap();
    assert_eq!(first.rows.len(), 3);
    let at = first.end.position;
    assert!(lake.resume(&at, None).unwrap().rows.is_empty());
    maker.append(&many(3..5, "b")).unwrap();
    maker.compact().unwrap();
    maker.append(&many(5..9, "c")).unwrap();
    // Whole snapshots, until there are enough rows.
    let some = lake.resume(&at, Some(2)).unwrap();
    assert_eq!((some.rows, some.end.more), (many(3..5, "b"), true));
    let rest = lake.resume(&some.end.position, None).unwrap();
    assert_eq!((rest.rows, rest.end.more), (many(5..9, "c"), false));
    assert_eq!(lake.resume(&at, None).unwrap().rows.len(), 6);
    // What Elver appends is new as well, and what it replaces is not.
    lake.load(Append, &pairs(), &[pair(9, "d")]).unwrap();
    let own = lake.resume(&rest.end.position, None).unwrap();
    assert_eq!(own.rows, [pair(9, "d")]);
    lake.load(Merge, &pairs(), &[pair(10, "e")]).unwrap();
    let own = lake.resume(&own.end.position, None).unwrap();
    assert_eq!(own.rows, [pair(10, "e")]);

    let lost = |at: &Option<Value>, part| {
        let e = lake.resume(at, None).err().unwrap();
        assert!(e.message.contains("read in full again"), "{e}");
        refused(Err::<(), _>(e), ErrorClass::PositionLost, part);
    };
    lake.load(Merge, &pairs(), &[pair(9, "changed")]).unwrap();
    lost(&own.end.position, "changed or deleted rows");
    maker.follow();
    maker.nothing().unwrap();
    let now = lake.resume(&None, None).unwrap().end.position;
    // The snapshot before may be gone, as nothing of it is needed.
    maker.expire().unwrap();
    assert!(lake.resume(&now, None).unwrap().rows.is_empty());
    lost(&at, "expired");
    maker.nothing().unwrap();
    let later = lake.resume(&None, None).unwrap().end.position;
    let back = maker.snapshots[maker.snapshots.len() - 2];
    let back = json!([{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch",
                       "snapshot-id": back}]);
    maker.update(back).unwrap();
    lost(&later, "no longer one of the table");
    refused(lake.resume(&Some(json!(5)), None), ErrorClass::PositionLost, "this connector");
    let drop = format!("/{}/tables/t", lake.place.space("in"));
    lake.place.call("DELETE", &drop, Value::Null).unwrap();
    Maker::new(&lake.place, &pairs(), 2).unwrap();
    lost(&later, "another table");
}

#[test]
fn windows_skip_files() {
    let Some(lake) = Lake::new("out", json!({})) else { return };
    let time = T::Timestamp { utc: true };
    let columns = [("id", T::Int64), ("at", time), ("n", T::Text), ("s", T::Int32)];
    let table = TableDef::new("t", &columns, &["id"]);
    let row = |i: i64| vec![int(i), int(i * 1000), t(&format!("{i:04}")), int(i)];
    for i in 0..4 {
        let rows: Vec<_> = (i * 10..i * 10 + 10).map(row).collect();
        lake.load(Merge, &table, &rows).unwrap();
    }
    // The highest ones are deleted.
    let keep: Vec<_> = (38..40).map(|i| vec![int(i), int(1), t("0001"), int(1)]).collect();
    lake.load(Merge, &table, &keep).unwrap();
    for (cursor, max) in [
        ("id", CursorValue::Int(39)),
        ("at", CursorValue::TimestampMicros { micros: 37_000, utc: true }),
        ("n", CursorValue::Text("0037".into())),
        ("s", CursorValue::Int(37)),
    ] {
        let source = lake.source(json!({})).unwrap();
        let bounds = driver::open(&source, &[id("t")], Some(cursor), ReadMode::Table).unwrap();
        assert_eq!(bounds[0].clone().unwrap().max.unwrap(), max, "{cursor}");
        let edge = |i: i64, inclusive| {
            let value = match cursor {
                "at" => CursorValue::TimestampMicros { micros: i * 1000, utc: true },
                "n" => CursorValue::Text(format!("{i:04}")),
                _ => CursorValue::Int(i),
            };
            Some(Bound { value, inclusive })
        };
        let (lower, upper) = (edge(18, false), edge(21, true));
        let window = Window { cursor: cursor.into(), lower, upper, include_nulls: false };
        let plan = driver::plan(&source, 0, ReadSpec { window: Some(window), ..spec(1) }).unwrap();
        assert_eq!(plan.partitions[0].descriptor["pieces"].as_array().unwrap().len(), 2);
        let rows = driver::read(&source, 0, &plan).unwrap().0;
        assert_eq!(sorted(rows), [row(19), row(20), row(21)], "{cursor}");
    }
}

#[test]
fn a_replace_in_chunks_goes_on_after_a_crash() {
    let Some(lake) = Lake::new("out", json!({})) else { return };
    lake.load(Replace, &pairs(), &[pair(0, "old")]).unwrap();
    let chunk = |l: &Loader, n: u32, last| -> Result<()> {
        l.write(&pairs(), n, &[pair(n.into(), "new")])?;
        l.commit(n, last, 1)
    };
    let begin = |run| {
        let (l, status) = Loader::lock(lake.sink(), "t", run).unwrap();
        l.prepare(&pairs(), Replace, &status).unwrap();
        (l, status)
    };
    let (l, _) = begin("long");
    chunk(&l, 0, false).unwrap();
    l.write(&pairs(), 1, &[pair(99, "lost")]).unwrap();
    l.client.kill();
    drop(l);
    assert_eq!(lake.rows(&pairs()), [pair(0, "old")]);
    let (l, status) = begin("long");
    assert_eq!(status.last_commit.unwrap().chunk, 0);
    chunk(&l, 1, true).unwrap();
    drop(l);
    assert_eq!(lake.rows(&pairs()), many(0..2, "new"));
    // Another run cannot leave out the chunks before.
    let (l, _) = begin("other");
    assert!(chunk(&l, 1, true).is_err());
    assert_eq!(lake.rows(&pairs()), many(0..2, "new"));
}

#[test]
fn saved_rows_are_found_again() {
    let Some(lake) = Lake::new("out", json!({"partition_by": "v"})) else { return };
    let errors = driver::start(PROGRAM, Role::Errors, &lake.config, &[]).unwrap();
    let lanes = tempdir().unwrap();
    let saved = || driver::start(PROGRAM, Role::Saved, &lake.place.config("out"), &[]);
    let folder = lake.dir.path().join("out/t_errors/data");
    files::saved_rows_are_found_again(&errors, saved, lanes.path(), &folder);
}

#[test]
fn tables_of_other_versions() {
    let Some(lake) = Lake::new("in", json!({})) else { return };
    let mut maker = Maker::new(&lake.place, &pairs(), 3).unwrap();
    maker.append(&many(0..3, "a")).unwrap();
    lake.load(Append, &pairs(), &[pair(3, "b")]).unwrap();
    let rows = [many(0..3, "a"), vec![pair(3, "b")]].concat();
    assert_eq!(lake.rows(&pairs()), rows);
    let refuse = lake.load(Merge, &pairs(), &[pair(3, "c")]);
    refused(refuse, ErrorClass::Config, "into a table of version 2");
    assert_eq!(lake.rows(&pairs()), rows);
    lake.load(Replace, &pairs(), &[pair(4, "d")]).unwrap();
    assert_eq!(sorted(lake.read(json!({})).unwrap().rows), [pair(4, "d")]);

    let Some(lake) = Lake::new("in", json!({})) else { return };
    Maker::new(&lake.place, &pairs(), 1).unwrap();
    assert!(lake.read(json!({})).unwrap().rows.is_empty());
    let refuse = lake.load(Append, &pairs(), &[pair(1, "a")]);
    refused(refuse, ErrorClass::Config, "'format-version' = '2'");
}

#[test]
fn what_elver_cannot_read_is_refused() {
    let Some(lake) = Lake::new("in", json!({})) else { return };
    let maker = Maker::new(&lake.place, &pairs(), 3).unwrap();
    maker.update(with_column(&lake.meta(), "place", "geometry(OGC:CRS84)")).unwrap();
    refused(lake.read(json!({})), ErrorClass::Schema, "\"place\" is geometry");
    let load = lake.load(Append, &pairs(), &[pair(1, "a")]);
    refused(load, ErrorClass::Schema, "\"place\" is geometry");
    refused(
        driver::read_table(&lake.source(json!({})).unwrap(), "none", 1, 0),
        ErrorClass::Config,
        "there are t",
    );
}

#[test]
fn a_catalog_asks_for_a_login() {
    let Some(lake) = Lake::new("out", json!({})) else { return };
    let server = lake.place.server.clone();
    let given = Arc::new(AtomicU32::new(0));
    let count = given.clone();
    let guarded = serve(move |call| {
        if call.path.ends_with("/oauth/tokens") {
            let body = String::from_utf8(call.body).unwrap();
            assert!(body.contains("client_id=me") && body.contains("scope=PRINCIPAL"), "{body}");
            assert!(!call.headers.to_lowercase().contains("authorization:"));
            let ok = body.contains("client_secret=secret%26");
            let token = format!("token{}", count.fetch_add(1, SeqCst));
            let body = json!({"access_token": token, "token_type": "bearer", "expires_in": 3600});
            return Some((if ok { 200 } else { 401 }, body.to_string().into()));
        }
        // The first token ends early.
        let known = ["Bearer token1", "Bearer fixed"].iter().any(|t| call.headers.contains(t));
        if !known {
            return Some((401, br#"{"error": {"message": "who are you?"}}"#.to_vec()));
        }
        Some(call.send(&server))
    });
    let mut config = lake.place.config("out");
    config["catalog"] = guarded.into();
    let runs = AtomicU32::new(0);
    let load = |config: &Value| {
        let run = runs.fetch_add(1, SeqCst).to_string();
        driver::load(start(Role::Sink, config)?, &run, Append, &pairs(), &[pair(1, "a")])
    };
    refused(load(&config), ErrorClass::Config, "needs a login");
    let mut oauth = config.clone();
    oauth["client_id"] = "me".into();
    oauth["client_secret"] = "secret&".into();
    oauth["scope"] = "PRINCIPAL".into();
    load(&oauth).unwrap();
    assert_eq!(given.load(SeqCst), 2);
    oauth["client_secret"] = "wrong".into();
    assert!(load(&oauth).is_err());
    config["token"] = "fixed".into();
    load(&config).unwrap();
    assert_eq!(lake.rows(&pairs()), [pair(1, "a"), pair(1, "a")]);
}

#[test]
fn a_catalog_has_namespaces_within_others() {
    let Some(lake) = Lake::new("out", json!({})) else { return };
    let inner = format!("{}.deep.er", lake.place.space);
    let mut config = lake.config.clone();
    config["namespace"] = inner.clone().into();
    let sink = start(Role::Sink, &config).unwrap();
    // It is made if it is missing.
    driver::load(sink, "r", Append, &pairs(), &[pair(1, "a")]).unwrap();
    let got = driver::read_table(&start(Role::Source, &config).unwrap(), "t", 1, 0).unwrap();
    assert_eq!(got.rows, [pair(1, "a")]);
    config.as_object_mut().unwrap().remove("namespace");
    // Other tests have tables there that are refused.
    let (server, own) = (lake.place.server.clone(), json!({"namespaces": [[lake.place.space]]}));
    let alone = serve(move |call| match call.path.split('?').next() {
        Some("/v1/namespaces") if !call.path.contains("parent") => {
            Some((200, own.to_string().into()))
        }
        _ => Some(call.send(&server)),
    });
    config["catalog"] = alone.into();
    let found = driver::discover(&start(Role::Source, &config).unwrap()).unwrap();
    let stream = found.iter().find(|s| s.id.namespace.as_deref() == Some(&inner)).unwrap();
    assert_eq!((stream.id.name.as_str(), stream.est_rows), ("t", Some(1)));
}
