//! GeoJSON as a format of the JSON connector: features are rows, properties are columns, and
//! the geometry is a `json` column holding the geometry object as written.

use elver_sdk::protocol::{client::Client, *};
use elver_testkit::data::{Cell, Row, TableDef};
use elver_testkit::driver::{self, Got};
use elver_testkit::files::{content, visible};
use serde_json::{json, Value};
use std::fs;
use tempfile::tempdir;
use ColumnType as T;

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-json");

fn start(role: Role, config: Value) -> Result<Client> {
    driver::start(PROGRAM, role, &config, &[])
}

fn with(mut config: Value, more: Value) -> Value {
    config.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
    config
}

/// One file, read with these settings on top of its path.
fn parse(name: &str, text: &str, settings: Value) -> Result<Got> {
    let dir = tempdir()?;
    fs::write(dir.path().join(name), text)?;
    let stream = name.split('.').next().unwrap();
    let config = with(json!({ "path": dir.path().join(name) }), settings);
    driver::read_table(&start(Role::Source, config)?, stream, 1, 0)
}

fn names(got: &Got) -> Vec<&str> {
    got.schema.fields.iter().map(|f| f.name.as_str()).collect()
}

fn column<'a>(got: &'a Got, name: &str) -> Vec<&'a Cell> {
    let at = got.schema.fields.iter().position(|f| f.name == name).unwrap();
    got.rows.iter().map(|r| &r[at]).collect()
}

fn t(v: &str) -> Cell {
    Cell::text(v)
}
use Cell::Null;

const COLLECTION: &str = r#"{"type":"FeatureCollection","features":[
 {"type":"Feature","id":1,"geometry":{"type":"Point","coordinates":[1.50,-2]},
  "properties":{"name":"a","n":1,"nested":{"x":[1,2]}}},
 {"type":"Feature","id":"two","geometry":null,"properties":{"name":"b","extra":true}},
 {"type":"Feature","properties":null,"geometry":{"type":"GeometryCollection","geometries":[
   {"type":"LineString","coordinates":[[0,0],[1,1]]}]},"foreign":"left out"}
]}"#;

#[test]
fn a_collection_is_rows_of_properties_geometry_and_id() {
    // By name alone, and by setting on a .json file.
    for (name, settings) in [("t.geojson", json!({})), ("t.json", json!({ "format": "geojson" }))] {
        let got = parse(name, COLLECTION, settings).unwrap();
        assert_eq!(names(&got), ["name", "n", "nested", "geometry", "id", "extra"], "{name}");
        let ty = |n: &str| got.schema.fields.iter().find(|f| f.name == n).unwrap().ty.clone();
        assert_eq!(ty("geometry"), T::Json);
        assert_eq!(ty("id"), T::Json, "a number and text ids together are json");
        assert_eq!(column(&got, "name"), [&t("a"), &t("b"), &Null]);
        assert_eq!(column(&got, "n"), [&Cell::Int(1), &Null, &Null]);
        // Coordinates keep every digit they were written with.
        assert_eq!(column(&got, "geometry")[0], &t(r#"{"type":"Point","coordinates":[1.50,-2]}"#));
        assert_eq!(column(&got, "geometry")[1], &Null);
        assert_eq!(column(&got, "id"), [&t("1"), &t("\"two\""), &Null]);
    }
    // And a .geojson file can still be read as plain JSON records.
    let one_line = COLLECTION.replace('\n', " ");
    let got = parse("t.geojson", &one_line, json!({ "format": "json" })).unwrap();
    assert_eq!(names(&got), ["type", "features"]);
}

#[test]
fn one_feature_or_geometry_is_one_row() {
    let feature = r#"{"geometry":{"type":"Point","coordinates":[0,0]},
        "properties":{"name":"a"},"type":"Feature","id":7}"#;
    let got = parse("t.geojson", feature, json!({})).unwrap();
    assert_eq!(names(&got), ["name", "geometry", "id"]);
    assert_eq!(got.rows.len(), 1);

    let geometry = r#"{"type":"Point","coordinates":[0,0],"bbox":[0,0,0,0]}"#;
    let got = parse("t.geojson", geometry, json!({})).unwrap();
    assert_eq!(names(&got), ["geometry"]);
    assert_eq!(column(&got, "geometry"), [&t(geometry)]);

    // Documents after each other, as records in a list may be.
    let two = format!("{feature}\n{geometry}\n");
    let got = parse("t.geojson", &two, json!({})).unwrap();
    assert_eq!(got.rows.len(), 2);
    assert_eq!(column(&got, "name"), [&t("a"), &Null]);

    // An empty collection has no columns, like an empty JSON file.
    let empty = parse("t.geojson", r#"{"type":"FeatureCollection","features":[]}"#, json!({}));
    assert!(empty.unwrap_err().message.contains("no columns"));
}

#[test]
fn the_geometry_column_can_be_named() {
    let text = r#"{"type":"FeatureCollection","features":[
      {"type":"Feature","geometry":{"type":"Point","coordinates":[0,0]},
       "properties":{"geometry":"a place"}}]}"#;
    // A property of the same name has nowhere to go.
    let e = parse("t.geojson", text, json!({})).unwrap_err();
    assert!(e.message.contains("set geometry to another column name"), "{e}");
    let got = parse("t.geojson", text, json!({ "geometry": "geom" })).unwrap();
    assert_eq!(names(&got), ["geometry", "geom"]);
    assert_eq!(column(&got, "geometry"), [&t("a place")]);
}

#[test]
fn bad_features_are_bad_rows_and_bad_documents_fail() {
    let collection =
        |feature: &str| format!(r#"{{"type":"FeatureCollection","features":[{feature}]}}"#);
    for (feature, why) in [
        ("7", "not an object"),
        (r#"{"geometry":null,"properties":{}}"#, "no \"type\""),
        (r#"{"type":"feature","geometry":null,"properties":{}}"#, "\"Feature\""),
        (
            r#"{"type":"Feature","geometry":{"type":"Circle","coordinates":[]},"properties":{}}"#,
            "not a GeoJSON geometry type",
        ),
        (
            r#"{"type":"Feature","geometry":{"type":"Point","coordinates":[0]},"properties":{}}"#,
            "at least two numbers",
        ),
        (r#"{"type":"Feature","geometry":[0,0],"properties":{}}"#, "object or null"),
        (r#"{"type":"Feature","geometry":null,"properties":[]}"#, "object or null"),
        (r#"{"type":"Feature","geometry":null,"properties":{},"id":true}"#, "text or a number"),
        (r#"{"type":"Feature","geometry":null,"properties":{"id":1},"id":2}"#, "also called"),
        (r#"{"type":"Feature","geometry":null,"geometry":null,"properties":{}}"#, "twice"),
    ] {
        let e = parse("t.geojson", &collection(feature), json!({})).unwrap_err();
        assert!(e.message.contains(why), "{feature}: {e}");
    }
    for (text, why) in [
        ("[]", "not a GeoJSON object"),
        (r#"{"type":"FeatureCollection"}"#, "no \"features\""),
        (r#"{"type":"FeatureCollection","features":{}}"#, "not a list"),
        (r#"{"features":[]}"#, "FeatureCollection"),
        (r#"{"type":"Topology","objects":{}}"#, "not a GeoJSON object"),
        (r#"{"type":"FeatureCollection","features":[{"type":"Feature","#, "ends inside a value"),
    ] {
        let e = parse("t.geojson", text, json!({})).unwrap_err();
        assert!(e.message.contains(why), "{text}: {e}");
    }
    // records and GeoJSON together are refused, by setting and by name.
    let e = parse("t.geojson", COLLECTION, json!({ "records": "features" })).unwrap_err();
    assert!(e.message.contains("records"), "{e}");
}

fn load(config: &Value, table: &TableDef, rows: &[Row]) -> Result<()> {
    driver::load(start(Role::Sink, config.clone())?, "a", WriteMode::Replace, table, rows)
}

#[test]
fn rows_write_a_collection_that_reads_back() {
    let dir = tempdir().unwrap();
    let table = TableDef::new(
        "t",
        &[("id", T::Int64), ("name", T::Text), ("geometry", T::Json), ("nested", T::Json)],
        &[],
    );
    let rows = [
        vec![
            Cell::Int(1),
            t("a"),
            t(r#"{"type":"Point","coordinates":[1.50,-2]}"#),
            t(r#"{"x":[1,2]}"#),
        ],
        vec![Cell::Int(2), t("b"), Null, Null],
        vec![Null, Null, t("null"), t("null")],
    ];
    let config = json!({ "path": dir.path(), "format": "geojson" });
    load(&config, &table, &rows).unwrap();
    let files = visible(&dir.path().join("t")).unwrap();
    assert_eq!(files.len(), 1);
    assert!(files[0].to_str().unwrap().ends_with(".geojson"), "{files:?}");
    let written = content(&files[0]).unwrap();
    let value: Value = serde_json::from_str(&written).unwrap();
    assert_eq!(value["type"], "FeatureCollection");
    assert_eq!(value["features"][0]["id"], 1);
    assert_eq!(value["features"][0]["geometry"]["coordinates"][0], 1.5);
    assert_eq!(value["features"][1]["geometry"], Value::Null);
    assert!(value["features"][2].get("id").is_none());

    // Read back: the same rows, with the json null of the third geometry a null geometry.
    let source = json!({ "path": dir.path() });
    let got = driver::read_table(&start(Role::Source, source).unwrap(), "t", 1, 0).unwrap();
    assert_eq!(names(&got), ["name", "nested", "geometry", "id"]);
    assert_eq!(column(&got, "name"), [&t("a"), &t("b"), &Null]);
    assert_eq!(
        column(&got, "geometry"),
        [&t(r#"{"type":"Point","coordinates":[1.50,-2]}"#), &Null, &Null]
    );
    assert_eq!(column(&got, "id"), [&Cell::Int(1), &Cell::Int(2), &Null]);
}

#[test]
fn writing_without_a_geometry_or_with_a_bad_one() {
    let dir = tempdir().unwrap();
    // No geometry column: every feature has none. No id column either.
    let table = TableDef::new("t", &[("name", T::Text)], &[]);
    let config = json!({ "path": dir.path().join("out.geojson"), "format": "geojson" });
    load(&config, &table, &[vec![t("a")]]).unwrap();
    let written = fs::read_to_string(dir.path().join("out.geojson")).unwrap();
    assert!(written.contains(r#""geometry":null,"properties":{"name":"a"}"#), "{written}");

    // An empty load is an empty collection.
    load(&config, &table, &[]).unwrap();
    let written = fs::read_to_string(dir.path().join("out.geojson")).unwrap();
    let value: Value = serde_json::from_str(&written).unwrap();
    assert_eq!(value["features"], json!([]));

    for (columns, row, why) in [
        (
            vec![("geometry", T::Json)],
            vec![t(r#"{"type":"Circle","coordinates":[]}"#)],
            "not a GeoJSON geometry type",
        ),
        (vec![("geometry", T::Int64)], vec![Cell::Int(7)], "json or text"),
        (vec![("id", T::Bool)], vec![Cell::Bool(true)], "feature id is text or a number"),
        (vec![("id", T::Json)], vec![t("{}")], "feature id is text or a number"),
    ] {
        let table = TableDef::new("t", &columns, &[]);
        let e = load(&config, &table, &[row]).unwrap_err();
        assert!(e.message.contains(why), "{columns:?}: {e}");
    }

    // A geometry column of another name, on both sides.
    let table = TableDef::new("t", &[("geom", T::Text), ("geometry", T::Text)], &[]);
    let rows = [vec![t(r#"{"type":"Point","coordinates":[0,0]}"#), t("a place")]];
    let config = json!({ "path": dir.path().join("geom.geojson"), "format": "geojson",
        "geometry": "geom" });
    load(&config, &table, &rows).unwrap();
    let source = json!({ "path": dir.path().join("geom.geojson"), "geometry": "geom" });
    let got = driver::read_table(&start(Role::Source, source).unwrap(), "geom", 1, 0).unwrap();
    assert_eq!(names(&got), ["geometry", "geom"]);
    assert_eq!(column(&got, "geometry"), [&t("a place")]);
}

#[test]
fn a_large_collection_streams_and_a_folder_finds_geojson() {
    // Far more than one buffer of features, some with a property larger than a buffer, and
    // members in every order: features before type, foreign members around them.
    let mut text = String::from(r#"{"foreign":[1,2,3],"features":["#);
    for i in 0..20_000 {
        if i > 0 {
            text.push(',');
        }
        let pad = if i % 5_000 == 0 { "x".repeat(600_000) } else { String::new() };
        text += &format!(
            r#"{{"properties":{{"n":{i},"pad":"{pad}"}},"geometry":{{"type":"Point","coordinates":[{i},0]}},"type":"Feature"}}"#
        );
    }
    text += r#"],"type":"FeatureCollection","bbox":[0,0,1,1]}"#;
    assert!(text.len() > 4_000_000);
    let got = parse("t.geojson", &text, json!({})).unwrap();
    assert_eq!(got.rows.len(), 20_000);
    assert_eq!(column(&got, "n")[19_999], &Cell::Int(19_999));
    assert_eq!(column(&got, "geometry")[3], &t(r#"{"type":"Point","coordinates":[3,0]}"#));

    // A folder finds .geojson beside .json, each read as its name says.
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("places.geojson"), COLLECTION).unwrap();
    fs::write(dir.path().join("orders.json"), "{\"id\": 1}\n").unwrap();
    let config = json!({ "path": dir.path() });
    let got =
        driver::read_table(&start(Role::Source, config.clone()).unwrap(), "places", 1, 0).unwrap();
    assert_eq!(got.rows.len(), 3);
    let got = driver::read_table(&start(Role::Source, config).unwrap(), "orders", 1, 0).unwrap();
    assert_eq!(names(&got), ["id"]);
}

#[test]
fn nothing_is_left_out_without_a_word() {
    let collection = |features: &[&str]| {
        format!(r#"{{"type":"FeatureCollection","features":[{}]}}"#, features.join(","))
    };
    // The first rows have no id, so there is no column for a later one.
    let plain = r#"{"type":"Feature","geometry":null,"properties":{"a":1}}"#;
    let late = r#"{"type":"Feature","id":7,"geometry":null,"properties":{"a":1}}"#;
    let mut features = vec![plain; 200];
    features.push(late);
    let e = parse("t.geojson", &collection(&features), json!({ "sample_rows": 100 })).unwrap_err();
    assert!(e.message.contains("\"id\"") && e.message.contains("sample_rows"), "{e}");
    let got = parse("t.geojson", &collection(&features), json!({ "sample_rows": 0 })).unwrap();
    assert_eq!(column(&got, "id")[200], &Cell::Int(7));

    // A geometry column that is not there.
    let dir = tempdir().unwrap();
    let config = json!({ "path": dir.path(), "format": "geojson", "geometry": "geom" });
    let table = TableDef::new("t", &[("shape", T::Json)], &[]);
    let e = load(&config, &table, &[vec![t(r#"{"type":"Point","coordinates":[0,0]}"#)]]);
    let e = e.unwrap_err();
    assert_eq!(e.class, ErrorClass::Config, "{e}");
    assert!(e.message.contains("geom"), "{e}");
}

/// Chosen columns leave out keys on purpose, but not what is wrong with a feature.
#[test]
fn a_bad_feature_is_bad_whatever_columns_are_chosen() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.geojson");
    let feature = |x| {
        format!(
            r#"{{"type":"Feature","properties":{{"a":1,"b":2}},"geometry":{{"type":"Point","coordinates":[{x}]}}}}"#
        )
    };
    let features = [feature("0,0"), feature("0")].join(",");
    fs::write(&path, format!(r#"{{"type":"FeatureCollection","features":[{features}]}}"#)).unwrap();
    let source = start(Role::Source, json!({ "path": path })).unwrap();
    let chosen = Some(&["a", "geometry"][..]);
    let (good, bad) = driver::bad_rows(&source, "t", chosen, &[]).unwrap();
    assert_eq!((good, bad.len()), (1, 1), "{bad:?}");
    assert_eq!(bad[0].3, "", "what was not chosen is not kept");
}

/// Bad rows have no geometry, so they are plain records.
#[test]
fn saved_bad_rows_are_not_features() {
    let dir = tempdir().unwrap();
    let config = json!({ "path": dir.path().join("out"), "format": "geojson" });
    let errors = start(Role::Errors, config.clone()).unwrap();
    let file = dir.path().join("out/t_errors/t_errors-000001.ndjson");
    let saved = || start(Role::Saved, config);
    elver_testkit::files::saved_rows_are_found_again(&errors, saved, dir.path(), &file);
}
