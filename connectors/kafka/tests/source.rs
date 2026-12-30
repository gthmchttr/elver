//! What is special about reading topics.

mod common;

use common::{Topics, PATIENCE, PROGRAM};
use elver_sdk::protocol::{ColumnType, ErrorClass, ReadMode, Role};
use elver_testkit::data::{Cell, Row};
use elver_testkit::driver::{self, Got};
use rdkafka::producer::Producer;
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

fn topics() -> Option<Topics> {
    Some(Topics::new(&common::brokers()?))
}

fn since(
    topics: &Topics,
    config: Value,
    at: Option<&Value>,
    max: Option<u64>,
) -> Result<Got, elver_sdk::Error> {
    let source = driver::start(PROGRAM, Role::Source, &topics.with(config), &[]).unwrap();
    driver::resume(&source, "t", at.cloned(), max, false)
}

fn table(topics: &Topics, config: Value) -> Result<Got, elver_sdk::Error> {
    let source = driver::start(PROGRAM, Role::Source, &topics.with(config), &[])?;
    driver::read_table(&source, "t", 4, 0)
}

/// Column `at`, sorted.
fn numbers(rows: &[Row], at: usize) -> Vec<i64> {
    let number = |r: &Row| if let Cell::Int(n) = r[at] { n } else { panic!("{r:?}") };
    let mut all: Vec<_> = rows.iter().map(number).collect();
    all.sort();
    all
}

fn number(n: i64) -> String {
    json!({"n": n}).to_string()
}

/// After the last row of each partition comes the end of its transaction, which is not a row but
/// has an offset. A read that waits for the last offset would wait for ever.
#[test]
fn many_small_transactions() {
    let Some(topics) = topics() else { return };
    topics.create("t", 3, &[]);
    let producer = topics.transactional("small");
    let config = || json!({"value": "json"});
    let (mut sent, mut position, mut got) = (0, None, vec![]);
    for round in 0..4 {
        for i in 0..40 {
            producer.begin_transaction().unwrap();
            for _ in 0..=i % 3 {
                topics.send(&producer, "t", Some(i % 3), None, Some(number(sent).as_bytes()));
                sent += 1;
            }
            producer.commit_transaction(PATIENCE).unwrap();
        }
        // In one step, or in many.
        let max = (round % 2 == 1).then_some(25);
        loop {
            let read = since(&topics, config(), position.as_ref(), max).unwrap();
            got.extend(read.rows);
            position = read.end.position;
            if !read.end.more {
                break;
            }
        }
        assert_eq!(numbers(&got, 0), (0..sent).collect::<Vec<_>>());
        assert_eq!(numbers(&table(&topics, config()).unwrap().rows, 0).len(), sent as usize);
    }
    assert!(since(&topics, config(), position.as_ref(), None).unwrap().rows.is_empty());
}

#[test]
fn aborted_and_open_transactions_are_not_read() {
    let Some(topics) = topics() else { return };
    topics.create("t", 1, &[]);
    let producer = topics.transactional("a");
    let write = |n: i64| topics.send(&producer, "t", Some(0), None, Some(number(n).as_bytes()));
    let config = || json!({"value": "json", "types": {"n": "bigint"}});
    let abort = |from: i64| {
        producer.begin_transaction().unwrap();
        (from..from + 500).for_each(write);
        producer.flush(PATIENCE).unwrap();
        producer.abort_transaction(PATIENCE).unwrap();
    };
    abort(1000);
    let nothing = since(&topics, config(), None, None).unwrap();
    assert!(nothing.rows.is_empty());
    producer.begin_transaction().unwrap();
    (0..5).for_each(write);
    producer.commit_transaction(PATIENCE).unwrap();
    abort(2000);
    let first = since(&topics, config(), nothing.end.position.as_ref(), None).unwrap();
    assert_eq!(numbers(&first.rows, 0), [0, 1, 2, 3, 4]);

    // Rows behind an open transaction wait for it, also those of others.
    producer.begin_transaction().unwrap();
    write(5);
    producer.flush(PATIENCE).unwrap();
    topics.put("t", 0, &[&number(6)]);
    let waiting = since(&topics, config(), first.end.position.as_ref(), None).unwrap();
    assert!(waiting.rows.is_empty() && !waiting.end.more);
    producer.commit_transaction(PATIENCE).unwrap();
    let last = since(&topics, config(), waiting.end.position.as_ref(), None).unwrap();
    assert_eq!(numbers(&last.rows, 0), [5, 6]);
}

/// Compaction leaves gaps, also at the end, where only the ends of transactions are left.
#[test]
fn gaps_of_compaction_are_passed() {
    let Some(topics) = topics() else { return };
    let small = [
        ("cleanup.policy", "compact"),
        ("segment.ms", "100"),
        ("min.cleanable.dirty.ratio", "0.01"),
        ("delete.retention.ms", "0"),
    ];
    topics.create("t", 1, &small);
    let producer = topics.transactional("c");
    let write = |key: i64, n: i64| {
        let key = json!({"k": key}).to_string();
        topics.send(&producer, "t", Some(0), Some(key.as_bytes()), Some(number(n).as_bytes()));
    };
    for round in 0..20 {
        producer.begin_transaction().unwrap();
        (0..50).for_each(|key| write(key, round * 100 + key));
        producer.commit_transaction(PATIENCE).unwrap();
    }
    let config = || json!({"value": "json", "changes": true, "key": "k", "types": {"n": "bigint"}});
    let source = driver::start(PROGRAM, Role::Source, &topics.with(config()), &[]).unwrap();
    driver::open(&source, &[driver::stream("t")], None, ReadMode::Table).unwrap();
    // The end was fixed, and now rows go away. A segment is cleaned only once another is begun.
    common::wait_for(|| {
        std::thread::sleep(std::time::Duration::from_millis(200));
        producer.begin_transaction().unwrap();
        write(1000, 0);
        producer.commit_transaction(PATIENCE).unwrap();
        topics.all("t", true).unwrap().unwrap().len() < 200
    });
    let plan = driver::plan(&source, 0, driver::spec(2)).unwrap();
    let names: Vec<_> = plan.schema.fields.iter().map(|f| f.name.clone()).collect();
    assert_eq!(names, ["k", "n"]);
    // The server may leave out rows while it compacts. Then the read is to be repeated.
    let got = match driver::read_to_end(&source, plan) {
        Err(e) if e.class == ErrorClass::Transient && e.message.contains("left out rows") => {
            return eprintln!("{e}");
        }
        got => got.unwrap(),
    };
    assert_eq!(numbers(&got.rows, 1), (1900..1950).collect::<Vec<_>>());
    assert_eq!(since(&topics, config(), None, Some(100)).unwrap().rows.len(), 0);
    assert_eq!(table(&topics, config()).unwrap().rows.len(), 51);
}

#[test]
fn positions_are_lost_with_what_they_point_to() {
    let Some(topics) = topics() else { return };
    let config = || json!({"value": "json", "types": {"n": "bigint"}});
    let changes =
        || json!({"value": "json", "types": {"n": "bigint"}, "changes": true, "key": "n"});
    let lost = |position: &Option<Value>, config, why: &str| {
        let e = since(&topics, config, position.as_ref(), None).expect_err(why);
        assert_eq!(e.class, ErrorClass::PositionLost, "{e}");
        assert!(e.message.contains(why), "{e}");
    };
    topics.create("t", 1, &[]);
    topics.put("t", 0, &[&number(1), &number(2)]);
    let first = since(&topics, config(), None, None).unwrap().end.position;

    topics.add_partitions("t", 2);
    topics.put("t", 1, &[&number(3)]);
    lost(&first, changes(), "partitions were added");
    let second = since(&topics, config(), first.as_ref(), None).unwrap();
    assert_eq!(numbers(&second.rows, 0), [3]);

    // Everything before the position may go.
    topics.expire("t");
    let second = second.end.position;
    assert!(since(&topics, config(), second.as_ref(), None).unwrap().rows.is_empty());
    topics.put("t", 0, &[&number(4)]);
    topics.expire("t");
    lost(&second, config(), "expired");
    assert!(since(&topics, config(), None, None).unwrap().rows.is_empty());

    // The same offsets, but not the same topic.
    let third = since(&topics, config(), None, None).unwrap().end.position;
    topics.delete("t");
    topics.create("t", 2, &[]);
    topics.put("t", 0, &[&number(5), &number(6), &number(7)]);
    topics.put("t", 1, &[&number(8)]);
    lost(&third, config(), "made anew");
    let mut elsewhere = third.clone();
    elsewhere.as_mut().unwrap()["cluster"] = json!("other");
    lost(&elsewhere, config(), "another Kafka cluster");
    lost(&Some(json!({"lsn": 5})), config(), "not one of this connector");
    topics.delete("t");
    let e = since(&topics, config(), third.as_ref(), None).err().unwrap();
    assert!(e.message.contains("there is no topic"), "{e}");
}

#[test]
fn raw_messages_are_loaded_as_they_are() {
    use rdkafka::message::{Header, OwnedHeaders};
    let Some(topics) = topics() else { return };
    topics.create("t", 1, &[]);
    let producer = topics.producer();
    let name = topics.full("t");
    let headers = OwnedHeaders::new()
        .insert(Header { key: "trace", value: Some("a1") })
        .insert(Header::<&str> { key: "none", value: None })
        .insert(Header { key: "bytes", value: Some(&[0xff_u8, 0][..]) });
    let record = rdkafka::producer::BaseRecord::to(&name).key("k").payload("not json");
    producer.send(record.headers(headers).timestamp(1_700_000_000_123)).map_err(|e| e.0).unwrap();
    topics.send(&producer, "t", Some(0), None, None);
    producer.flush(PATIENCE).unwrap();
    let got = table(&topics, json!({"types": {"key": "text"}})).unwrap();
    let names: Vec<_> = got.schema.fields.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, ["key", "value", "headers", "partition", "offset", "timestamp"]);
    let row = &got.rows[0];
    assert_eq!(row[0], Cell::text("k"));
    assert_eq!(row[1], Cell::Bytes(b"not json".to_vec()));
    let Cell::Text(headers) = &row[2] else { panic!("{row:?}") };
    let headers: Value = serde_json::from_str(headers).unwrap();
    assert_eq!(headers[0], json!({"key": "trace", "value": "a1"}));
    assert_eq!(headers[1], json!({"key": "none", "value": null}));
    assert_eq!(row[3..], [Cell::Int(0), Cell::Int(0), Cell::Int(1_700_000_000_123_000)]);
    assert_eq!(got.rows[1][..3], [Cell::Null, Cell::Null, Cell::Null]);
}

#[test]
fn bad_messages_say_where_they_are() {
    let Some(topics) = topics() else { return };
    topics.create("t", 2, &[]);
    topics.put("t", 0, &[&number(1), "{\"n\": \"x\"}"]);
    topics.put("t", 1, &["{\"n\":", &number(2), "7"]);
    let producer = topics.producer();
    topics.send(&producer, "t", Some(1), Some(b"k"), None);
    producer.flush(PATIENCE).unwrap();
    let config = topics.with(json!({"value": "json", "types": {"n": "bigint"}}));
    let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
    let (good, bad) = driver::bad_rows(&source, "t", None, &[]).unwrap();
    assert_eq!(good, 2);
    let full = topics.full("t");
    let place = |b: &driver::BadRow| (b.0.clone(), b.1, b.3.clone());
    let at = |p: i32, offset, raw: &str| {
        (format!("topic {full:?}, partition {p}"), Some(offset), raw.to_string())
    };
    let expected = [at(0, 1, "{\"n\": \"x\"}"), at(1, 0, "{\"n\":"), at(1, 2, "7"), at(1, 3, "k")];
    assert_eq!(bad.iter().map(place).collect::<Vec<_>>(), expected);
}

#[test]
fn columns_are_worked_out_and_kept() {
    let Some(topics) = topics() else { return };
    let config = || json!({"value": "json", "changes": true});
    topics.create("t", 1, &[]);
    topics.create("empty", 1, &[]);
    let producer = topics.producer();
    let put = |key: &str, value: Option<&str>| {
        topics.send(&producer, "t", Some(0), Some(key.as_bytes()), value.map(str::as_bytes));
    };
    put("{\"id\": 1}", Some("{\"name\": \"a\", \"n\": 5}"));
    put("{\"id\": 2}", Some("{\"name\": null, \"n\": 6, \"tags\": [1]}"));
    put("{\"id\": 1}", None);
    producer.flush(PATIENCE).unwrap();
    let first = since(&topics, config(), None, None).unwrap();
    let types = |got: &Got| {
        let field = |f: &elver_sdk::protocol::Field| (f.name.clone(), f.ty.clone(), f.nullable);
        got.schema.fields.iter().map(field).collect::<Vec<_>>()
    };
    let named = |name: &str, ty, nullable| (name.to_string(), ty, nullable);
    let columns = [
        named("id", ColumnType::Int64, false),
        named("name", ColumnType::Text, true),
        named("n", ColumnType::Int64, true),
        named("tags", ColumnType::Json, true),
    ];
    assert_eq!(types(&first), columns);
    // The last two columns are what happened, and in which order.
    let deleted: Vec<_> = first.rows.iter().map(|r| r[4].clone()).collect();
    assert_eq!(deleted, [Cell::Bool(false), Cell::Bool(false), Cell::Bool(true)]);
    let current = table(&topics, config()).unwrap();
    assert_eq!(numbers(&current.rows, 0), [2]);

    // Once all rows have expired, the columns are those of the last read.
    topics.expire("t");
    let again = since(&topics, config(), first.end.position.as_ref(), None).unwrap();
    assert_eq!(types(&again), columns);
    let source = driver::start(PROGRAM, Role::Source, &topics.with(config()), &[]).unwrap();
    let found = driver::discover(&source).unwrap();
    assert_eq!(found.iter().map(|s| s.id.name.as_str()).collect::<Vec<_>>(), ["empty", "t"]);
    let why = found[0].resume.refused.as_deref().unwrap();
    assert!(why.contains("has no rows"), "{why}");
}

#[test]
fn a_topic_that_took_the_place_of_another_is_looked_at_again() {
    let Some(topics) = topics() else { return };
    let source =
        driver::start(PROGRAM, Role::Source, &topics.with(json!({"value": "json"})), &[]).unwrap();
    for column in ["a", "b"] {
        topics.create("t", 1, &[]);
        topics.put("t", 0, &[&format!("{{\"{column}\": 1}}")]);
        for _ in 0..2 {
            let found = driver::discover(&source).unwrap();
            assert_eq!(found[0].schema.fields[0].name, column);
        }
        topics.delete("t");
    }
}

#[test]
fn keys_that_are_a_value_need_a_name() {
    let Some(topics) = topics() else { return };
    topics.create("t", 1, &[]);
    let producer = topics.producer();
    topics.send(&producer, "t", Some(0), Some(b"DE"), Some(b"{\"name\": \"Germany\"}"));
    topics.send(&producer, "t", Some(0), Some(b"FR"), Some(b"{\"name\": \"France\"}"));
    topics.send(&producer, "t", Some(0), Some(b"FR"), None);
    producer.flush(PATIENCE).unwrap();
    let e = table(&topics, json!({"value": "json", "changes": true})).err().unwrap();
    assert!(e.message.contains("set key to one"), "{e}");
    let got = table(&topics, json!({"value": "json", "changes": true, "key": "code"})).unwrap();
    assert_eq!(got.rows, [vec![Cell::text("DE"), Cell::text("Germany")]]);
}

type Schemas = Arc<Mutex<Vec<(String, u32, &'static str, String)>>>;

/// A schema registry as Confluent documents it, with these subjects.
fn registry(schemas: Schemas) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for client in listener.incoming() {
            let (mut client, schemas) = (client.unwrap(), schemas.clone());
            std::thread::spawn(move || {
                let (mut text, mut bytes) = (String::new(), [0; 4096]);
                while !text.contains("\r\n\r\n") {
                    match client.read(&mut bytes) {
                        Ok(n @ 1..) => text += &String::from_utf8_lossy(&bytes[..n]),
                        _ => return,
                    }
                }
                let path = text.split(' ').nth(1).unwrap().to_owned();
                let login = text.to_lowercase().contains("authorization: basic ");
                let schemas = schemas.lock().unwrap();
                let newest = |s: &&(String, u32, &str, String)| {
                    path == format!("/subjects/{}/versions/latest", s.0)
                };
                let numbered =
                    |s: &&(String, u32, &str, String)| path == format!("/schemas/ids/{}", s.1);
                let (code, mut answer) = if !login {
                    (401, json!({"error_code": 401, "message": "Unauthorized"}))
                } else if let Some((subject, id, _, schema)) = schemas.iter().rev().find(newest) {
                    let all = json!({"subject": subject, "version": 1, "id": id, "schema": schema});
                    (200, all)
                } else if let Some((.., schema)) = schemas.iter().find(numbered) {
                    (200, json!({"schema": schema}))
                } else {
                    (404, json!({"error_code": 40401, "message": "Subject not found."}))
                };
                // It says so for all but Avro.
                let language = schemas.iter().find(|s| newest(s) || numbered(s)).map(|s| s.2);
                if let Some(language) = language.filter(|l| *l != "AVRO" && code == 200) {
                    answer["schemaType"] = language.into();
                }
                let body = answer.to_string();
                let _ = write!(
                    client,
                    "HTTP/1.1 {code} X\r\nContent-Type: application/vnd.schemaregistry.v1+json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            });
        }
    });
    url
}

fn numbered(id: u32, rest: &[u8]) -> Vec<u8> {
    [&[0], &id.to_be_bytes()[..], rest].concat()
}

#[test]
fn avro_with_a_registry() {
    use apache_avro::{types::Value as Avro, writer::datum::GenericDatumWriter, Schema};
    let Some(topics) = topics() else { return };
    topics.create("t", 1, &[]);
    let subject = format!("{}-value", topics.full("t"));
    let datum = |schema: &Value, value: Avro| {
        let schema = Schema::parse_str(&schema.to_string()).unwrap();
        GenericDatumWriter::builder(&schema).build().unwrap().write_value_to_vec(value).unwrap()
    };
    let record = |fields: Value| json!({"type": "record", "name": "r", "fields": fields});
    let old = record(json!([
        {"name": "n", "type": "int"}, {"name": "gone", "type": "string"},
    ]));
    let new = record(json!([
        {"name": "n", "type": "long"},
        {"name": "at", "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}]},
    ]));
    let schemas: Schemas = Arc::new(Mutex::new(vec![
        (subject.clone(), 1, "AVRO", old.to_string()),
        (subject.clone(), 2, "AVRO", new.to_string()),
        ("k".into(), 3, "AVRO", json!("string").to_string()),
        ("k".into(), 4, "PROTOBUF", "syntax = \"proto3\";".into()),
        ("k".into(), 5, "AVRO", record(json!([{"name": "id", "type": "int"}])).to_string()),
    ]));
    let config = |more: Value| {
        let mut all = json!({
            "value": "avro", "registry": registry(schemas.clone()), "allow_http": true,
            "registry_user": "u", "registry_password": "hidden",
        });
        for (key, value) in more.as_object().unwrap() {
            all[key] = value.clone();
        }
        all
    };
    let write = |schema: &Value, id, value: Vec<(&str, Avro)>| {
        let value = value.into_iter().map(|(n, v)| (n.to_string(), v)).collect();
        numbered(id, &datum(schema, Avro::Record(value)))
    };
    let first = write(&old, 1, vec![("n", Avro::Int(1)), ("gone", Avro::String("x".into()))]);
    let at = Avro::Union(1, Box::new(Avro::TimestampMillis(5)));
    let second = write(&new, 2, vec![("n", Avro::Long(2)), ("at", at)]);
    let producer = topics.producer();
    let send = |key: &[u8], value: Option<&[u8]>| {
        topics.send(&producer, "t", Some(0), Some(key), value);
        producer.flush(PATIENCE).unwrap();
    };
    let string = |text: &str| numbered(3, &datum(&json!("string"), Avro::String(text.into())));
    send(&string("a"), Some(&first));
    send(&string("b"), Some(&second));
    let got = table(&topics, config(json!({}))).unwrap();
    assert_eq!(got.schema.fields[0].ty, ColumnType::Int64);
    assert_eq!(got.schema.fields[1].ty, ColumnType::Timestamp { utc: true });
    let rows = [vec![Cell::Int(1), Cell::Null], vec![Cell::Int(2), Cell::Int(5000)]];
    assert_eq!(got.rows, rows);

    // Keys with a schema of their own.
    send(&string("a"), None);
    let changes = json!({"changes": true, "key": "code"});
    let got = table(&topics, config(changes.clone())).unwrap();
    assert_eq!(got.rows, [vec![Cell::text("b"), Cell::Int(2), Cell::Int(5000)]]);

    let refused = |more: Value, why: &str| {
        let e = table(&topics, config(more)).expect_err(why);
        assert!(e.message.contains(why), "{e}");
    };
    refused(json!({"value": "json_schema"}), "set value: avro");
    refused(json!({"registry_password": "hidden", "registry_user": null}), "set together");
    send(b"x", Some(b"plain"));
    refused(changes.clone(), "number");
    topics.expire("t");
    send(b"x", Some(&numbered(4, b"x")));
    refused(changes, "is in PROTOBUF");
    topics.create("other", 1, &[]);
    let all = topics.with(config(json!({})));
    let source = driver::start(PROGRAM, Role::Source, &all, &[]).unwrap();
    let e = driver::read_table(&source, "other", 1, 0).err().unwrap();
    assert!(e.message.contains("registry"), "{e}");

    // A key that is a record.
    topics.create("u", 1, &[]);
    let subject = format!("{}-value", topics.full("u"));
    schemas.lock().unwrap().push((subject, 6, "AVRO", new.to_string()));
    let key = record(json!([{"name": "id", "type": "int"}]));
    let id = datum(&key, Avro::Record(vec![("id".into(), Avro::Int(7))]));
    let third = numbered(6, &second[5..]);
    topics.send(&producer, "u", Some(0), Some(&numbered(5, &id)), Some(&third));
    producer.flush(PATIENCE).unwrap();
    let all = topics.with(config(json!({"changes": true})));
    let source = driver::start(PROGRAM, Role::Source, &all, &[]).unwrap();
    let got = driver::read_table(&source, "u", 1, 0).unwrap();
    assert_eq!(got.rows, [vec![Cell::Int(7), Cell::Int(2), Cell::Int(5000)]]);
}

#[test]
fn json_schema_with_a_registry() {
    let Some(topics) = topics() else { return };
    topics.create("t", 1, &[]);
    let schema = json!({"type": "object", "properties": {
        "day": {"type": "string", "format": "date"}, "n": {"type": ["null", "integer"]},
    }});
    let subject = format!("{}-value", topics.full("t"));
    let schemas = Arc::new(Mutex::new(vec![(subject, 9, "JSON", schema.to_string())]));
    let producer = topics.producer();
    let send = |value: &[u8]| {
        topics.send(&producer, "t", Some(0), None, Some(value));
        producer.flush(PATIENCE).unwrap();
    };
    send(&numbered(9, b"{\"day\": \"1970-01-03\", \"n\": 4}"));
    let config = json!({
        "value": "json_schema", "registry": registry(schemas), "allow_http": true,
        "registry_user": "u", "registry_password": "hidden",
    });
    let got = table(&topics, config.clone()).unwrap();
    let mut row: Vec<_> = got.rows[0].clone();
    row.sort();
    assert_eq!(row, [Cell::Int(2), Cell::Int(4)]);
    send(b"{}");
    let e = table(&topics, config.clone()).err().unwrap();
    assert!(e.message.contains("number"), "{e}");
    let mut config = config;
    config["registry_password"] = Value::Null;
    config["registry_user"] = Value::Null;
    let e = table(&topics, config).err().unwrap();
    assert!(e.message.contains("schema registry"), "{e}");
}

#[test]
fn settings_that_cannot_work_say_what_to_do() {
    for (config, why) in [
        (json!({"value": "protobuf"}), "compiled"),
        (json!({"changes": true}), "needs the columns"),
        (json!({"value": "avro"}), "needs registry"),
        (json!({"value": "json", "registry": "https://r"}), "needs value: avro"),
        (json!({"value": "avro", "registry": "https://r", "types": {"a": "int"}}), "whose schemas"),
        (json!({"user": "u"}), "set together"),
        (json!({"ca_cert": "/x"}), "without tls"),
        (json!({"tls": true, "ca_cert": "/not/there"}), "no file"),
        (json!({"brokers": "http://x"}), "must look like"),
    ] {
        let mut all = json!({"brokers": "127.0.0.1:1"});
        for (key, value) in config.as_object().unwrap() {
            all[key] = value.clone();
        }
        let e = driver::start(PROGRAM, Role::Source, &all, &[]).err().expect(why);
        assert!(e.message.contains(why), "{e}");
    }
}

#[test]
fn servers_that_do_not_answer_are_an_error() {
    let check = |config: Value| {
        let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
        source.call(elver_sdk::protocol::Request::Check).unwrap_err()
    };
    let e = check(json!({"brokers": "127.0.0.1:1"}));
    assert_eq!(e.class, ErrorClass::Transient);
    assert!(e.message.contains("cannot reach Kafka"), "{e}");
    let Some(brokers) = common::brokers() else { return };
    // It does not speak TLS.
    let e = check(json!({"brokers": brokers, "user": "u", "password": "p-secret"}));
    assert!(e.message.contains("tls") && !e.message.contains("p-secret"), "{e}");
}
