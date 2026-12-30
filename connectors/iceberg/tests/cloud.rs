//! Tables in object stores. The stores are servers on this machine that `ELVER_TEST_CLOUD`
//! describes, see `tools/cloud_service.py`; without it and a catalog these tests do nothing.

mod common;

use common::{catalog, serve, Iceberg, Place, PROGRAM};
use elver_sdk::protocol::{ColumnType, Role, WriteMode};
use elver_testkit::conformance::{self, Options};
use elver_testkit::data::{Cell, TableDef};
use elver_testkit::driver;
use elver_testkit_cloud::buckets;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[test]
fn object_stores_conform() {
    let Some(server) = catalog() else { return };
    for bucket in buckets() {
        // Tables with deletion vectors.
        let harness = Iceberg { server: server.clone(), version: 3, bucket: Some(bucket) };
        conformance::run(&harness, &Options::default()).assert();
    }
}

#[test]
fn a_catalog_hands_out_credentials_for_some_time() {
    let Some(server) = catalog() else { return };
    for bucket in buckets().into_iter().filter(|b| b.url().starts_with("s3://")) {
        let dir = tempfile::tempdir().unwrap();
        let place = Place::new(&server, dir.path(), Some(bucket));
        let mut config = place.config("out");
        let own = config["storage"].as_object_mut().unwrap();
        let own = match own.values_mut().next().unwrap() {
            Value::Object(own) => own,
            _ => own,
        };
        let mut take = |name| own.insert(String::from(name), "wrong".into()).unwrap();
        let (id, secret) = (take("access_key_id"), take("secret_access_key"));
        let (real, given) = (place.server.clone(), Arc::new(AtomicUsize::new(0)));
        let count = given.clone();
        let generous = serve(move |call| {
            let asks = call.headers.to_lowercase().contains("vended-credentials");
            let (status, body) = call.send(&real);
            let mut body: Value = serde_json::from_slice(&body).unwrap_or_default();
            if asks && status == 200 && body.get("metadata").is_some() {
                count.fetch_add(1, SeqCst);
                let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
                let ends = (now + Duration::from_secs(1)).as_millis().to_string();
                body["storage-credentials"] = json!([{"prefix": "s3://", "config": {
                    "s3.access-key-id": id, "s3.secret-access-key": secret,
                    "s3.session-token-expires-at-ms": ends}}]);
            }
            Some((status, body.to_string().into()))
        });
        config["catalog"] = generous.into();
        let columns = [("id", ColumnType::Int64), ("v", ColumnType::Text)];
        let table = TableDef::new("t", &columns, &["id"]);
        let row = |i, v: &str| vec![Cell::Int(i), Cell::text(v)];
        for run in ["first", "second"] {
            let sink = driver::start(PROGRAM, Role::Sink, &config, &[]).unwrap();
            let (loader, status) = driver::Loader::lock(sink, "t", run).unwrap();
            loader.prepare(&table, WriteMode::Merge, &status).unwrap();
            std::thread::sleep(Duration::from_millis(1500));
            let before = given.load(SeqCst);
            loader.write(&table, 0, &[row(1, run), row(2, run)]).unwrap();
            assert!(given.load(SeqCst) > before, "the old ones have ended");
            loader.commit(0, true, 2).unwrap();
        }
        let expected = [row(1, "second"), row(2, "second")];
        assert_eq!(place.read("out", &table).unwrap().unwrap(), expected);
        let source = driver::start(PROGRAM, Role::Source, &config, &[]).unwrap();
        assert_eq!(driver::read_table(&source, "t", 1, 0).unwrap().rows, expected);
        let source = driver::start(
            PROGRAM,
            Role::Source,
            &{
                config["catalog"] = place.server.clone().into();
                config
            },
            &[],
        );
        assert!(driver::read_table(&source.unwrap(), "t", 1, 0).is_err(), "without them");
    }
}
