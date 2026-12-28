//! Files in object stores and at web addresses. The stores are servers on this machine that
//! `ELVER_TEST_CLOUD` describes, see `tools/cloud_service.py`; without it those tests do nothing.

mod common;

use common::{Excel, HarnessOf};
use elver_testkit::conformance::{self, Options};
use elver_testkit::files::FileHarness;
use elver_testkit_cloud::{buckets, everything, web};

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-excel");

#[test]
fn object_stores_conform() {
    for bucket in buckets() {
        let format = Excel { file_rows: 1_000_000 };
        let harness = HarnessOf(FileHarness { program: PROGRAM, format, bucket: Some(bucket) });
        conformance::run(&harness, &Options::default()).assert();
    }
}

#[test]
fn everything_works_in_object_stores() {
    everything(PROGRAM, &Excel { file_rows: 1_000_000 }, &["{stream}.xlsx"]);
}

#[test]
fn files_are_read_from_the_web() {
    web::reads(PROGRAM, &Excel { file_rows: 1_000_000 }, &[".gz", ".zst"]);
}

#[test]
fn large_files_are_read_from_servers_that_only_give_all_of_them() {
    // A workbook is read whole, however it is reached.
    web::large(PROGRAM, &Excel { file_rows: 1_000_000 }, true);
}

#[cfg(target_os = "linux")]
#[test]
fn local_files_need_no_network() {
    web::local_files_need_no_network(PROGRAM, &Excel { file_rows: 1_000_000 });
}

/// One workbook for one other keeps the old name in an object store, even though a sheet
/// holds only so many rows and a load may roll over into more workbooks. When it does, the
/// first keeps the name and the rest are named afresh.
#[test]
fn replacing_one_workbook_keeps_its_name() {
    use elver_sdk::protocol::{ColumnType, Role, WriteMode};
    use elver_testkit::data::{Cell, Row, TableDef};
    use elver_testkit::driver;
    use serde_json::json;

    let table = TableDef::new("t", &[("id", ColumnType::Int64), ("v", ColumnType::Text)], &[]);
    let row = |i: i64| -> Row { vec![Cell::Int(i), Cell::text("x")] };
    for bucket in buckets() {
        let config = json!({
            "path": format!("{}/out", bucket.url()),
            "storage": bucket.storage(),
            "max_file_rows": 2,
        });
        let load = |run: &str, mode: WriteMode, rows: &[Row]| {
            let sink = driver::start(PROGRAM, Role::Sink, &config, &[]).unwrap();
            driver::load(sink, run, mode, &table, rows).unwrap();
        };
        let visible = || -> Vec<String> {
            bucket
                .list("out/")
                .unwrap()
                .into_keys()
                .filter(|name| !name.split('/').any(|part| part.starts_with('.')))
                .collect()
        };
        load("a", WriteMode::Append, &[row(1)]);
        let first = visible();
        assert_eq!(first.len(), 1, "{first:?}");
        load("b", WriteMode::Replace, &[row(2)]);
        assert_eq!(visible(), first, "one for one keeps the name");
        load("c", WriteMode::Replace, &[row(3), row(4), row(5)]);
        let rolled = visible();
        assert_eq!(rolled.len(), 2, "{rolled:?}");
        assert!(rolled.contains(&first[0]), "the first keeps the name: {rolled:?}");
    }
}
