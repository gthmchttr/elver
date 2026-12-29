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
