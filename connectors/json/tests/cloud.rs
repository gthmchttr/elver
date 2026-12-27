//! Files in object stores and at web addresses. The stores are servers on this machine that
//! `ELVER_TEST_CLOUD` describes, see `tools/cloud_service.py`; without it those tests do nothing.

mod common;

use common::Json;
use elver_testkit::conformance::{self, Options};
use elver_testkit::files::FileHarness;
use elver_testkit_cloud::{buckets, everything, web};

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-json");

#[test]
fn object_stores_conform() {
    for bucket in buckets() {
        let (format, bucket) = (Json { array: false }, Some(bucket));
        let harness = FileHarness { program: PROGRAM, format, bucket };
        conformance::run(&harness, &Options::default()).assert();
    }
}

#[test]
fn everything_works_in_object_stores() {
    everything(PROGRAM, &Json { array: false }, &["{stream}.jsonl", "{stream}.jsonl.zst"]);
}

#[test]
fn lists_work_in_object_stores() {
    everything(PROGRAM, &Json { array: true }, &["{stream}.json", "{stream}.json.gz"]);
}

#[test]
fn files_are_read_from_the_web() {
    web::reads(PROGRAM, &Json { array: false }, &[".gz", ".zst"]);
}

#[test]
fn large_files_are_read_from_servers_that_only_give_all_of_them() {
    web::large(PROGRAM, &Json { array: false }, true);
}

#[cfg(target_os = "linux")]
#[test]
fn local_files_need_no_network() {
    web::local_files_need_no_network(PROGRAM, &Json { array: false });
}
