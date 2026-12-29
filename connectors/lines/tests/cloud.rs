//! Files in object stores and at web addresses. The stores are servers on this machine that
//! `ELVER_TEST_CLOUD` describes, see `tools/cloud_service.py`; without it those tests do nothing.

mod common;

use common::{Fixed, Logfmt};
use elver_testkit::conformance::{self, Options};
use elver_testkit::files::FileHarness;
use elver_testkit_cloud::{buckets, everything, web};

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-lines");
const LOGFMT: Logfmt = Logfmt { file_rows: 1_000_000 };
/// The tests at web addresses use rows of up to 960 characters.
const FIXED: Fixed = Fixed { file_rows: 1_000_000, width: 960 };

#[test]
fn object_stores_conform() {
    for bucket in buckets() {
        let harness = FileHarness { program: PROGRAM, format: LOGFMT, bucket: Some(bucket) };
        conformance::run(&harness, &Options::default()).assert();
    }
}

#[test]
fn everything_works_in_object_stores() {
    everything(PROGRAM, &LOGFMT, &["{stream}.logfmt", "{stream}.log.gz", "{stream}.logfmt.zst"]);
}

#[test]
fn files_are_read_from_the_web() {
    web::reads(PROGRAM, &LOGFMT, &[".gz", ".zst"]);
    web::reads(PROGRAM, &FIXED, &[".gz", ".zst"]);
}

#[test]
fn large_files_are_read_from_servers_that_only_give_all_of_them() {
    web::large(PROGRAM, &LOGFMT, true);
    web::large(PROGRAM, &FIXED, true);
}

#[cfg(target_os = "linux")]
#[test]
fn local_files_need_no_network() {
    web::local_files_need_no_network(PROGRAM, &LOGFMT);
}
