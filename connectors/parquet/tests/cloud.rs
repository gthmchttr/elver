//! Files in object stores and at web addresses. The stores are servers on this machine that
//! `ELVER_TEST_CLOUD` describes, see `tools/cloud_service.py`; without it those tests do nothing.

mod common;

use common::Parquet;
use elver_testkit::conformance::{self, Options};
use elver_testkit::files::FileHarness;
use elver_testkit_cloud::{buckets, everything, web};

const PROGRAM: &str = env!("CARGO_BIN_EXE_elver-connector-parquet");

#[test]
fn object_stores_conform() {
    for bucket in buckets() {
        let (format, bucket) = (Parquet { group: 1000 }, Some(bucket));
        let harness = FileHarness { program: PROGRAM, format, bucket };
        conformance::run(&harness, &Options::default()).assert();
    }
}

#[test]
fn everything_works_in_object_stores() {
    everything(PROGRAM, &Parquet { group: 1000 }, &["{stream}.parquet"]);
    // Several lanes share a row group.
    everything(PROGRAM, &Parquet { group: 1_000_000 }, &["{stream}.parquet"]);
}

#[test]
fn files_are_read_from_the_web() {
    web::reads(PROGRAM, &Parquet { group: 1000 }, &[]);
}

#[test]
fn large_files_need_a_server_that_gives_parts_of_them() {
    web::large(PROGRAM, &Parquet { group: 1000 }, false);
}

#[cfg(target_os = "linux")]
#[test]
fn local_files_need_no_network() {
    web::local_files_need_no_network(PROGRAM, &Parquet { group: 1000 });
}
