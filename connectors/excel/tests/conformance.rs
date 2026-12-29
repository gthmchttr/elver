//! The conformance suite, with workbooks prepared and read without the connector's code.

mod common;

use common::{Excel, HarnessOf};
use elver_testkit::conformance::{self, Options};
use elver_testkit::files::FileHarness;

fn conforms_with(file_rows: u64) {
    let program = env!("CARGO_BIN_EXE_elver-connector-excel");
    let format = Excel { file_rows };
    let harness = HarnessOf(FileHarness { program, format, bucket: None });
    conformance::run(&harness, &Options::default()).assert();
}

#[test]
fn conforms() {
    conforms_with(1_000_000);
}

/// Every load has several workbooks, which must appear together.
#[test]
fn conforms_with_many_files() {
    conforms_with(3);
}
