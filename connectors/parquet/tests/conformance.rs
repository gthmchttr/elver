//! The conformance suite, with files prepared and read without the connector's code.

mod common;

use common::Parquet;
use elver_testkit::conformance::{self, Options};
use elver_testkit::files::{FileHarness, Format};

fn conforms_with(format: impl Format + Clone + 'static) {
    let program = env!("CARGO_BIN_EXE_elver-connector-parquet");
    conformance::run(&FileHarness { program, format, bucket: None }, &Options::default()).assert();
}

#[test]
fn files_conform() {
    conforms_with(Parquet { group: 100_000 });
}

#[test]
fn files_with_many_row_groups_conform() {
    conforms_with(Parquet { group: 7 });
}
