//! The conformance suite, with files prepared and read without the connector's code.

mod common;

use common::Csv;
use elver_testkit::conformance::{self, Options};
use elver_testkit::files::{FileHarness, Format};

fn conforms_with(format: impl Format + Clone + 'static) {
    let program = env!("CARGO_BIN_EXE_elver-connector-csv");
    conformance::run(&FileHarness { program, format, bucket: None }, &Options::default()).assert();
}

#[test]
fn conforms() {
    conforms_with(Csv { file_rows: 1_000_000 });
}

/// Every load has several files, which must appear together.
#[test]
fn conforms_with_many_files() {
    conforms_with(Csv { file_rows: 3 });
}
