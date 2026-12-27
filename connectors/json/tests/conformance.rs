//! The conformance suite, with files prepared and read without the connector's code.

mod common;

use common::Json;
use elver_testkit::conformance::{self, Options};
use elver_testkit::files::{FileHarness, Format};

fn conforms_with(format: impl Format + Clone + 'static) {
    let program = env!("CARGO_BIN_EXE_elver-connector-json");
    conformance::run(&FileHarness { program, format, bucket: None }, &Options::default()).assert();
}

#[test]
fn lines_conform() {
    conforms_with(Json { array: false });
}

#[test]
fn lists_conform() {
    conforms_with(Json { array: true });
}
