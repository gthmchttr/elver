//! The conformance suite, with files prepared and read without the connector's code.

mod common;

use common::Avro;
use elver_testkit::conformance::{self, Options};
use elver_testkit::files::{FileHarness, Format};

fn conforms_with(format: impl Format + Clone + 'static) {
    let program = env!("CARGO_BIN_EXE_elver-connector-avro");
    conformance::run(&FileHarness { program, format, bucket: None }, &Options::default()).assert();
}

#[test]
fn files_conform() {
    conforms_with(Avro { block: 100_000 });
}

#[test]
fn files_with_many_blocks_conform() {
    conforms_with(Avro { block: 7 });
}
