//! The conformance suite, with stdin and stdout prepared and read without the
//! connector's code. See tests/common.

mod common;

use common::{Format, StdioHarness};
use elver_testkit::conformance::{self, Options};

fn conforms(format: Format) {
    conformance::run(&StdioHarness { format }, &Options::default()).assert();
}

#[test]
fn csv_conforms() {
    conforms(Format::Csv);
}

#[test]
fn json_lines_conform() {
    conforms(Format::JsonLines);
}

#[test]
fn json_array_conforms() {
    conforms(Format::JsonArray);
}
