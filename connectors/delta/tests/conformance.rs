//! The conformance suite, with tables prepared and read without the connector's code.

mod common;

use common::Delta;
use elver_testkit::conformance::{self, Options};

#[test]
fn tables_conform() {
    conformance::run(&Delta { feed: true, bucket: None }, &Options::default()).assert();
}
