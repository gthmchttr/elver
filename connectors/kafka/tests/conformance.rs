//! The conformance suite, with topics written and read without the connector's code.

mod common;

use elver_testkit::conformance::{self, Options};

#[test]
fn conformance() {
    let Some(brokers) = common::brokers() else { return };
    conformance::run(&common::Kafka { brokers }, &Options::default()).assert();
}
