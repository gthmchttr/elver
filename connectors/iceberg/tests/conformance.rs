//! The conformance suite, with tables prepared and read without the connector's code. It needs a
//! catalog, whose address is in `ELVER_TEST_ICEBERG`.

mod common;

use common::{catalog, Iceberg};
use elver_testkit::conformance::{self, Options};

#[test]
fn tables_conform() {
    let Some(server) = catalog() else { return };
    let harness = Iceberg { server, version: 2, bucket: None };
    conformance::run(&harness, &Options::default()).assert();
}
