//! The conformance suite, which decides whether the connector is correct. See docs/connectors.md.
//!
//! For files there is nothing to write here but their format: see
//! `elver_testkit::files::FileHarness`, and connectors/parquet/tests.

use elver_sdk::protocol::{Error, Result};
use elver_testkit::conformance::{self, Harness, Options, Sandbox};
use std::path::Path;
use std::process::Command;

struct System;

impl Harness for System {
    fn command(&self) -> Command {
        // The program is named as the package is.
        Command::new(env!(concat!("CARGO_BIN_EXE_", env!("CARGO_PKG_NAME"))))
    }
    fn sandbox(&self, _dir: &Path) -> Result<Box<dyn Sandbox>> {
        Err(Error::fatal("TODO: a new database or directory, changed and read with its own tools"))
    }
}

#[test]
#[ignore = "TODO: write the sandbox and the connector, then remove this line"]
fn conformance() {
    conformance::run(&System, &Options::default()).assert();
}
