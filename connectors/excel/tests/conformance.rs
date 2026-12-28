//! The conformance suite, with workbooks prepared and read without the connector's code.

mod common;

use common::Excel;
use elver_sdk::protocol::{ColumnType as T, Result, Role};
use elver_testkit::conformance::{self, Harness, Options, Sandbox};
use elver_testkit::data::Cell;
use elver_testkit::files::FileHarness;
use std::path::Path;
use std::process::Command;

/// The file harness, and what a cell cannot hold: 32,767 characters at most, so text longer
/// than that, and binary whose `\x` hex would be longer, are refused rather than cut.
struct HarnessOf(FileHarness<Excel>);

impl Harness for HarnessOf {
    fn command(&self) -> Command {
        self.0.command()
    }
    fn sandbox(&self, dir: &Path) -> Result<Box<dyn Sandbox>> {
        self.0.sandbox(dir)
    }
    fn cannot_hold(&self, _role: Role, ty: &T, value: &Cell) -> Option<String> {
        let why = "a cell holds at most 32,767 characters";
        match (ty, value) {
            (_, Cell::Text(v)) if v.chars().count() > 32_767 => Some(why.into()),
            (T::Binary, Cell::Bytes(v)) if 2 + 2 * v.len() > 32_767 => Some(why.into()),
            _ => None,
        }
    }
}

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
