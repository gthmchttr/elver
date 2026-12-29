//! The conformance suite, with files prepared and read without the connector's code.

mod common;

use common::{Fixed, Logfmt};
use elver_testkit::conformance::{self, Options};
use elver_testkit::files::{FileHarness, Format};

fn conforms_with(format: impl Format + Clone + 'static, options: &Options) {
    let program = env!("CARGO_BIN_EXE_elver-connector-lines");
    conformance::run(&FileHarness { program, format, bucket: None }, options).assert();
}

#[test]
fn logfmt_conforms() {
    conforms_with(Logfmt { file_rows: 1_000_000 }, &Options::default());
}

/// Every load has several files, which must appear together.
#[test]
fn logfmt_conforms_with_many_files() {
    conforms_with(Logfmt { file_rows: 3 }, &Options::default());
}

/// A fixed-width file does not say its columns, so the widths belong to one table: here `id` and
/// `v`, which the checks of loads, crashes and reads in lanes use. All types are in files.rs.
#[test]
fn fixed_conforms() {
    let only = [
        "zero rows",
        "visible before commit",
        "lane cut short",
        "wrong row count",
        "receipts and state",
        "lock is exclusive",
        "lanes written",
        "append adds rows",
        "replace swaps",
        "a load in chunks",
        "killed at random",
        "cancel stops",
        "only protocol",
        "secrets",
        "settings of its own",
        "one view",
        "partitions are disjoint",
        "shows the current rows",
        "bad rows fail",
    ];
    let options = Options { only: only.map(String::from).to_vec(), ..Options::default() };
    conforms_with(Fixed { file_rows: 1_000_000, width: 64 }, &options);
}
