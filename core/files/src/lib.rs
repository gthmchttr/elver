//! What connectors for files have in common. A connector describes its format in two traits,
//! [`source::Format`] and [`text::Format`], and gets the rest from here:
//!
//! - [`settings`]: the settings every one of them has.
//! - [`list`]: which files make up which stream.
//! - [`layout`]: names in paths, and folders for rows with a value in common.
//! - [`handle`]: an open file, here or in an object store.
//! - [`input`]: reading a file or a part of it, whatever it is compressed with.
//! - [`lines`], [`keys`] and [`escape`]: formats with a row on each line, keys, or quoted text.
//! - [`json`]: the values of JSON, and which types they have.
//! - [`open`]: one consistent view of many files, and resuming.
//! - [`source`]: reading formats made of rows, in lanes, with cursors.
//! - [`text`]: writing formats made of rows.
//! - [`sink`]: loads that become visible in one step, and survive a crash at any moment.
//! - [`run`]: a program in place of a file.
//! - [`value`]: every type from text and to text, exactly.
//! - `typed` (a feature): sources whose files say their types, and Arrow data both ways.
//!
//! [`capabilities`], [`Find::each`](settings::Find::each) and [`Writing`](settings::Writing) with its
//! `sink` and `errors` are what a [`Connector`](elver_sdk::Connector) returns, and [`serve`] is its
//! `main`.

pub mod cursor;
pub mod escape;
pub mod handle;
pub mod input;
pub mod json;
pub mod keys;
pub mod layout;
pub mod lines;
pub mod list;
pub mod open;
pub mod out;
mod remote;
pub mod run;
pub mod settings;
pub mod sink;
pub mod source;
mod stdout;
mod store;
pub mod text;
mod tree;
#[cfg(feature = "typed")]
pub mod typed;
pub mod value;
pub mod write;

use elver_sdk::protocol::{Capabilities, Feature, Setting};
use std::process::ExitCode;

/// As [`elver_sdk::serve`]. A connector that is killed also ends the program it runs only with this.
pub fn serve(connector: impl elver_sdk::Connector + 'static) -> ExitCode {
    if run::guards() {
        return ExitCode::SUCCESS;
    }
    elver_sdk::serve(connector)
}

/// What every connector for files can do, and why not the rest.
pub fn capabilities(source_settings: Vec<Setting>, sink_settings: Vec<Setting>) -> Capabilities {
    let (storage, stdio) = (true, true);
    let with_run = |mut settings: Vec<Setting>, source| {
        let after = settings.iter().position(|s| s.name == "path").map_or(0, |at| at + 1);
        settings.splice(after..after, run::settings(source));
        settings
    };
    let source_settings = with_run(source_settings, true);
    let sink_settings = with_run(sink_settings, false);
    Capabilities { source_settings, sink_settings, storage, stdio, ..Capabilities::default() }
        .limit(Feature::Merge, "files have no keys, so a row cannot be found and changed")
        .limit(Feature::Deletes, "files have no keys, so a row cannot be found and removed")
        .limit(
            Feature::CommitTogether,
            "every stream has its own files, and a file system changes one name at a time",
        )
}
