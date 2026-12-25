//! What connectors for files have in common. A connector describes its format in two traits,
//! [`source::Format`] and [`text::Format`], and gets the rest from here:
//!
//! - [`settings`]: the settings every one of them has.
//! - [`list`]: which files make up which stream.
//! - [`input`]: reading a file or a part of it, whatever it is compressed with.
//! - [`open`]: one consistent view of many files, and resuming.
//! - [`source`]: reading formats made of rows, in lanes, with cursors.
//! - [`text`]: writing formats made of rows.
//! - [`sink`]: loads that become visible in one step, and survive a crash at any moment.
//! - [`value`]: every type from text and to text, exactly.

pub mod cursor;
pub mod input;
pub mod list;
pub mod open;
pub mod settings;
pub mod sink;
pub mod source;
pub mod text;
pub mod value;
pub mod write;
