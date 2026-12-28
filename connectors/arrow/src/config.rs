//! The settings, as users write them.

use crate::sink::{Format, Kind};
use elver_files::settings::{parse, Compress, Find, Place, Writing};
use elver_sdk::protocol::{Setting, SettingKind};
use elver_sdk::{Error, Result};
use serde::Deserialize;
use serde_json::Value;

pub const ENDINGS: [&str; 3] = [".arrow", ".ipc", ".feather"];

fn choice(options: &[&str]) -> SettingKind {
    SettingKind::Choice { options: options.iter().map(|o| o.to_string()).collect() }
}

pub fn source_settings() -> Vec<Setting> {
    let nanoseconds = Setting::optional(
        "nanoseconds",
        choice(&["error", "cut", "text"]),
        "times finer than a microsecond: error refuses the row, cut drops the last digits, text \
         loads all times of such columns as text",
    )
    .default("error");
    let key = Find::typing(false).into_iter().filter(|s| s.name == "key");
    let which = Find::which("data/orders-*.arrow").into_iter().map(|s| match s.name.as_str() {
        "path" => {
            // Whole-file compression is refused: IPC compresses inside the file.
            let help = "a file, a folder, or a pattern like data/orders-*.arrow; also s3://, \
                        gs:// and az:// or one file at https:// (beta, except RustFS and MinIO)";
            Setting::required("path", SettingKind::Text, help)
        }
        _ => s,
    });
    which.chain(key).chain([nanoseconds]).collect()
}

pub fn sink_settings() -> Vec<Setting> {
    let own = vec![
        Place::path(".arrow"),
        Setting::optional(
            "format",
            choice(&["file", "stream"]),
            "file has a footer and can be read in parts; stream is what programs send each other",
        )
        .default("file"),
        Setting::optional(
            "compression",
            choice(&["lz4", "zstd", "none"]),
            "of the batches inside the file",
        )
        .default("lz4"),
        Setting::optional("batch_rows", SettingKind::Int, "most rows in one batch")
            .default(65_536)
            .at_least(1),
    ];
    [own, Place::layout()].concat()
}

/// What to do with a time that microseconds cannot hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Nanoseconds {
    Error,
    Cut,
    Text,
}

pub fn nanoseconds(config: &Value) -> Result<Nanoseconds> {
    #[derive(Deserialize)]
    struct Raw {
        nanoseconds: Nanoseconds,
    }
    Ok(parse::<Raw>(config)?.nanoseconds)
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Codec {
    Lz4,
    Zstd,
    None,
}

pub fn sink(config: &Value) -> Result<Writing<Format>> {
    #[derive(Deserialize)]
    struct Raw {
        format: Kind,
        compression: Codec,
        batch_rows: usize,
    }
    let raw: Raw = parse(config)?;
    let format = Format {
        kind: raw.format,
        compression: match raw.compression {
            Codec::Lz4 => Some(arrow::ipc::CompressionType::LZ4_FRAME),
            Codec::Zstd => Some(arrow::ipc::CompressionType::ZSTD),
            Codec::None => None,
        },
        batch_rows: raw.batch_rows,
    };
    // Files are never compressed as a whole, and these settings are not the place's.
    let mut config = config.clone();
    if let Some(all) = config.as_object_mut() {
        all.remove("compression");
        all.remove("format");
        all.remove("batch_rows");
    }
    let place = Place::new(&config, &ENDINGS)?;
    if place.compression != Compress::None {
        return Err(Error::config(
            "path cannot end in .gz or .zst: Arrow compresses inside the file, see compression",
        ));
    }
    Ok(Writing { place, format })
}
