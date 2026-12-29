//! The settings, as users write them.

use crate::sink::{Format, Kind};
use elver_files::settings::{parse, Place, Writing};
use elver_files::typed;
use elver_sdk::protocol::{Setting, SettingKind};
use elver_sdk::Result;
use serde::Deserialize;
use serde_json::Value;

pub const ENDINGS: [&str; 3] = [".arrow", ".ipc", ".feather"];

fn choice(options: &[&str]) -> SettingKind {
    SettingKind::Choice { options: options.iter().map(|o| o.to_string()).collect() }
}

pub fn source_settings() -> Vec<Setting> {
    // Whole-file compression is refused: IPC compresses inside the file.
    let path = "a file, a folder, or a pattern like data/orders-*.arrow; also s3://, gs:// and \
                az:// or one file at https:// (beta, except RustFS and MinIO)";
    typed::source_settings("data/orders-*.arrow", Some(path))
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
    let place = typed::place(config, &ENDINGS, "Arrow")?;
    Ok(Writing { place, format })
}
