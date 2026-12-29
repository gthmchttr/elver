//! The settings, as users write them.

use crate::sink::Format;
use elver_files::settings::{parse, Place, Writing};
use elver_files::typed;
use elver_sdk::protocol::{Setting, SettingKind};
use elver_sdk::Result;
use serde::Deserialize;
use serde_json::Value;

pub const ENDINGS: [&str; 1] = [".avro"];

fn choice(options: &[&str]) -> SettingKind {
    SettingKind::Choice { options: options.iter().map(|o| o.to_string()).collect() }
}

pub fn source_settings() -> Vec<Setting> {
    let path = "a file, a folder, or a pattern like data/orders-*.avro; .gz and .zst files work \
                too. Also s3://, gs:// and az:// or one file at https:// (beta, except RustFS and \
                MinIO)";
    typed::source_settings("data/orders-*.avro", Some(path))
}

pub fn sink_settings() -> Vec<Setting> {
    let own = vec![
        Place::path(".avro"),
        Setting::optional(
            "compression",
            choice(&["snappy", "zstd", "deflate", "xz", "none"]),
            "of the blocks inside the file",
        )
        .default("snappy"),
        Setting::optional("block_rows", SettingKind::Int, "most rows in one block")
            .default(100_000)
            .at_least(1),
    ];
    [own, Place::layout()].concat()
}

/// The codec of the blocks in a file, as users name it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Codec {
    Zstd,
    Snappy,
    Deflate,
    Xz,
    None,
}

impl Codec {
    /// The name in the file header, `None` for no compression.
    pub fn header_name(self) -> Option<&'static str> {
        match self {
            Codec::Zstd => Some("zstandard"),
            Codec::Snappy => Some("snappy"),
            Codec::Deflate => Some("deflate"),
            Codec::Xz => Some("xz"),
            Codec::None => None,
        }
    }

    pub fn of_header(name: Option<&str>) -> Option<Self> {
        match name {
            None | Some("null") => Some(Codec::None),
            Some("zstandard") => Some(Codec::Zstd),
            Some("snappy") => Some(Codec::Snappy),
            Some("deflate") => Some(Codec::Deflate),
            Some("xz") => Some(Codec::Xz),
            _ => None,
        }
    }

    pub fn library(self) -> apache_avro::Codec {
        use std::str::FromStr;
        apache_avro::Codec::from_str(self.header_name().unwrap_or("null"))
            .expect("a codec this connector names")
    }
}

pub fn sink(config: &Value) -> Result<Writing<Format>> {
    #[derive(Deserialize)]
    struct Raw {
        compression: Codec,
        block_rows: usize,
    }
    let raw: Raw = parse(config)?;
    let format = Format { codec: raw.compression, block_rows: raw.block_rows };
    let place = typed::place(config, &ENDINGS, "Avro")?;
    Ok(Writing { place, format })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codecs_by_name() {
        for codec in [Codec::Zstd, Codec::Snappy, Codec::Deflate, Codec::Xz, Codec::None] {
            assert_eq!(Codec::of_header(codec.header_name()), Some(codec));
            let _ = codec.library();
        }
        assert_eq!(Codec::of_header(Some("null")), Some(Codec::None));
        assert_eq!(Codec::of_header(Some("lz4")), None);
    }

    #[test]
    fn settings_are_described() {
        assert!(source_settings().iter().any(|s| s.name == "nanoseconds"));
        assert!(sink_settings().iter().any(|s| s.name == "block_rows"));
        let config =
            serde_json::json!({"path": "t.avro.gz", "compression": "zstd", "block_rows": 10});
        assert!(sink(&config).is_err());
    }
}
