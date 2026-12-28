//! The settings, as users write them.

use crate::sink::Format;
use elver_files::settings::{parse, Compress, Find, Place, Writing};
use elver_sdk::protocol::{Setting, SettingKind};
use elver_sdk::{Error, Result};
use serde::Deserialize;
use serde_json::Value;

pub const ENDINGS: [&str; 1] = [".avro"];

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
    let which = Find::which("data/orders-*.avro").into_iter().map(|s| match s.name.as_str() {
        "path" => {
            let help = "a file, a folder, or a pattern like data/orders-*.avro; .gz and .zst \
                        files work too. Also s3://, gs:// and az:// or one file at https:// \
                        (beta, except RustFS and MinIO)";
            Setting::required("path", SettingKind::Text, help)
        }
        _ => s,
    });
    which.chain(key).chain([nanoseconds]).collect()
}

pub fn sink_settings() -> Vec<Setting> {
    let own = vec![
        Place::path(".avro"),
        Setting::optional(
            "compression",
            choice(&["zstd", "snappy", "deflate", "bzip2", "xz", "none"]),
            "of the blocks inside the file",
        )
        .default("zstd"),
        Setting::optional("block_rows", SettingKind::Int, "most rows in one block")
            .default(100_000)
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

/// The codec of the blocks in a file, as users name it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Codec {
    Zstd,
    Snappy,
    Deflate,
    Bzip2,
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
            Codec::Bzip2 => Some("bzip2"),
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
            Some("bzip2") => Some(Codec::Bzip2),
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
    // Files are never compressed as a whole.
    let mut config = config.clone();
    if let Some(all) = config.as_object_mut() {
        all.remove("compression");
    }
    let place = Place::new(&config, &ENDINGS)?;
    if place.compression != Compress::None {
        return Err(Error::config(
            "path cannot end in .gz or .zst: Avro compresses inside the file, see compression",
        ));
    }
    Ok(Writing { place, format })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codecs_by_name() {
        for codec in
            [Codec::Zstd, Codec::Snappy, Codec::Deflate, Codec::Bzip2, Codec::Xz, Codec::None]
        {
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
