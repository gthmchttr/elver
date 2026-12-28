//! Deterministic values. A value is a pure function of the seed, the stream, the row, the
//! generation (0 as first generated, more for a resumed update) and the column, so partitions,
//! parallelism and reruns can never change the data, and one column can be generated on its own
//! for a cursor bound or a window filter.

use crate::config::{Column, Faker, Gen, SourceConfig, Value};
use elver_sdk::protocol::{ColumnType, CursorValue};
use fake::faker::address::raw::{BuildingNumber, CityName, CountryName, PostCode, StreetName};
use fake::faker::company::raw::CompanyName;
use fake::faker::internet::raw::{SafeEmail, Username};
use fake::faker::job::raw::Title;
use fake::faker::lorem::raw::{Sentence, Words};
use fake::faker::name::raw::{FirstName, LastName, Name};
use fake::faker::phone_number::raw::PhoneNumber;
use fake::locales::EN;
use fake::Fake;
use std::cmp::Ordering;
use std::convert::Infallible;

/// SplitMix64 finaliser over the bytes, seeded. Not cryptographic; it only has to spread well.
pub fn hash64(bytes: &[u8], seed: u64) -> u64 {
    let mut z = seed ^ 0x9e37_79b9_7f4a_7c15;
    for chunk in bytes.chunks(8) {
        let mut buf = [0u8; 8];
        buf[..chunk.len()].copy_from_slice(chunk);
        z = splitmix(z ^ u64::from_le_bytes(buf));
    }
    splitmix(z ^ bytes.len() as u64)
}

pub fn splitmix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// xoshiro256**, seeded from one hash. Small, fast, and good enough for fake data; the faker
/// crate draws from it through `rand`'s traits.
pub struct Rng([u64; 4]);

impl Rng {
    pub fn seeded(seed: u64) -> Self {
        let mut state = [0; 4];
        let mut z = seed;
        for slot in &mut state {
            z = splitmix(z);
            *slot = z;
        }
        Self(state)
    }

    pub fn next(&mut self) -> u64 {
        let result = (self.0[1].wrapping_mul(5)).rotate_left(7).wrapping_mul(9);
        let t = self.0[1] << 17;
        self.0[2] ^= self.0[0];
        self.0[3] ^= self.0[1];
        self.0[1] ^= self.0[2];
        self.0[0] ^= self.0[3];
        self.0[2] ^= t;
        self.0[3] = self.0[3].rotate_left(45);
        result
    }

    /// Uniform in `0..n`, by rejection so small ranges are not biased.
    pub fn below(&mut self, n: u128) -> u128 {
        debug_assert!(n > 0);
        if n <= u128::from(u64::MAX) {
            let n = n as u64;
            let zone = u64::MAX - u64::MAX % n;
            loop {
                let v = self.next();
                if v < zone {
                    return u128::from(v % n);
                }
            }
        }
        let hi = u128::from(self.next()) << 64 | u128::from(self.next());
        hi % n
    }

    pub fn unit(&mut self) -> f64 {
        // 53 bits, as f64 mantissas hold.
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

impl fake::rand::TryRng for Rng {
    type Error = Infallible;
    fn try_next_u32(&mut self) -> Result<u32, Infallible> {
        Ok(self.next() as u32)
    }
    fn try_next_u64(&mut self) -> Result<u64, Infallible> {
        Ok(self.next())
    }
    fn try_fill_bytes(&mut self, dst: &mut [u8]) -> Result<(), Infallible> {
        for chunk in dst.chunks_mut(8) {
            let bytes = self.next().to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
        Ok(())
    }
}

fn cell_seed(cfg: &SourceConfig, stream: &str, row: u64, generation: u64, column: usize) -> u64 {
    let mut z = splitmix(cfg.seed as u64 ^ 0x7379_6e74_6865_7469);
    z = hash64(stream.as_bytes(), z);
    z = splitmix(z ^ row.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    z = splitmix(z ^ generation.wrapping_mul(0xc2b2_ae3d_27d4_eb4f));
    splitmix(z ^ (column as u64).wrapping_mul(0x1656_6679_19e3_779f))
}

/// The value of one cell. `generation` is 0 as first generated; a resumed update regenerates the
/// row with a higher generation, so its values change while its key does not.
pub fn value(cfg: &SourceConfig, stream: &str, row: u64, generation: u64, column: usize) -> Value {
    let col = &cfg.columns[column];
    let mut rng = Rng::seeded(cell_seed(cfg, stream, row, generation, column));
    if col.null_rate > 0.0 && rng.unit() < col.null_rate {
        return Value::Null;
    }
    generate(col, row, &mut rng)
}

fn generate(col: &Column, row: u64, rng: &mut Rng) -> Value {
    match &col.gen {
        Gen::Sequence { start, step } => {
            let v = start + step * i128::from(row);
            typed_int(&col.ty, v)
        }
        Gen::UniformInt { lo, hi } => {
            let span = (hi - lo + 1) as u128;
            typed_int(&col.ty, lo + rng.below(span) as i128)
        }
        Gen::UniformFloat { lo, hi } => Value::Float(lo + (hi - lo) * rng.unit()),
        Gen::Choice { values, weights } => {
            let total: u64 = weights.iter().sum();
            let mut pick = rng.below(u128::from(total)) as u64;
            for (value, weight) in values.iter().zip(weights) {
                if pick < *weight {
                    return value.clone();
                }
                pick -= weight;
            }
            values[values.len() - 1].clone()
        }
        Gen::Constant(value) => value.clone(),
        Gen::Probability(p) => Value::Bool(rng.unit() < *p),
        Gen::Faker(kind) => Value::Text(faker(*kind, rng)),
        Gen::Uuid => {
            let mut bytes = [0u8; 16];
            bytes[..8].copy_from_slice(&rng.next().to_le_bytes());
            bytes[8..].copy_from_slice(&rng.next().to_le_bytes());
            // Version 4, variant 1, as a generated uuid should look.
            bytes[6] = (bytes[6] & 0x0f) | 0x40;
            bytes[8] = (bytes[8] & 0x3f) | 0x80;
            match col.ty {
                ColumnType::Text => Value::Text(uuid_text(&bytes)),
                _ => Value::Uuid(bytes),
            }
        }
        Gen::Binary { len } => {
            let mut bytes = vec![0u8; *len];
            for chunk in bytes.chunks_mut(8) {
                let drawn = rng.next().to_le_bytes();
                chunk.copy_from_slice(&drawn[..chunk.len()]);
            }
            Value::Binary(bytes)
        }
        Gen::Json => Value::Text(
            serde_json::json!({
                "row": row,
                "value": (rng.unit() * 1_000_000.0).round() / 1000.0,
                "label": faker(Faker::Words, rng),
            })
            .to_string(),
        ),
    }
}

/// A whole number in the column's own units, as that column's value.
fn typed_int(ty: &ColumnType, v: i128) -> Value {
    match ty {
        ColumnType::Decimal { .. } => Value::Decimal(v),
        ColumnType::NumericText => Value::Text(decimal_text(v, 6)),
        ColumnType::Date => Value::Date(v as i32),
        ColumnType::Time => Value::Time(v as i64),
        ColumnType::Timestamp { .. } => Value::Timestamp(v as i64),
        _ => Value::Int(v),
    }
}

fn faker(kind: Faker, rng: &mut Rng) -> String {
    match kind {
        Faker::Name => Name(EN).fake_with_rng(rng),
        Faker::FirstName => FirstName(EN).fake_with_rng(rng),
        Faker::LastName => LastName(EN).fake_with_rng(rng),
        Faker::Email => SafeEmail(EN).fake_with_rng(rng),
        Faker::Username => Username(EN).fake_with_rng(rng),
        Faker::City => CityName(EN).fake_with_rng(rng),
        Faker::Country => CountryName(EN).fake_with_rng(rng),
        Faker::Company => CompanyName(EN).fake_with_rng(rng),
        Faker::Address => {
            let number: String = BuildingNumber(EN).fake_with_rng(rng);
            let street: String = StreetName(EN).fake_with_rng(rng);
            let city: String = CityName(EN).fake_with_rng(rng);
            let postcode: String = PostCode(EN).fake_with_rng(rng);
            format!("{number} {street}, {city} {postcode}")
        }
        Faker::Postcode => PostCode(EN).fake_with_rng(rng),
        Faker::Phone => PhoneNumber(EN).fake_with_rng(rng),
        Faker::Job => Title(EN).fake_with_rng(rng),
        Faker::Words => Words(EN, 2..5).fake_with_rng::<Vec<String>, _>(rng).join(" "),
        Faker::Sentence => Sentence(EN, 4..10).fake_with_rng(rng),
    }
}

pub fn uuid_text(bytes: &[u8; 16]) -> String {
    let hex: Vec<String> = bytes.iter().map(|b| format!("{b:02x}")).collect();
    let h = hex.concat();
    format!("{}-{}-{}-{}-{}", &h[0..8], &h[8..12], &h[12..16], &h[16..20], &h[20..32])
}

/// A scaled decimal as exact text, with exactly `scale` digits after the point where it has one.
pub fn decimal_text(scaled: i128, scale: i8) -> String {
    let sign = if scaled < 0 { "-" } else { "" };
    let digits = scaled.unsigned_abs().to_string();
    match scale {
        s if s > 0 => {
            let s = s as usize;
            let digits = format!("{digits:0>width$}", width = s + 1);
            let (whole, part) = digits.split_at(digits.len() - s);
            format!("{sign}{whole}.{part}")
        }
        0 => format!("{sign}{digits}"),
        s => format!("{sign}{digits}{}", "0".repeat((-s) as usize)),
    }
}

/// The cursor value of a generated cell, if its type can be a cursor.
pub fn cursor_value(col: &Column, value: &Value) -> Option<CursorValue> {
    Some(match (value, &col.ty) {
        (Value::Int(v), _) => CursorValue::Int(*v as i64),
        (Value::Date(v), _) => CursorValue::Date(*v),
        (Value::Timestamp(v), ColumnType::Timestamp { utc }) => {
            CursorValue::TimestampMicros { micros: *v, utc: *utc }
        }
        (Value::Decimal(v), ColumnType::Decimal { scale, .. }) => {
            CursorValue::Decimal(decimal_text(*v, *scale))
        }
        (Value::Text(v), ColumnType::NumericText) => CursorValue::Decimal(v.clone()),
        (Value::Text(v), ColumnType::Text) => CursorValue::Text(v.clone()),
        _ => return None,
    })
}

/// How two cursor values order, where they can be compared at all.
pub fn cursor_cmp(a: &CursorValue, b: &CursorValue) -> Option<Ordering> {
    use CursorValue::*;
    Some(match (a, b) {
        (Int(x), Int(y)) => x.cmp(y),
        (Date(x), Date(y)) => x.cmp(y),
        (TimestampMicros { micros: x, .. }, TimestampMicros { micros: y, .. }) => x.cmp(y),
        (Text(x), Text(y)) => x.cmp(y),
        (Decimal(x), Decimal(y)) => decimal_cmp(x, y)?,
        _ => return None,
    })
}

/// Exact decimal text compared as a number, never through a float.
pub fn decimal_cmp(a: &str, b: &str) -> Option<Ordering> {
    let parse = |s: &str| {
        let (sign, s) = match s.strip_prefix('-') {
            Some(rest) => (-1i32, rest),
            None => (1, s.strip_prefix('+').unwrap_or(s)),
        };
        let (whole, part) = s.split_once('.').unwrap_or((s, ""));
        if whole.is_empty() && part.is_empty() {
            return None;
        }
        if !whole.bytes().all(|c| c.is_ascii_digit()) || !part.bytes().all(|c| c.is_ascii_digit()) {
            return None;
        }
        let whole = whole.trim_start_matches('0');
        let zero = whole.is_empty() && part.bytes().all(|c| c == b'0');
        Some((if zero { 0 } else { sign }, whole.to_string(), part.to_string()))
    };
    let (sa, wa, pa) = parse(a)?;
    let (sb, wb, pb) = parse(b)?;
    if sa != sb {
        return Some(sa.cmp(&sb));
    }
    if sa == 0 {
        return Some(Ordering::Equal);
    }
    let ord = wa.len().cmp(&wb.len()).then_with(|| wa.cmp(&wb)).then_with(|| {
        let width = pa.len().max(pb.len());
        format!("{pa:0<width$}").cmp(&format!("{pb:0<width$}"))
    });
    Some(if sa < 0 { ord.reverse() } else { ord })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::parse_source;
    use serde_json::json;

    fn cfg() -> SourceConfig {
        parse_source(&json!({"rows": 100, "seed": 7})).unwrap()
    }

    #[test]
    fn values_are_deterministic_and_generation_changes_them() {
        let cfg = cfg();
        for column in 0..cfg.columns.len() {
            let a = value(&cfg, "generated", 42, 0, column);
            assert_eq!(a, value(&cfg, "generated", 42, 0, column));
            if cfg.columns[column].name != "id" {
                // A bool may coincide once; over rows, a new generation or stream changes most.
                let changed = (0..50)
                    .filter(|&row| {
                        value(&cfg, "generated", row, 0, column)
                            != value(&cfg, "generated", row, 1, column)
                    })
                    .count();
                assert!(changed > 10, "column {column} changed {changed} of 50");
                let changed = (0..50)
                    .filter(|&row| {
                        value(&cfg, "generated", row, 0, column)
                            != value(&cfg, "other", row, 0, column)
                    })
                    .count();
                assert!(changed > 10, "column {column} changed {changed} of 50 by stream");
            }
        }
        // The key never changes with the generation: an update is the same row.
        assert_eq!(value(&cfg, "generated", 42, 0, 0), Value::Int(43));
        assert_eq!(value(&cfg, "generated", 42, 9, 0), Value::Int(43));
    }

    #[test]
    fn faker_values_look_like_what_they_are() {
        let cfg = cfg();
        let email = value(&cfg, "generated", 1, 0, 2);
        let Value::Text(email) = email else { panic!("email is text") };
        assert!(email.contains('@'), "{email}");
        let name = value(&cfg, "generated", 1, 0, 1);
        assert!(matches!(name, Value::Text(ref s) if s.contains(' ')), "{name:?}");
    }

    #[test]
    fn decimals_and_dates_format_exactly() {
        assert_eq!(decimal_text(12_345, 2), "123.45");
        assert_eq!(decimal_text(-5, 2), "-0.05");
        assert_eq!(decimal_text(12, -2), "1200");
        assert_eq!(decimal_cmp("1.50", "1.5"), Some(Ordering::Equal));
        assert_eq!(decimal_cmp("-2", "1"), Some(Ordering::Less));
        assert_eq!(decimal_cmp("10.1", "9.9"), Some(Ordering::Greater));
        assert_eq!(decimal_cmp("0.001", "0.0009"), Some(Ordering::Greater));
    }

    #[test]
    fn rng_is_uniform_enough_and_bounded() {
        let mut rng = Rng::seeded(3);
        let mut buckets = [0; 10];
        for _ in 0..100_000 {
            buckets[rng.below(10) as usize] += 1;
        }
        assert!(buckets.iter().all(|n| (9_000..11_000).contains(n)), "{buckets:?}");
        assert!((0.0..1.0).contains(&rng.unit()));
    }
}

#[cfg(test)]
mod more_tests {
    use super::*;
    use crate::config::parse_source;
    use serde_json::json;

    #[test]
    fn every_faker_kind_makes_text() {
        for kind in [
            "name",
            "first_name",
            "last_name",
            "email",
            "username",
            "city",
            "country",
            "company",
            "address",
            "postcode",
            "phone",
            "job",
            "words",
            "sentence",
        ] {
            let cfg = parse_source(&json!({"columns": [
                {"name": "a", "type": "text", "generate": kind}
            ]}))
            .unwrap();
            let Value::Text(text) = value(&cfg, "s", 3, 0, 0) else { panic!("{kind}") };
            assert!(!text.is_empty(), "{kind}");
            assert_eq!(Value::Text(text.clone()), value(&cfg, "s", 3, 0, 0), "{kind}");
        }
    }

    #[test]
    fn cursor_values_and_ordering() {
        let cfg = parse_source(&json!({"columns": [
            {"name": "d", "type": "date"},
            {"name": "t", "type": "timestamptz"},
            {"name": "m", "type": "decimal(9,2)"},
            {"name": "n", "type": "numeric"},
            {"name": "s", "type": "text"}
        ]}))
        .unwrap();
        for column in 0..5 {
            let cell = value(&cfg, "s", 1, 0, column);
            let cursor = cursor_value(&cfg.columns[column], &cell).unwrap();
            assert_eq!(cursor_cmp(&cursor, &cursor), Some(Ordering::Equal));
        }
        assert_eq!(cursor_cmp(&CursorValue::Int(1), &CursorValue::Text("a".into())), None);
        assert_eq!(decimal_cmp("x", "1"), None);
        assert_eq!(decimal_cmp("0.00", "-0"), Some(Ordering::Equal));
        assert_eq!(decimal_cmp("-10", "-9"), Some(Ordering::Less));
        assert_eq!(uuid_text(&[0; 16]), "00000000-0000-0000-0000-000000000000");
    }

    #[test]
    fn rng_edges() {
        let mut rng = Rng::seeded(9);
        assert!(rng.below(u128::MAX) < u128::MAX);
        assert_eq!(rng.below(1), 0);
        let mut bytes = [0u8; 13];
        fake::rand::TryRng::try_fill_bytes(&mut rng, &mut bytes).unwrap();
        assert!(bytes.iter().any(|b| *b != 0));
        assert_ne!(fake::rand::TryRng::try_next_u32(&mut rng).unwrap(), 0);
        assert_ne!(fake::rand::TryRng::try_next_u64(&mut rng).unwrap(), 0);
    }
}
