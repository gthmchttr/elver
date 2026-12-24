//! Postgres' own form of decimal numbers: groups of four digits.

use elver_sdk::{Error, Result};

const POSITIVE: u16 = 0;
const NEGATIVE: u16 = 0x4000;
const NAN: u16 = 0xC000;
const INFINITY: u16 = 0xD000;
const MINUS_INFINITY: u16 = 0xF000;

struct Parts<'a> {
    /// Position of the first group: its value is worth 10000 to this power.
    weight: i16,
    sign: u16,
    /// Digits after the decimal point, including zeros at the end.
    scale: u16,
    groups: &'a [u8],
}

fn parts(value: &[u8]) -> Result<Parts<'_>> {
    let bad = || Error::fatal("the server sent an unreadable number");
    let (head, groups) = value.split_first_chunk::<8>().ok_or_else(bad)?;
    let word = |i: usize| u16::from_be_bytes([head[i], head[i + 1]]);
    if groups.len() != usize::from(word(0)) * 2 {
        return Err(bad());
    }
    Ok(Parts { weight: word(2) as i16, sign: word(4), scale: word(6), groups })
}

fn special(sign: u16) -> Option<&'static str> {
    match sign {
        NAN => Some("NaN"),
        INFINITY => Some("Infinity"),
        MINUS_INFINITY => Some("-Infinity"),
        _ => None,
    }
}

/// The number times ten to the power of `scale`. `None` if it is not finite.
pub fn to_unscaled(value: &[u8], scale: i8) -> Result<Option<i128>> {
    let p = parts(value)?;
    if special(p.sign).is_some() {
        return Ok(None);
    }
    let bad = || Error::fatal("the server sent a number that is too long for its column");
    let mut groups = p.groups.as_chunks::<2>().0.iter().map(|g| u16::from_be_bytes(*g));
    let last = groups.next_back().unwrap_or(0);
    let mut n: i128 = 0;
    for group in groups {
        n = n.checked_mul(10_000).and_then(|n| n.checked_add(group.into())).ok_or_else(bad)?;
    }
    // How many digits everything must move, to the left if positive.
    let power = (i32::from(p.weight) + 1 - (p.groups.len() / 2) as i32) * 4 + i32::from(scale);
    let ten =
        |power: i32| u32::try_from(power).ok().and_then(|p| 10i128.checked_pow(p)).ok_or_else(bad);
    if p.groups.is_empty() {
        return Ok(Some(0));
    }
    // The zeros at the end of the last group may be too many for an i128, so they go first.
    let (factor, last) = match power {
        0.. => (ten(power + 4), i128::from(last).checked_mul(ten(power)?).ok_or_else(bad)?),
        _ if i128::from(last) % ten(-power)? == 0 => {
            (ten(power + 4), i128::from(last) / ten(-power)?)
        }
        _ => return Err(bad()),
    };
    if n != 0 {
        n = n.checked_mul(factor?).ok_or_else(bad)?;
    }
    n = n.checked_add(last).ok_or_else(bad)?;
    Ok(Some(if p.sign == NEGATIVE { -n } else { n }))
}

/// Appends the number exactly as Postgres prints it.
pub fn to_text(value: &[u8], out: &mut String) -> Result<()> {
    use std::fmt::Write;
    let p = parts(value)?;
    if let Some(name) = special(p.sign) {
        out.push_str(name);
        return Ok(());
    }
    if p.sign == NEGATIVE {
        out.push('-');
    }
    let count = (p.groups.len() / 2) as i32;
    let group = |i: i32| match (0..count).contains(&i) {
        true => u16::from_be_bytes([p.groups[i as usize * 2], p.groups[i as usize * 2 + 1]]),
        false => 0,
    };
    let weight = i32::from(p.weight);
    if weight < 0 {
        out.push('0');
    }
    for i in 0..=weight {
        let _ = if i == 0 { write!(out, "{}", group(i)) } else { write!(out, "{:04}", group(i)) };
    }
    if p.scale > 0 {
        out.push('.');
        let end = out.len() + usize::from(p.scale);
        let mut i = weight + 1;
        while out.len() < end {
            let _ = write!(out, "{:04}", group(i));
            i += 1;
        }
        out.truncate(end);
    }
    Ok(())
}

fn put(out: &mut Vec<u8>, groups: &[u16], weight: i32, sign: u16, scale: u16) -> Option<()> {
    // Neither side may start or end with a group of zeros.
    let first = groups.iter().position(|g| *g != 0).unwrap_or(groups.len());
    let last = groups.iter().rposition(|g| *g != 0).map_or(first, |i| i + 1);
    let kept = &groups[first..last];
    let (weight, sign) = if kept.is_empty() { (0, sign) } else { (weight - first as i32, sign) };
    let head = [
        u16::try_from(kept.len()).ok()?,
        i16::try_from(weight).ok()? as u16,
        // Zero has no sign.
        if kept.is_empty() && sign == NEGATIVE { POSITIVE } else { sign },
        scale,
    ];
    out.extend((8 + kept.len() as u32 * 2).to_be_bytes());
    head.iter().chain(kept).for_each(|word| out.extend(word.to_be_bytes()));
    Some(())
}

/// Appends a decimal with its length, as a field of a binary `COPY`.
pub fn from_unscaled(value: i128, scale: i8, out: &mut Vec<u8>) {
    let sign = if value < 0 { NEGATIVE } else { POSITIVE };
    let mut rest = value.unsigned_abs();
    // The number of digits below the point must be a multiple of four.
    let shift = i32::from(scale).rem_euclid(4);
    let below = (i32::from(scale) + (4 - shift) % 4) / 4;
    let mut groups = [0u16; 12];
    let mut at = groups.len();
    if shift != 0 {
        // The lowest group holds fewer digits: take those and move them up.
        let (unit, up) = (10u128.pow(shift as u32), 10u16.pow(4 - shift as u32));
        at -= 1;
        groups[at] = (rest % unit) as u16 * up;
        rest /= unit;
    }
    while rest > 0 {
        at -= 1;
        // Numbers that fit do not need 128-bit division, which is several times slower.
        if let Ok(small) = u64::try_from(rest) {
            groups[at] = (small % 10_000) as u16;
            rest = u128::from(small / 10_000);
        } else {
            groups[at] = (rest % 10_000) as u16;
            rest /= 10_000;
        }
    }
    let weight = (groups.len() - at) as i32 - below - 1;
    // Twelve groups are far from any limit.
    let _ = put(out, &groups[at..], weight, sign, scale.max(0) as u16);
}

/// Appends exact decimal text with its length, as a field of a binary `COPY`, or says why it cannot.
pub fn from_text(text: &str, out: &mut Vec<u8>) -> Result<(), &'static str> {
    const NOT_A_NUMBER: &str = "is not a number";
    const TOO_LONG: &str = "is a number with more digits than Postgres can store";
    let (negative, digits) = match text.as_bytes() {
        [b'-', rest @ ..] => (true, rest),
        [b'+', rest @ ..] => (false, rest),
        all => (false, all),
    };
    if digits.first().is_some_and(u8::is_ascii_alphabetic) {
        let is = |names: &[&str]| names.iter().any(|n| n.as_bytes().eq_ignore_ascii_case(digits));
        let sign = match negative {
            _ if is(&["nan"]) => NAN,
            true if is(&["infinity", "inf"]) => MINUS_INFINITY,
            false if is(&["infinity", "inf"]) => INFINITY,
            _ => return Err(NOT_A_NUMBER),
        };
        return put(out, &[], 0, sign, 0).ok_or(TOO_LONG);
    }
    let (digits, exponent) = match digits.iter().position(|b| matches!(b, b'e' | b'E')) {
        Some(at) => {
            let exponent = std::str::from_utf8(&digits[at + 1..]).ok().and_then(|e| e.parse().ok());
            (&digits[..at], exponent.unwrap_or(i32::MAX))
        }
        None => (digits, 0),
    };
    if exponent == i32::MAX {
        return Err(NOT_A_NUMBER);
    }
    if exponent.unsigned_abs() > 200_000 || digits.len() > 200_000 {
        return Err(TOO_LONG);
    }
    let point = digits.iter().position(|b| *b == b'.').unwrap_or(digits.len());
    let whole = &digits[..point];
    let fraction = digits.get(point + 1..).unwrap_or_default();
    if whole.is_empty() && fraction.is_empty()
        || !whole.iter().chain(fraction).all(u8::is_ascii_digit)
    {
        return Err(NOT_A_NUMBER);
    }
    // Digits before the decimal point, once the exponent is applied.
    let above = whole.len() as i32 + exponent;
    let scale = (fraction.len() as i32 - exponent).max(0);
    let mut groups = Vec::with_capacity((whole.len() + fraction.len()) / 4 + 2);
    let (mut group, mut left) = (0u16, above.rem_euclid(4));
    if left == 0 {
        left = 4;
    }
    let weight = (above - left) / 4;
    for digit in whole.iter().chain(fraction) {
        group = group * 10 + u16::from(digit - b'0');
        left -= 1;
        if left == 0 {
            groups.push(group);
            (group, left) = (0, 4);
        }
    }
    if left < 4 {
        groups.push(group * 10u16.pow(left as u32));
    }
    let sign = if negative { NEGATIVE } else { POSITIVE };
    // The format has 14 bits for it.
    let scale = u16::try_from(scale).ok().filter(|s| *s < 1 << 14).ok_or(TOO_LONG)?;
    put(out, &groups, weight, sign, scale).ok_or(TOO_LONG)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(field: &[u8]) -> String {
        let mut out = String::new();
        to_text(&field[4..], &mut out).unwrap();
        out
    }

    #[test]
    fn text_survives_both_ways() {
        for s in [
            "0",
            "1",
            "-1",
            "10000",
            "9999",
            "12345678",
            "0.1",
            "0.0001",
            "0.00001",
            "-0.5",
            "1.50",
            "100000000",
            "0.00000000000000000001",
            "1234567890123456789012345678901234567890.0001",
            "NaN",
            "Infinity",
            "-Infinity",
            "0.00",
            "100.000",
        ] {
            let mut out = vec![];
            from_text(s, &mut out).unwrap();
            assert_eq!(text(&out), s);
            assert_eq!(out.len() - 4, u32::from_be_bytes(out[..4].try_into().unwrap()) as usize);
        }
        for (s, shown) in
            [("1e3", "1000"), ("-1.5E-3", "-0.0015"), ("+7", "7"), (".5", "0.5"), ("-0", "0")]
        {
            let mut out = vec![];
            from_text(s, &mut out).unwrap();
            assert_eq!(text(&out), shown);
        }
        for s in ["", "-", ".", "1a", "0x10", "1 ", "1e", "1e999999999"] {
            assert!(from_text(s, &mut vec![]).is_err(), "{s:?}");
        }
    }

    #[test]
    fn unscaled_numbers_survive_both_ways() {
        let largest = 10i128.pow(38) - 1;
        for scale in 0..=38i8 {
            for value in
                [0, 1, -1, 9, 10_000, 99_999, 123_456_789, -largest, largest, 10i128.pow(37)]
            {
                let mut out = vec![];
                from_unscaled(value, scale, &mut out);
                assert_eq!(to_unscaled(&out[4..], scale).unwrap(), Some(value), "scale {scale}");
                let digits = format!("{:0>1$}", value.unsigned_abs(), scale as usize + 1);
                let (whole, fraction) = digits.split_at(digits.len() - scale as usize);
                let sign = if value < 0 { "-" } else { "" };
                let dot = if scale == 0 { "" } else { "." };
                assert_eq!(text(&out), format!("{sign}{whole}{dot}{fraction}"));
            }
        }
        let mut out = vec![];
        from_unscaled(12, -3, &mut out);
        assert_eq!(text(&out), "12000");
    }

    #[test]
    fn digits_are_never_dropped() {
        let mut out = vec![];
        from_text("1.25", &mut out).unwrap();
        assert!(to_unscaled(&out[4..], 1).is_err());
        assert_eq!(to_unscaled(&out[4..], 3).unwrap(), Some(1250));
    }
}
