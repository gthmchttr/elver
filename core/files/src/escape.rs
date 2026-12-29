//! Text in quotes with backslashes, as JSON writes it.

const LOW: u64 = 0x7F7F_7F7F_7F7F_7F7F;
const ONES: u64 = 0x0101_0101_0101_0101;

/// The first quote, backslash or control character from `at` on, looking at eight bytes at a time.
#[inline]
pub fn special(buf: &[u8], mut at: usize) -> Option<usize> {
    let zero = |y: u64| !(((y & LOW) + LOW) | y | LOW);
    while let Some(part) = buf.get(at..).and_then(|b| b.first_chunk::<8>()) {
        let x = u64::from_le_bytes(*part);
        // The top bit of each byte that is `"`, `\`, or below 0x20.
        let hit = zero(x ^ (ONES * u64::from(b'"')))
            | zero(x ^ (ONES * u64::from(b'\\')))
            | zero(x & (ONES * 0xE0));
        if hit != 0 {
            return Some(at + hit.trailing_zeros() as usize / 8);
        }
        at += 8;
    }
    let rest = buf.get(at..)?;
    rest.iter().position(|b| matches!(b, b'"' | b'\\' | 0..=0x1f)).map(|i| at + i)
}

/// Appends text in quotes.
pub fn quoted(text: &[u8], out: &mut Vec<u8>) {
    out.push(b'"');
    let mut from = 0;
    while let Some(at) = special(text, from) {
        out.extend_from_slice(&text[from..at]);
        match text[at] {
            c @ (b'"' | b'\\') => out.extend([b'\\', c]),
            b'\n' => out.extend(b"\\n"),
            b'\r' => out.extend(b"\\r"),
            b'\t' => out.extend(b"\\t"),
            c => out.extend(format!("\\u{c:04x}").as_bytes()),
        }
        from = at + 1;
    }
    out.extend_from_slice(&text[from..]);
    out.push(b'"');
}

/// Replaces the escapes in a string whose escapes were checked, see [`escape`]. It fails for half
/// of a pair, which stands for no character.
pub fn unescape(raw: &[u8], out: &mut Vec<u8>) -> Result<(), &'static str> {
    const HALF: &str = "a \\u escape that is only half a character";
    out.clear();
    let mut rest = raw;
    let hex = |b: &[u8]| {
        let digits = std::str::from_utf8(b.get(..4)?).ok()?;
        u32::from_str_radix(digits, 16).ok()
    };
    while let Some(at) = memchr::memchr(b'\\', rest) {
        out.extend_from_slice(&rest[..at]);
        let (escape, after) = (rest[at + 1], &rest[at + 2..]);
        rest = after;
        out.push(match escape {
            b'b' => 8,
            b'f' => 12,
            b'n' => b'\n',
            b'r' => b'\r',
            b't' => b'\t',
            b'u' => {
                let mut code = hex(after).ok_or(HALF)?;
                rest = &after[4..];
                if (0xD800..0xDC00).contains(&code) {
                    let low = rest.strip_prefix(b"\\u").and_then(hex).ok_or(HALF)?;
                    let low = low.checked_sub(0xDC00).filter(|l| *l < 0x400).ok_or(HALF)?;
                    code = 0x10000 + ((code - 0xD800) << 10) + low;
                    rest = &rest[6..];
                }
                let c = char::from_u32(code).ok_or(HALF)?;
                out.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes());
                continue;
            }
            other => other,
        });
    }
    out.extend_from_slice(rest);
    Ok(())
}

/// How many bytes the escape at `at`, a backslash, takes. `None` if the buffer ends inside it.
#[inline]
pub fn escape(buf: &[u8], at: usize) -> Option<Result<usize, &'static str>> {
    Some(match buf.get(at + 1)? {
        b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => Ok(2),
        b'u' => {
            let digits = &buf[at + 2..buf.len().min(at + 6)];
            if digits.iter().all(u8::is_ascii_hexdigit) {
                Ok(2 + digits.len())
            } else {
                Err("four digits must follow \\u")
            }
        }
        _ => Err("an unknown escape after a \\"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_read_as_another_parser_reads_them() {
        let mut seed = 5u32;
        let mut below = |n: usize| {
            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (seed >> 8) as usize % n
        };
        let parts =
            ["a", "\\u0041", "\\ud83c\\udf89", "\\ud83c", "\\udf89", "\\n", "\\/", "\\\\", "é"];
        for _ in 0..20_000 {
            let raw: String = (0..below(6)).map(|_| parts[below(parts.len())]).collect();
            let theirs: Option<String> = serde_json::from_str(&format!("\"{raw}\"")).ok();
            let mut out = vec![];
            let ours = unescape(raw.as_bytes(), &mut out).ok();
            assert_eq!(ours.map(|()| String::from_utf8(out).unwrap()), theirs, "{raw:?}");
        }
    }
}
