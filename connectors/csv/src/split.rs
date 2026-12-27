//! Cuts a file into pieces that can be parsed at the same time.
//!
//! A cut must be where a row starts, but a line break inside quotes looks the same as the end of a
//! row, and only what came before tells them apart. There are just two possibilities: the place
//! is inside quotes or it is not. So both are followed from there on. Real data soon brings them to
//! the same state at the same place, and from then on the past no longer matters: the state is
//! known for certain, not guessed. If they never meet, everything from the previous cut is scanned.
//!
//! On top of that, `input::rows` fails if a piece turns out to end inside a row.

use crate::token::Dialect;
use elver_files::handle::Handle;
use elver_files::input::{read_full, At, MAX_ROW};
use elver_sdk::{Cancel, Result};
use memchr::memchr2_iter;
use std::ops::Range;

/// The same as [`MAX_ROW`] where bytes are fetched, as half of them for nothing would be a lot. A
/// value longer than this without any quote may then be cut in the middle, which is an error.
pub const FAR_ROW: u64 = 8 << 20;

/// At most `pieces` ranges that together cover `range` exactly, each beginning where a row starts.
/// `range` itself must begin at one.
pub fn split(
    file: &Handle,
    range: Range<u64>,
    dialect: Dialect,
    pieces: u64,
    cancel: &Cancel,
) -> Result<Vec<Range<u64>>> {
    let max_row = if file.is_far() { FAR_ROW } else { MAX_ROW as u64 };
    let step = (range.end - range.start).div_ceil(pieces.max(1)).max(1);
    let mut cuts = vec![range.start];
    for i in 1..pieces {
        let wanted = range.start + i * step;
        let previous = cuts[cuts.len() - 1];
        if wanted >= range.end {
            break;
        }
        if wanted <= previous {
            continue;
        }
        let scan = Scan { file, dialect, cancel, end: range.end, max_row };
        let cut = match scan.both(wanted)? {
            Found::Start(at) => at,
            Found::Undecided => scan.row_after(State::Outside, previous, true, wanted)?,
        };
        if cut >= range.end {
            break;
        }
        cuts.push(cut);
    }
    let ends = cuts.iter().skip(1).copied().chain([range.end]);
    Ok(cuts.iter().copied().zip(ends).map(|(a, b)| a..b).collect())
}

/// The same rules as in `token.rs`, reduced to what decides whether a line break ends a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Outside,
    Inside,
    /// Just after a quote inside quotes. Another quote right here makes a doubled one.
    Closing,
}

impl State {
    fn quote(self, starts_field: bool) -> Self {
        match self {
            Self::Outside if starts_field => Self::Inside,
            Self::Outside => Self::Outside,
            Self::Inside => Self::Closing,
            Self::Closing => Self::Inside,
        }
    }
}

enum Found {
    Start(u64),
    Undecided,
}

struct Scan<'a> {
    file: &'a Handle,
    dialect: Dialect,
    cancel: &'a Cancel,
    end: u64,
    max_row: u64,
}

impl Scan<'_> {
    /// Calls `each` for quotes and line breaks from `at` on: where, which byte, whether a field
    /// starts there, and whether another quote follows. `Some` ends the scan.
    fn walk<T>(
        &self,
        at: u64,
        row_start: bool,
        mut each: impl FnMut(u64, u8, bool, bool) -> Option<T>,
    ) -> Result<Option<T>> {
        // Not a character that can occur, so that nothing equals it by accident.
        let quote = self.dialect.quote.unwrap_or(b'\n');
        // One byte more on each side, to see the neighbours.
        let mut from = at.saturating_sub(1);
        let mut buf = vec![0; 256 << 10];
        let mut first = usize::from(at > 0);
        loop {
            self.cancel.check()?;
            let mut input = At { file: self.file, at: from, end: self.end };
            let n = read_full(&mut input, &mut buf)?;
            let last = from + n as u64 >= self.end || n < buf.len();
            let until = if last { n } else { n - 1 };
            for i in memchr2_iter(quote, b'\n', &buf[first.min(until)..until]) {
                let i = i + first;
                let before = if i > 0 { buf[i - 1] } else { b'\n' };
                let starts_field = before == self.dialect.delimiter
                    || before == b'\n'
                    || (row_start && from + i as u64 == at);
                let doubled = buf[..n].get(i + 1) == Some(&quote);
                if let Some(found) = each(from + i as u64, buf[i], starts_field, doubled) {
                    return Ok(Some(found));
                }
            }
            if last {
                return Ok(None);
            }
            // The last byte was not looked at yet, and the one before it is its neighbour.
            from += n as u64 - 2;
            first = 1;
        }
    }

    /// The first row start after `at`, if that can be told without looking back.
    fn both(&self, at: u64) -> Result<Found> {
        if self.dialect.quote.is_none() {
            return Ok(Found::Start(self.row_after(State::Outside, at, false, at)?));
        }
        let at = self.past_quotes(at)?;
        // What the state is now if `at` is outside quotes, and if it is inside.
        let (mut a, mut b) = (State::Outside, State::Inside);
        let mut quotes = 0u64;
        let known = self.walk(at, false, |i, byte, starts_field, doubled| {
            // A longer row fails the load, so a stretch this long without any quote is not inside.
            if i - at > self.max_row {
                return Some((quotes == 0).then_some((State::Outside, at)));
            }
            if byte == b'\n' {
                return None;
            }
            quotes += 1;
            (a, b) = (a.quote(starts_field), b.quote(starts_field));
            for state in [&mut a, &mut b] {
                if *state == State::Closing && !doubled {
                    *state = State::Outside;
                }
            }
            (a == b).then_some(Some((a, i + 1)))
        })?;
        let (state, from) = match known {
            Some(Some(known)) => known,
            Some(None) => return Ok(Found::Undecided),
            // The file ends. No valid one ends inside quotes; an invalid one fails when it is read.
            None if a != State::Inside && b == State::Inside => (State::Outside, at),
            None if a == State::Inside && b != State::Inside => (State::Inside, at),
            None => return Ok(Found::Undecided),
        };
        Ok(Found::Start(self.row_after(state, from, false, from)?))
    }

    /// Right after a quote there would be a third possibility, that it is the first of two.
    fn past_quotes(&self, mut at: u64) -> Result<u64> {
        let mut byte = [0];
        while at < self.end {
            read_full(&mut At { file: self.file, at: at - 1, end: self.end }, &mut byte)?;
            if Some(byte[0]) != self.dialect.quote {
                break;
            }
            at += 1;
        }
        Ok(at)
    }

    /// The first row start after `wanted`, given the state at `from`. The end if there is none.
    fn row_after(&self, mut state: State, from: u64, row_start: bool, wanted: u64) -> Result<u64> {
        let found = self.walk(from, row_start, |i, byte, starts_field, doubled| {
            if byte != b'\n' {
                state = state.quote(starts_field);
                if state == State::Closing && !doubled {
                    state = State::Outside;
                }
                return None;
            }
            (state == State::Outside && i >= wanted).then_some(i + 1)
        })?;
        Ok(found.unwrap_or(self.end))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::input::rows;
    use elver_files::input::{Compression, Head, Part};
    use std::io::Write;
    use std::ops::ControlFlow::Continue;

    const COMMA: Dialect = Dialect { delimiter: b',', quote: Some(b'"') };

    struct Random(u64);
    impl Random {
        fn below(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % n as u64) as usize
        }
    }

    fn file(content: &[u8]) -> Handle {
        let mut f = tempfile::tempfile().unwrap();
        f.write_all(content).unwrap();
        f.into()
    }

    /// Every row's fields and line, or the error.
    fn parse(file: &Handle, size: u64, r: Range<u64>, d: Dialect) -> Result<Vec<String>> {
        let part =
            Part::new("t", file.clone(), Compression::None, r.clone(), size, Head::default());
        let mut out = vec![];
        rows(&part, d, &Cancel::default(), |row| {
            let fields: Vec<_> =
                row.fields.iter().map(|f| (f.quoted, f.doubled, row.bytes(f).to_vec())).collect();
            out.push(format!("{} {} {fields:?}", part.line(row.line)?, row.torn));
            Ok(Continue(()))
        })?;
        Ok(out)
    }

    /// The pieces together must give what one plain parse gives, whatever is in the file.
    fn compare(content: &[u8], dialect: Dialect, pieces: u64) -> usize {
        let (f, size) = (file(content), content.len() as u64);
        let cancel = Cancel::default();
        let whole = parse(&f, size, 0..size, dialect);
        let cuts = split(&f, 0..size, dialect, pieces, &cancel).unwrap();
        assert_eq!((cuts[0].start, cuts[cuts.len() - 1].end), (0, size));
        assert!(cuts.windows(2).all(|w| w[0].end == w[1].start && w[0].start < w[0].end));
        let parts: Result<Vec<_>> =
            cuts.iter().map(|r| parse(&f, size, r.clone(), dialect)).collect();
        let show = || String::from_utf8_lossy(content).into_owned();
        match (whole, parts) {
            (Ok(whole), Ok(parts)) => assert_eq!(whole, parts.concat(), "{:?} {cuts:?}", show()),
            (Err(_), Err(_)) => {}
            (a, b) => panic!("{a:?} whole but {b:?} in pieces: {:?} {cuts:?}", show()),
        }
        cuts.len()
    }

    #[test]
    fn pieces_of_any_bytes_equal_the_whole() {
        let mut random = Random(0x9E37_79B9_7F4A_7C15);
        let mut split_up = 0;
        for round in 0..20_000 {
            let letters: &[u8] = match round % 4 {
                0 => b"\",\n",
                1 => b"\"\",,\n\ra",
                2 => b"\",\nabcdefgh\n",
                _ => b"\"\"\"\"\n,x",
            };
            let n = random.below(120);
            let content: Vec<u8> = (0..n).map(|_| letters[random.below(letters.len())]).collect();
            let pieces = 1 + random.below(9) as u64;
            split_up += usize::from(compare(&content, COMMA, pieces) > 1);
        }
        assert!(split_up > 5_000, "only {split_up} files were cut at all");
    }

    /// Proper files whose quoted fields look as much like rows as possible.
    fn awkward(random: &mut Random, rows: usize) -> Vec<u8> {
        let texts =
            ["", "a", "5\" x", ",", "\n", "\",\"", "\r\n1,2,3\r\n", "\"\"", ",\n,", "\n\"\n"];
        let mut out = vec![];
        for _ in 0..rows {
            for i in 0..3 {
                out.extend(if i > 0 { &b","[..] } else { b"" });
                match random.below(3) {
                    0 => out.extend(random.below(100_000).to_string().bytes()),
                    _ => {
                        let text: String = (0..random.below(5))
                            .map(|_| texts[random.below(texts.len())])
                            .collect();
                        out.extend(format!("\"{}\"", text.replace('"', "\"\"")).bytes());
                    }
                }
            }
            out.extend(if random.below(2) == 0 { &b"\n"[..] } else { b"\r\n" });
        }
        out
    }

    #[test]
    fn pieces_of_awkward_files_equal_the_whole() {
        let mut random = Random(7);
        for _ in 0..3_000 {
            let n = random.below(60);
            let content = awkward(&mut random, n);
            compare(&content, COMMA, 1 + random.below(12) as u64);
        }
        // Larger than the buffers of both the splitter and the parser.
        for _ in 0..3 {
            let content = awkward(&mut random, 60_000);
            assert_eq!(compare(&content, COMMA, 7), 7);
        }
    }

    #[test]
    fn without_quotes_every_line_break_counts() {
        let plain = Dialect { delimiter: b'|', quote: None };
        let mut random = Random(3);
        for _ in 0..2_000 {
            let n = random.below(100);
            let content: Vec<u8> = (0..n).map(|_| b"\"|\nab"[random.below(5)]).collect();
            compare(&content, plain, 1 + random.below(6) as u64);
        }
    }

    /// One field that spans several pieces leaves fewer of them, never a wrong one.
    #[test]
    fn a_quoted_field_larger_than_a_piece() {
        let mut content = b"1,\"".to_vec();
        content.extend(b"x\n2,y\n".repeat(50_000));
        content.extend(b"\"\n3,z\n");
        assert!(compare(&content, COMMA, 8) <= 2);
    }

    /// Where the state cannot be known without looking back, it is not claimed to be.
    #[test]
    fn both_possibilities_are_followed_honestly() {
        let mut random = Random(11);
        let (mut known, mut undecided) = (0, 0);
        for _ in 0..5_000 {
            let n = 1 + random.below(20);
            let content = awkward(&mut random, n);
            // Rows are shorter than this, so a long stretch without quotes is outside.
            let max_row = 400;
            let (f, end) = (file(&content), content.len() as u64);
            let scan = Scan { file: &f, dialect: COMMA, cancel: &Cancel::default(), end, max_row };
            let at = 1 + random.below(content.len() - 1) as u64;
            // Going from the start is always right.
            let truth = |at| scan.row_after(State::Outside, 0, true, at).unwrap();
            match scan.both(at).unwrap() {
                Found::Start(start) => {
                    known += 1;
                    assert_eq!(start, truth(start - 1), "{:?}", String::from_utf8_lossy(&content));
                }
                Found::Undecided => undecided += 1,
            }
        }
        assert!(known > 4_000, "{known} known, {undecided} undecided");
    }

    /// Read from the middle, these rows make sense both ways, for as long as anyone looks.
    #[test]
    fn what_cannot_be_known_is_not_guessed() {
        for (first, start) in [("", 1602), ("\"\n", 1604)] {
            let content = first.to_string() + &"\",\"\n".repeat(1000);
            // In the second file every row begins one line break later than it seems to.
            let content = if first.is_empty() { content } else { content + "\"" };
            let (f, end) = (file(content.as_bytes()), content.len() as u64);
            let cancel = Cancel::default();
            let scan = Scan { file: &f, dialect: COMMA, cancel: &cancel, end, max_row: 400 };
            assert!(matches!(scan.both(start).unwrap(), Found::Undecided), "{first:?}");
        }
    }
}
