//! Finds rows and fields in a buffer of CSV text.
//!
//! The only rules: a field that starts with a quote ends at the next quote that is not doubled, and
//! anywhere else a quote is an ordinary character. A delimiter ends a field; LF or CRLF ends a row.
//! `split.rs` relies on the same rules, so change them together.

/// The characters with a meaning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Dialect {
    pub delimiter: u8,
    pub quote: Option<u8>,
}

/// Where a field's content is, without its quotes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Field {
    pub start: u32,
    pub end: u32,
    pub quoted: bool,
    /// The content has doubled quotes, each standing for one.
    pub doubled: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    Row {
        /// Something follows a closing quote, so the fields cannot be trusted.
        torn: bool,
    },
    /// The buffer ends inside a row, which starts at [`Tokenizer::pos`].
    Unfinished {
        in_quotes: bool,
    },
    End,
}

pub struct Tokenizer<'a> {
    buf: &'a [u8],
    dialect: Dialect,
    /// Special characters from `block` on that were not visited yet, one bit for each byte.
    bits: u64,
    block: usize,
    /// Where the next row starts.
    pub pos: usize,
    /// Line breaks before `pos`, including those inside quotes.
    pub lines: u64,
}

const BLOCK: usize = 64;

impl<'a> Tokenizer<'a> {
    /// `buf` must begin at the start of a row.
    pub fn new(buf: &'a [u8], dialect: Dialect) -> Self {
        assert!(buf.len() <= u32::MAX as usize, "fields are addressed with 32 bits");
        let bits = specials(buf, 0, dialect);
        Self { buf, dialect, bits, block: 0, pos: 0, lines: 0 }
    }

    #[inline(always)]
    fn special(&mut self) -> Option<usize> {
        while self.bits == 0 {
            if self.block + BLOCK >= self.buf.len() {
                return None;
            }
            self.block += BLOCK;
            self.bits = specials(self.buf, self.block, self.dialect);
        }
        let at = self.block + self.bits.trailing_zeros() as usize;
        self.bits &= self.bits - 1;
        Some(at)
    }

    /// Finds the next row. `last` means nothing follows the buffer, so its end also ends a row.
    #[inline]
    pub fn row(&mut self, fields: &mut Vec<Field>, last: bool) -> Next {
        fields.clear();
        let buf = self.buf;
        let mut start = self.pos;
        if start == buf.len() {
            return Next::End;
        }
        let Dialect { delimiter, quote } = self.dialect;
        let mut lines = 1;
        let mut torn = false;
        let end = 'row: loop {
            // Each turn is one field, beginning at `start`.
            let mut field = Field { start: start as u32, end: 0, quoted: false, doubled: false };
            if quote.is_some() && buf.get(start).copied() == quote {
                self.special();
                field.quoted = true;
                field.start += 1;
                let close = loop {
                    match self.special() {
                        None => return Next::Unfinished { in_quotes: true },
                        Some(i) if Some(buf[i]) == quote => {
                            if buf.get(i + 1).copied() != quote {
                                break i;
                            }
                            self.special();
                            field.doubled = true;
                        }
                        Some(i) => lines += u64::from(buf[i] == b'\n'),
                    }
                };
                field.end = close as u32;
                let after = &buf[close + 1..];
                match after {
                    [b, ..] if *b == delimiter => {
                        self.special();
                        fields.push(field);
                        start = close + 2;
                        continue;
                    }
                    [b'\n', ..] | [b'\r', b'\n', ..] => {
                        self.special();
                        fields.push(field);
                        break close + 1 + if after[0] == b'\r' { 2 } else { 1 };
                    }
                    [] if last => {
                        lines = lines.saturating_sub(1);
                        fields.push(field);
                        break buf.len();
                    }
                    // The next byte could still be a quote, or an LF after a CR.
                    [] | [b'\r'] if !last => return Next::Unfinished { in_quotes: true },
                    _ => torn = true,
                }
            }
            loop {
                match self.special() {
                    Some(i) if buf[i] == delimiter => {
                        field.end = i as u32;
                        fields.push(field);
                        start = i + 1;
                        break;
                    }
                    Some(i) if buf[i] == b'\n' => {
                        let crlf = i > start && buf[i - 1] == b'\r';
                        field.end = (i - usize::from(crlf)) as u32;
                        fields.push(field);
                        break 'row i + 1;
                    }
                    Some(_) => {}
                    None if last => {
                        lines = lines.saturating_sub(1);
                        field.end = buf.len() as u32;
                        fields.push(field);
                        break 'row buf.len();
                    }
                    None => return Next::Unfinished { in_quotes: false },
                }
            }
        };
        self.pos = end;
        self.lines += lines;
        Next::Row { torn }
    }
}

/// One bit for each delimiter, quote and LF in the 64 bytes from `at`.
#[inline(always)]
fn specials(buf: &[u8], at: usize, d: Dialect) -> u64 {
    let wanted = [d.delimiter, d.quote.unwrap_or(d.delimiter), b'\n'];
    if let Some(block) = buf[at..].first_chunk::<BLOCK>() {
        return find(block, wanted);
    }
    let rest = &buf[at..];
    let mut block = [0; BLOCK];
    block[..rest.len()].copy_from_slice(rest);
    // The padding must not look like a delimiter, which may be NUL.
    find(&block, wanted) & ((1 << rest.len()) - 1)
}

/// Eight bytes at a time in an ordinary integer.
#[inline(always)]
fn find(block: &[u8; BLOCK], wanted: [u8; 3]) -> u64 {
    const LOW: u64 = 0x7F7F_7F7F_7F7F_7F7F;
    let mut bits = 0;
    for (i, part) in block.as_chunks::<8>().0.iter().enumerate() {
        let x = u64::from_le_bytes(*part);
        let mut hit = 0;
        for w in wanted {
            let y = x ^ u64::from_ne_bytes([w; 8]);
            // The top bit of each byte, set exactly where the byte of `y` is zero.
            hit |= !(((y & LOW) + LOW) | y | LOW);
        }
        // Gathers the eight top bits into one byte.
        bits |= ((hit >> 7).wrapping_mul(0x0102_0408_1020_4080) >> 56) << (8 * i);
    }
    bits
}

#[cfg(test)]
mod tests {
    use super::*;

    const COMMA: Dialect = Dialect { delimiter: b',', quote: Some(b'"') };

    /// Every row as its fields' raw content, `Q:` in front of quoted ones.
    fn rows(text: &str) -> Vec<Vec<String>> {
        let mut t = Tokenizer::new(text.as_bytes(), COMMA);
        let (mut fields, mut out) = (vec![], vec![]);
        while let Next::Row { torn } = t.row(&mut fields, true) {
            assert!(!torn);
            let show = |f: &Field| {
                let mark = if f.quoted { "Q:" } else { "" };
                format!("{mark}{}", &text[f.start as usize..f.end as usize])
            };
            out.push(fields.iter().map(show).collect());
        }
        assert_eq!(t.pos, text.len());
        out
    }

    #[test]
    fn quotes_newlines_and_missing_ends() {
        assert_eq!(rows("a,b\n1,\"\"\n,x"), [vec!["a", "b"], vec!["1", "Q:"], vec!["", "x"]]);
        assert_eq!(rows("\"a,\"\"b\n\"\r\nc\r\n"), [["Q:a,\"\"b\n"], ["c"]]);
        assert_eq!(rows("5\" pipe,x\"\n"), [["5\" pipe", "x\""]]);
        assert_eq!(rows("a,\n\n,\n"), [vec!["a", ""], vec![""], vec!["", ""]]);
        assert_eq!(rows("\"\""), [["Q:"]]);
        assert_eq!(rows("a\rb,c"), [["a\rb", "c"]]);
        assert_eq!(rows("x,\"\"\"\""), [["x", "Q:\"\""]]);
        assert!(rows("").is_empty());
    }

    #[test]
    fn lines_count_breaks_inside_quotes() {
        let mut t = Tokenizer::new(b"a\n\"b\nc\"\nd", COMMA);
        let (mut fields, mut seen) = (vec![], vec![]);
        while let Next::Row { .. } = t.row(&mut fields, true) {
            seen.push(t.lines);
        }
        assert_eq!(seen, [1, 3, 3]);
    }

    #[test]
    fn text_after_a_closing_quote_is_torn_and_an_open_quote_unfinished() {
        let mut fields = vec![];
        let mut t = Tokenizer::new(b"\"a\"b,c\nd,e\n\"never", COMMA);
        assert_eq!(t.row(&mut fields, true), Next::Row { torn: true });
        assert_eq!(fields.len(), 2);
        assert_eq!(t.row(&mut fields, true), Next::Row { torn: false });
        assert_eq!(t.row(&mut fields, true), Next::Unfinished { in_quotes: true });
    }

    /// Wherever a buffer ends, the rows found so far are the same as without the cut.
    #[test]
    fn a_cut_buffer_never_shows_a_row_that_is_not_there() {
        let text = "ab,\"x\"\"y\"\r\n\"q\"\n1,\"z\n,\"\r\nend,\"\"\n".repeat(4);
        let whole = {
            let mut t = Tokenizer::new(text.as_bytes(), COMMA);
            let (mut fields, mut all) = (vec![], vec![]);
            while let Next::Row { .. } = t.row(&mut fields, true) {
                all.push((t.pos, fields.clone()));
            }
            all
        };
        for cut in 0..text.len() {
            let mut t = Tokenizer::new(&text.as_bytes()[..cut], COMMA);
            let (mut fields, mut n) = (vec![], 0);
            while let Next::Row { .. } = t.row(&mut fields, false) {
                assert_eq!((t.pos, fields.clone()), whole[n], "cut at {cut}");
                n += 1;
            }
            assert_eq!(n, whole.iter().filter(|(end, _)| *end <= cut).count(), "cut at {cut}");
        }
    }

    #[test]
    fn the_search_finds_the_same_as_a_plain_loop() {
        let mut block = [0; BLOCK];
        let mut seed = 1u32;
        for _ in 0..2000 {
            for b in &mut block {
                seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                *b = [b',', b'"', b'\n', b'-', b'#', 0, 0x80, 0xFF][(seed >> 29) as usize];
            }
            let wanted = *b",\"\n";
            let plain = (0..BLOCK).filter(|i| wanted.contains(&block[*i]));
            let plain = plain.fold(0u64, |bits, i| bits | 1 << i);
            assert_eq!(find(&block, wanted), plain);
        }
    }
}
