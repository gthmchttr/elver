//! Everything wrong with a pipeline file, in one go. No message here may quote a value: it could
//! be a password.

use std::fmt;

/// A line and column, both counted from 1.
pub(crate) type Pos = Option<(usize, usize)>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Problem {
    pub line: Option<usize>,
    pub column: Option<usize>,
    pub message: String,
}

/// Why a pipeline file was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error {
    /// The file, if it was read from one.
    pub file: Option<String>,
    /// Never empty, in the order they appear in the file.
    pub problems: Vec<Problem>,
}

impl std::error::Error for Error {}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, p) in self.problems.iter().enumerate() {
            if i > 0 {
                writeln!(f)?;
            }
            match (&self.file, p.line.zip(p.column)) {
                (Some(file), Some((l, c))) => write!(f, "{file}:{l}:{c}: ")?,
                (Some(file), None) => write!(f, "{file}: ")?,
                (None, Some((l, c))) => write!(f, "line {l}, column {c}: ")?,
                (None, None) => {}
            }
            f.write_str(&p.message)?;
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct Problems(Vec<Problem>);

impl Problems {
    pub fn add(&mut self, pos: Pos, message: impl Into<String>) {
        let (line, column) = pos.unzip();
        self.0.push(Problem { line, column, message: message.into() });
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn into_error(mut self) -> Error {
        // Problems about something missing have no position and go last.
        self.0.sort_by_key(|p| (p.line.is_none(), p.line, p.column));
        Error { file: None, problems: self.0 }
    }
}

/// `name` quoted for a message, only if it looks like a name. A connection string typed in the
/// wrong place must not be repeated.
pub(crate) fn shown(name: &str) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '-';
    if !name.is_empty() && name.len() <= 32 && name.chars().all(plain) {
        format!(" {name:?}")
    } else {
        String::new()
    }
}

/// The known name the user most likely meant.
pub(crate) fn nearest<'a>(name: &str, known: &[&'a str]) -> Option<&'a str> {
    let near = known.iter().map(|k| (distance(name, k), *k)).min();
    // Two edits turn any two-letter word into any other.
    near.filter(|(d, k)| *d <= 2 && *d < k.len()).map(|(_, k)| k)
}

/// Edit distance. Same as in `elver_protocol::settings`, which keeps it private.
fn distance(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, x) in a.chars().enumerate() {
        let mut diagonal = row[0];
        row[0] = i + 1;
        for (j, y) in b.iter().enumerate() {
            let cost = diagonal + usize::from(x != *y);
            diagonal = row[j + 1];
            row[j + 1] = cost.min(diagonal + 1).min(row[j] + 1);
        }
    }
    row[b.len()]
}
