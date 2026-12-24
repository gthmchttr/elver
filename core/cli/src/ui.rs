//! What people see. Results go to stdout. Everything about how it is going goes to stderr, where
//! one line at the bottom of a terminal may be redrawn.

use elver_protocol::CursorValue;
use std::io::{ErrorKind, IsTerminal, Write};
use std::os::fd::AsFd;
use std::sync::mpsc::{channel, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

const REDRAW: Duration = Duration::from_millis(150);

/// How to write to one of the two outputs.
#[derive(Clone, Copy)]
pub struct Style {
    color: bool,
    /// `None` if it is not a terminal, so nothing needs to fit.
    pub width: Option<usize>,
}

pub const PLAIN: Style = Style { color: false, width: None };

impl Style {
    fn of(output: &(impl IsTerminal + AsFd)) -> Self {
        if !output.is_terminal() {
            return PLAIN;
        }
        let set = |name| std::env::var_os(name).is_some_and(|v| !v.is_empty());
        let color = !set("NO_COLOR") && std::env::var_os("TERM").is_none_or(|t| t != "dumb");
        let width = rustix::termios::tcgetwinsize(output).map_or(0, |s| s.ws_col);
        // Some terminals do not know their size and say zero.
        Self { color, width: Some(if width == 0 { 80 } else { width.max(20).into() }) }
    }
    fn paint(self, code: &str, text: &str) -> String {
        if self.color && !text.is_empty() {
            format!("\x1b[{code}m{text}\x1b[0m")
        } else {
            text.into()
        }
    }
    pub fn bold(self, text: &str) -> String {
        self.paint("1", text)
    }
    pub fn dim(self, text: &str) -> String {
        self.paint("2", text)
    }
    pub fn good(self, text: &str) -> String {
        self.paint("32", text)
    }
    pub fn bad(self, text: &str) -> String {
        self.paint("1;31", text)
    }
    pub fn warn(self, text: &str) -> String {
        self.paint("33", text)
    }

    /// Breaks lines between words. Every line after the first starts with `indent` spaces.
    pub fn wrap(self, text: &str, indent: usize) -> String {
        let limit = self.width.unwrap_or(usize::MAX);
        let mut out = String::new();
        for (i, line) in text.lines().enumerate() {
            let own = line.len() - line.trim_start().len();
            let indent = if i == 0 { indent } else { indent + own };
            if i > 0 {
                out += &format!("\n{:indent$}", "");
            }
            let mut at = indent;
            for (i, word) in line.split_whitespace().enumerate() {
                let w = visible(word);
                if i > 0 && at + 1 + w > limit {
                    out += &format!("\n{:indent$}", "");
                    at = indent;
                } else if i > 0 {
                    out.push(' ');
                    at += 1;
                }
                out += word;
                at += w;
            }
        }
        out
    }
}

/// The width of text that may hold our own colors.
fn visible(text: &str) -> usize {
    let mut parts = text.split("\x1b[");
    let first = parts.next().unwrap_or_default().width();
    first + parts.map(|p| p.split_once('m').map_or(0, |(_, rest)| rest.width())).sum::<usize>()
}

pub struct Ui {
    /// The line at the bottom, and whether it is on the screen.
    live: Mutex<Option<String>>,
}

impl Ui {
    pub fn new() -> Self {
        Self { live: Mutex::new(None) }
    }
    /// Asked for every time, as a terminal can be resized.
    pub fn out(&self) -> Style {
        Style::of(&std::io::stdout())
    }
    pub fn err(&self) -> Style {
        Style::of(&std::io::stderr())
    }
    /// Can a line be redrawn?
    pub fn lively(&self) -> bool {
        std::io::stderr().is_terminal() && std::env::var_os("TERM").is_none_or(|t| t != "dumb")
    }
    fn lock(&self) -> MutexGuard<'_, Option<String>> {
        self.live.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Writes lines to stderr, above the live line. Nobody may be listening, which is fine.
    pub fn say(&self, text: &str) {
        let live = self.lock();
        let (clear, again) = match &*live {
            Some(line) => ("\r\x1b[2K", line.as_str()),
            None => ("", ""),
        };
        let _ = write!(std::io::stderr(), "{clear}{text}\n{again}");
    }

    fn set_live(&self, line: Option<String>) {
        let mut live = self.lock();
        if live.is_some() || line.is_some() {
            let _ = write!(std::io::stderr(), "\r\x1b[2K{}", line.as_deref().unwrap_or_default());
        }
        *live = line;
    }

    /// Writes a result to stdout. A reader that has seen enough is no error. `false` if the result
    /// was lost in another way.
    pub fn print(&self, text: &str) -> bool {
        let mut out = std::io::stdout().lock();
        match out.write_all(text.as_bytes()).and_then(|()| out.flush()) {
            Err(e) if e.kind() != ErrorKind::BrokenPipe => {
                self.say(&format!("cannot write the result: {e}"));
                false
            }
            _ => true,
        }
    }

    /// Shows what `line` says until the returned value is dropped. Does nothing off a terminal.
    pub fn watch(self: &Arc<Self>, line: impl Fn() -> String + Send + 'static) -> Watching {
        if !self.lively() {
            return Watching(None);
        }
        let (tx, rx) = channel::<()>();
        let ui = self.clone();
        let thread = std::thread::spawn(move || {
            while rx.recv_timeout(REDRAW) == Err(RecvTimeoutError::Timeout) {
                // The last column stays free, because some terminals wrap once it is filled.
                let width = ui.err().width.unwrap_or(80) - 1;
                ui.set_live(Some(fit(&clean(&line()), width)));
            }
            ui.set_live(None);
        });
        Watching(Some((tx, thread)))
    }

    /// Shows `what` and the time it has taken so far.
    pub fn waiting(self: &Arc<Self>, what: String) -> Watching {
        let began = Instant::now();
        self.watch(move || format!("{what}  {}", clock(began.elapsed())))
    }
}

pub struct Watching(Option<(Sender<()>, std::thread::JoinHandle<()>)>);

impl Drop for Watching {
    fn drop(&mut self) {
        if let Some((tx, thread)) = self.0.take() {
            drop(tx);
            let _ = thread.join();
        }
    }
}

/// Makes text from elsewhere safe to show: control characters could move the cursor or worse.
pub fn clean(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '\t' => out.push(' '),
            c if c.is_control() => out.extend(c.escape_default()),
            c => out.push(c),
        }
    }
    out
}

/// Like [`clean`], keeping line breaks.
pub fn clean_lines(text: &str) -> String {
    text.lines().map(clean).collect::<Vec<_>>().join("\n")
}

/// Cuts text to `width` columns, showing that it was cut.
pub fn fit(text: &str, width: usize) -> String {
    if text.width() <= width {
        return text.into();
    }
    let (mut out, mut used) = (String::new(), 0);
    for c in text.chars() {
        let w = c.width().unwrap_or(0);
        if used + w + 1 > width {
            break;
        }
        out.push(c);
        used += w;
    }
    out.push('…');
    out
}

pub struct Column {
    pub name: String,
    /// Shown below the name.
    pub note: Option<String>,
    /// Aligned to the right.
    pub number: bool,
    /// Never cut, as with numbers and dates: what is left would look like another one.
    pub whole: bool,
}

pub fn text_column(name: &str) -> Column {
    Column { name: name.into(), note: None, number: false, whole: false }
}
pub fn number_column(name: &str) -> Column {
    Column { number: true, whole: true, ..text_column(name) }
}

/// `None` is a value that is missing.
pub type Cell = Option<String>;

const NULL: &str = "null";
/// Columns are not cut below this. If that is still too wide, the last ones are left out.
const NARROW: usize = 12;

/// A table that fits the terminal, and the names of the columns that did not.
pub fn table(style: Style, columns: &[Column], rows: &[Vec<Cell>]) -> (String, Vec<String>) {
    let head = columns.iter().map(|c| c.name.width().max(c.note.as_ref().map_or(0, |n| n.width())));
    let mut widths: Vec<usize> = head.collect();
    for row in rows {
        for (w, cell) in widths.iter_mut().zip(row) {
            *w = (*w).max(cell.as_deref().unwrap_or(NULL).width());
        }
    }
    let total = |widths: &[usize]| widths.iter().map(|w| w + 2).sum::<usize>();
    let limit = style.width.unwrap_or(usize::MAX);
    while total(&widths) > limit {
        let widest = widths.iter().enumerate().filter(|(i, _)| !columns[*i].whole);
        match widest.max_by_key(|(_, w)| **w) {
            Some((i, w)) if *w > NARROW => widths[i] -= 1,
            _ if widths.len() > 1 => drop(widths.pop()),
            _ => break,
        }
    }
    let line = |cells: &mut dyn Iterator<Item = String>, paint: &dyn Fn(usize, &str) -> String| {
        let mut out = String::new();
        for (i, (cell, width)) in cells.zip(&widths).enumerate() {
            let cell = fit(&cell, *width);
            let pad = " ".repeat(width.saturating_sub(cell.width()));
            let cell = paint(i, &cell);
            out += &if columns[i].number {
                format!("  {pad}{cell}")
            } else {
                format!("  {cell}{pad}")
            };
        }
        out.trim_end().to_owned() + "\n"
    };
    let mut out = line(&mut columns.iter().map(|c| c.name.clone()), &|_, s| style.bold(s));
    if columns.iter().any(|c| c.note.is_some()) {
        let notes = &mut columns.iter().map(|c| c.note.clone().unwrap_or_default());
        out += &line(notes, &|_, s| style.dim(s));
    }
    for row in rows {
        let cells = &mut row.iter().map(|c| c.clone().unwrap_or_else(|| NULL.into()));
        out += &line(cells, &|i, s| if row[i].is_none() { style.dim(s) } else { s.into() });
    }
    (out, columns[widths.len()..].iter().map(|c| c.name.clone()).collect())
}

pub fn number(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, d) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(d);
    }
    out
}

/// "1 row", "2 rows".
pub fn count(n: u64, what: &str) -> String {
    format!("{} {what}{}", number(n), if n == 1 { "" } else { "s" })
}

/// Rows per second, rounded, as more digits would mean nothing.
pub fn rate(rows: u64, time: Duration) -> String {
    let rate = rows as f64 / time.as_secs_f64().max(0.001);
    match rate {
        r if r >= 9_950_000.0 => format!("{:.0}M", r / 1e6),
        r if r >= 995_000.0 => format!("{:.1}M", r / 1e6),
        r if r >= 1000.0 => format!("{:.0}k", r / 1e3),
        r => format!("{r:.0}"),
    }
}

pub fn duration(time: Duration) -> String {
    let s = time.as_secs();
    match s {
        0..10 => format!("{:.1} s", time.as_secs_f64()),
        10..60 => format!("{s} s"),
        60..3600 => format!("{} min {:02} s", s / 60, s % 60),
        _ => format!("{} h {:02} min", s / 3600, s % 3600 / 60),
    }
}

/// For a time that keeps running.
pub fn clock(time: Duration) -> String {
    let s = time.as_secs();
    match s / 3600 {
        0 => format!("{}:{:02}", s / 60, s % 60),
        h => format!("{h}:{:02}:{:02}", s / 60 % 60, s % 60),
    }
}

/// The value of a cursor.
pub fn cursor_value(value: &CursorValue) -> String {
    match value {
        CursorValue::Int(n) => n.to_string(),
        CursorValue::Decimal(n) => n.clone(),
        CursorValue::Date(days) => date((*days).into()),
        CursorValue::TimestampMicros { micros, utc } => {
            let fraction = micros.rem_euclid(1_000_000);
            let fraction = if fraction > 0 { format!(".{fraction:06}") } else { String::new() };
            let zone = if *utc { " UTC" } else { "" };
            format!("{}{fraction}{zone}", moment(micros.div_euclid(1_000_000)))
        }
        CursorValue::Text(text) => format!("{text:?}"),
    }
}

/// Year, month and day of a number of days since 1970 (Howard Hinnant's `civil_from_days`).
pub fn date(days: i64) -> String {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{:02}", doy - (153 * mp + 2) / 5 + 1)
}

/// Date and time of day of a number of seconds since 1970.
pub fn moment(seconds: i64) -> String {
    let s = seconds.rem_euclid(86_400);
    let day = date(seconds.div_euclid(86_400));
    format!("{day} {:02}:{:02}:{:02}", s / 3600, s / 60 % 60, s % 60)
}

pub fn ago(seconds: i64) -> String {
    let (n, unit) = match seconds {
        ..60 => return "just now".into(),
        60..3600 => (seconds / 60, "minute"),
        3600..86_400 => (seconds / 3600, "hour"),
        _ => (seconds / 86_400, "day"),
    };
    format!("{} ago", count(n as u64, unit))
}

/// Something went wrong, but it goes on.
pub fn warn(ui: &Ui, line: &str) {
    let style = ui.err();
    ui.say(&format!("{} {}", style.warn("warning:"), style.wrap(&clean(line), 0)));
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wide(width: usize) -> Style {
        Style { color: false, width: Some(width) }
    }

    #[test]
    fn numbers_and_times() {
        let numbers = [0, 999, 1000, 1_234_567].map(number);
        assert_eq!(numbers, ["0", "999", "1,000", "1,234,567"]);
        assert_eq!(count(1, "row"), "1 row");
        let second = Duration::from_secs(1);
        let rates = [12, 1500, 999_999, 1_940_000, 25_000_000].map(|n| rate(n, second));
        assert_eq!(rates, ["12", "2k", "1.0M", "1.9M", "25M"]);
        let times = [3, 42, 185, 7400].map(|s| duration(Duration::from_secs(s)));
        assert_eq!(times, ["3.0 s", "42 s", "3 min 05 s", "2 h 03 min"]);
        assert_eq!(moment(951_782_399), "2000-02-28 23:59:59");
        assert_eq!(
            [-1, 0, 11_016, 20_811].map(date),
            ["1969-12-31", "1970-01-01", "2000-02-29", "2026-12-24"]
        );
        assert_eq!(ago(7300), "2 hours ago");
    }

    #[test]
    fn text_is_made_safe_and_cut_by_what_it_takes_on_screen() {
        assert_eq!(clean("a\x1b[2Jb\tc\nd"), "a\\u{1b}[2Jb c\\nd");
        assert_eq!(fit("日本語", 6), "日本語");
        assert_eq!(fit("日本語", 5), "日本…");
        assert_eq!(wide(12).wrap("one two three\n  four", 2), "one two\n  three\n    four");
        let color = Style { color: true, width: Some(7) };
        assert_eq!(color.wrap(&format!("{} two", color.bold("one")), 0), "\x1b[1mone\x1b[0m two");
    }

    #[test]
    fn tables_fit_and_never_cut_numbers() {
        let long = "a very long text that goes on".to_string();
        let columns = [text_column("name"), number_column("rows"), text_column("last")];
        let rows = [vec![Some(long.clone()), Some("1234567890".into()), None]];
        let (all, hidden) = table(PLAIN, &columns, &rows);
        assert!(all.contains(&long) && all.contains("null") && hidden.is_empty());
        for (width, expect) in [(40, 0), (32, 0), (31, 1), (26, 1), (12, 2)] {
            let (text, hidden) = table(wide(width), &columns, &rows);
            assert_eq!(hidden.len(), expect, "{width}: {text}");
            assert!(text.contains("1234567890") || hidden.contains(&"rows".into()), "{text}");
            assert!(width == 12 || text.lines().all(|l| l.width() <= width), "{width}: {text}");
        }
    }
}
