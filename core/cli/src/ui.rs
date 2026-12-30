//! What people see. Results go to stdout. Everything about how it is going goes to stderr, where
//! one line at the bottom of a terminal may be redrawn.

use elver_protocol::CursorValue;
use std::io::{ErrorKind, IsTerminal, Write};
use std::os::fd::AsFd;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::mpsc::{channel, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

const REDRAW: Duration = Duration::from_millis(150);

/// How to write to one of the two outputs.
#[derive(Clone, Copy)]
pub struct Style {
    color: bool,
    /// Can it show the lines around a table?
    boxes: bool,
    /// `None` if it is not a terminal, so nothing needs to fit.
    pub width: Option<usize>,
}

pub const PLAIN: Style = Style { color: false, boxes: false, width: None };

impl Style {
    fn of(output: &(impl IsTerminal + AsFd)) -> Self {
        if !output.is_terminal() {
            return PLAIN;
        }
        let set = |name| std::env::var_os(name).is_some_and(|v| !v.is_empty());
        let boxes = std::env::var_os("TERM").is_none_or(|t| t != "dumb");
        let color = !set("NO_COLOR") && boxes;
        let width = rustix::termios::tcgetwinsize(output).map_or(0, |s| s.ws_col);
        // Some terminals do not know their size and say zero.
        Self { color, boxes, width: Some(if width == 0 { 80 } else { width.max(20).into() }) }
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
    pub fn name(self, text: &str) -> String {
        self.paint("36", text)
    }
    /// The word that says how something ended.
    pub fn outcome(self, text: &str) -> String {
        match text {
            "ok" | "succeeded" | "loaded" | "following" => self.good(text),
            "failed" => self.bad(text),
            "up to date" | "stopped" => self.dim(text),
            _ => self.warn(text),
        }
    }
    /// A number that is only worth a look if there is one.
    pub fn trouble(self, text: &str) -> String {
        if ["0", "-"].contains(&text) {
            self.dim(text)
        } else {
            self.warn(text)
        }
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
    /// Stdout belongs to the rows of a load, so results go to stderr as well.
    taken: AtomicBool,
    /// More than one JSON document may follow, so each is on a line of its own.
    lines: AtomicBool,
}

impl Ui {
    pub fn new() -> Self {
        Self {
            live: Mutex::new(None),
            taken: AtomicBool::new(false),
            lines: AtomicBool::new(false),
        }
    }
    /// Asked for every time, as a terminal can be resized.
    pub fn out(&self) -> Style {
        if self.taken.load(Relaxed) {
            return self.err();
        }
        Style::of(&std::io::stdout())
    }
    /// From now on nothing but the rows of a load may go to stdout.
    pub fn leave_stdout(&self) {
        self.taken.store(true, Relaxed);
    }
    pub fn one_line_each(&self) {
        self.lines.store(true, Relaxed);
    }
    pub fn lines(&self) -> bool {
        self.lines.load(Relaxed)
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

    /// Writes a result to stdout, unless that is [taken](Self::leave_stdout). A reader that has
    /// seen enough is no error. `false` if the result
    /// was lost in another way.
    pub fn print(&self, text: &str) -> bool {
        self.write(text.as_bytes())
    }

    /// The same for something that need not be text.
    pub fn write(&self, bytes: &[u8]) -> bool {
        let mut out: Box<dyn Write> = match self.taken.load(Relaxed) {
            true => Box::new(std::io::stderr().lock()),
            false => Box::new(std::io::stdout().lock()),
        };
        match out.write_all(bytes).and_then(|()| out.flush()) {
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
    pub room: Room,
    pub paint: fn(Style, &str) -> String,
}

/// What to do with a value that needs more room than there is.
#[derive(Clone, Copy, PartialEq)]
pub enum Room {
    Cut,
    /// Go on in the next line, so that nothing is lost.
    Wrap,
    /// Never cut, as with numbers and dates: what is left would look like another one.
    Whole,
}

pub fn text_column(name: &str) -> Column {
    let paint = |_: Style, text: &str| text.to_owned();
    Column { name: name.into(), note: None, number: false, room: Room::Cut, paint }
}
pub fn wrapped_column(name: &str) -> Column {
    Column { room: Room::Wrap, ..text_column(name) }
}
pub fn number_column(name: &str) -> Column {
    Column { number: true, room: Room::Whole, ..text_column(name) }
}

impl Column {
    pub fn paint(self, paint: fn(Style, &str) -> String) -> Self {
        Self { paint, ..self }
    }
}

/// `None` is a value that is missing.
pub type Cell = Option<String>;

const NULL: &str = "null";
/// Columns are not made smaller than this. If that is still too wide, the last ones are left out,
/// except where a column wraps, because then every word counts.
const NARROW: usize = 12;

/// A table that fits the terminal, and the names of the columns that did not. Lines are drawn
/// around it on a terminal only, so that other programs get nothing but the values.
pub fn table(mut style: Style, columns: &[Column], rows: &[Vec<Cell>]) -> (String, Vec<String>) {
    let head = columns.iter().map(|c| c.name.width().max(c.note.as_ref().map_or(0, |n| n.width())));
    let mut widths: Vec<usize> = head.collect();
    for row in rows {
        for (w, cell) in widths.iter_mut().zip(row) {
            let lines = cell.as_deref().unwrap_or(NULL).lines();
            *w = lines.map(UnicodeWidthStr::width).fold(*w, usize::max);
        }
    }
    let total = |widths: &[usize], boxes: bool| {
        let (each, once) = if boxes { (3, 1) } else { (2, 0) };
        widths.iter().map(|w| w + each).sum::<usize>() + once
    };
    let limit = style.width.unwrap_or(usize::MAX);
    let wraps = columns.iter().any(|c| c.room == Room::Wrap);
    // Values matter more than lines. Wrapped text needs no such choice.
    style.boxes &= wraps || total(&widths, true) <= limit || total(&widths, false) > limit;
    while total(&widths, style.boxes) > limit {
        let widest = widths.iter().enumerate().filter(|(i, _)| columns[*i].room != Room::Whole);
        match widest.max_by_key(|(_, w)| **w) {
            Some((i, w)) if *w > NARROW => widths[i] -= 1,
            _ if widths.len() > 1 && !wraps => drop(widths.pop()),
            _ => break,
        }
    }
    style.boxes &= total(&widths, true) <= limit;

    let edge = if style.boxes { style.dim("│") } else { String::new() };
    let rule = |left: char, middle: char, right: char| {
        if !style.boxes {
            return String::new();
        }
        let bars: Vec<_> = widths.iter().map(|w| "─".repeat(w + 2)).collect();
        style.dim(&format!("{left}{}{right}", bars.join(&middle.to_string()))) + "\n"
    };
    // A row takes as many lines as its longest cell.
    let line = |cells: &mut dyn Iterator<Item = String>, paint: &dyn Fn(usize, &str) -> String| {
        let cells = cells.zip(&widths).enumerate();
        let cells: Vec<_> = cells
            .map(|(i, (cell, width))| match columns[i].room {
                Room::Wrap => fold(&cell, *width),
                _ => vec![fit(&cell, *width)],
            })
            .collect();
        let mut out = String::new();
        for n in 0..cells.iter().map(Vec::len).max().unwrap_or(0) {
            let mut text = String::new();
            for (i, (cell, width)) in cells.iter().zip(&widths).enumerate() {
                let cell = cell.get(n).map_or("", String::as_str);
                let pad = " ".repeat(width.saturating_sub(cell.width()));
                let cell = if cell.is_empty() { String::new() } else { paint(i, cell) };
                text += &match (columns[i].number, style.boxes) {
                    (true, true) => format!("{edge} {pad}{cell} "),
                    (false, true) => format!("{edge} {cell}{pad} "),
                    (true, false) => format!("  {pad}{cell}"),
                    (false, false) => format!("  {cell}{pad}"),
                };
            }
            out += &(if style.boxes { text + &edge } else { text.trim_end().into() });
            out.push('\n');
        }
        out
    };
    let mut out = rule('╭', '┬', '╮');
    out += &line(&mut columns.iter().map(|c| c.name.clone()), &|_, s| style.bold(s));
    if columns.iter().any(|c| c.note.is_some()) {
        let notes = &mut columns.iter().map(|c| c.note.clone().unwrap_or_default());
        out += &line(notes, &|_, s| style.dim(s));
    }
    out += &rule('├', '┼', '┤');
    for row in rows {
        let cells = &mut row.iter().map(|c| c.clone().unwrap_or_else(|| NULL.into()));
        let paint = |i: usize, s: &str| match row[i] {
            None => style.dim(s),
            Some(_) => (columns[i].paint)(style, s),
        };
        out += &line(cells, &paint);
    }
    out += &rule('╰', '┴', '╯');
    (out, columns[widths.len()..].iter().map(|c| c.name.clone()).collect())
}

/// Breaks text into lines of `width`, between words if they fit.
fn fold(text: &str, width: usize) -> Vec<String> {
    let mut lines = vec![];
    for line in (Style { width: Some(width), ..PLAIN }).wrap(text, 0).lines() {
        let (mut part, mut used) = (String::new(), 0);
        for c in line.chars() {
            let w = c.width().unwrap_or(0);
            if used + w > width && used > 0 {
                lines.push(std::mem::take(&mut part));
                used = 0;
            }
            part.push(c);
            used += w;
        }
        lines.push(part);
    }
    lines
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
        Style { width: Some(width), ..PLAIN }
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
        let color = Style { color: true, width: Some(7), ..PLAIN };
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

    #[test]
    fn a_terminal_gets_boxes_and_wrapped_text_keeps_every_word() {
        let columns = [text_column("a").paint(Style::name), wrapped_column("why")];
        let cell = |s: &str| Some(s.to_string());
        let rows =
            [vec![cell("x"), cell("one two three four")], vec![cell("y"), cell("/a/long/path/x")]];
        let boxes = Style { boxes: true, ..wide(20) };
        let (text, _) = table(boxes, &columns, &rows);
        let expect = "\
╭───┬──────────────╮
│ a │ why          │
├───┼──────────────┤
│ x │ one two      │
│   │ three four   │
│ y │ /a/long/path │
│   │ /x           │
╰───┴──────────────╯
";
        assert_eq!(text, expect);
        let (text, _) = table(Style { color: true, ..boxes }, &columns, &rows);
        assert!(text.contains(" \x1b[36mx\x1b[0m "), "{text}");
        let short = [vec![cell("x"), cell("a dozen char")]];
        let cut = [text_column("a"), text_column("why")];
        let (text, _) = table(Style { width: Some(17), ..boxes }, &cut, &short);
        assert_eq!(text, "  a  why\n  x  a dozen char\n", "all fits without the lines");
        let wraps = [vec![cell("x"), cell("this needs one more")]];
        let (text, _) = table(Style { width: Some(25), ..boxes }, &columns, &wraps);
        assert!(text.starts_with('╭') && text.lines().count() == 6, "wraps instead: {text}");
        let (text, _) = table(Style { width: Some(18), ..boxes }, &columns, &rows);
        assert_eq!(text, "  a  why\n  x  one two\n     three four\n  y  /a/long/path\n     /x\n");
        let (text, _) = table(PLAIN, &columns, &rows);
        assert_eq!(text, "  a  why\n  x  one two three four\n  y  /a/long/path/x\n");
    }
}
