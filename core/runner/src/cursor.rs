//! Which rows to read next. Connectors only filter; every rule about cursors is here.
//!
//! * **Append** may load a row version once only. Rows tied on the newest value of a cursor that is
//!   not unique are held back until a newer value appears, because more ties may still arrive.
//! * **Merge** may load rows again, so it re-reads the newest value, and for timestamps a lookback,
//!   to catch rows that were committed late.

use elver_protocol::{Bound, CursorBounds, CursorValue, Error, ErrorClass, Result, Window};
use std::mem::discriminant;
use std::time::Duration;

pub const LOOKBACK: Duration = Duration::from_secs(5 * 60);

#[derive(Debug, Clone, PartialEq)]
pub struct Step {
    pub window: Window,
    /// What is loaded once this window is, provided it held any rows. See [`Step::after`].
    pub upto: Option<Bound>,
    /// There is certainly nothing in the window.
    pub idle: bool,
    pub warning: Option<String>,
    held: Held,
}

/// Are rows tied on the newest value left out?
#[derive(Debug, Clone, Copy, PartialEq)]
enum Held {
    No,
    Yes,
    /// Only the source can compare the newest value with what was loaded. New rows prove it.
    IfRows,
}

impl Step {
    /// What to remember after `rows` rows of this window were loaded.
    ///
    /// A window without rows leaves everything as it was. That is always right, and it means text
    /// cursors need no comparison here: if the newest row was deleted, the source's newest value
    /// moves backwards, and only the source knows how it sorts text.
    pub fn after(&self, loaded: Option<&Bound>, rows: u64) -> Option<Bound> {
        if rows == 0 { loaded } else { self.upto.as_ref() }.cloned()
    }

    /// The value whose rows wait for a newer one, and whether there are certainly any, once `rows`
    /// rows were loaded.
    pub fn waiting(&self, rows: u64) -> Option<(&CursorValue, bool)> {
        let certain = match self.held {
            Held::No => return None,
            Held::Yes => true,
            Held::IfRows => rows > 0,
        };
        Some((&self.upto.as_ref()?.value, certain))
    }

    /// Takes a window of at most `width` off the front, leaving the rest in `self`. `None` if it
    /// cannot be divided any further.
    pub fn split(&mut self, width: i128) -> Option<Self> {
        let last = &self.window.upper.as_ref()?.value;
        let from = start(&self.window)?;
        let cut = from.checked_add(width.max(1))?;
        if cut >= place(last)? {
            return None;
        }
        let cut = Bound { value: at(last, cut)?, inclusive: true };
        let mut first = self.clone();
        first.window.upper = Some(cut.clone());
        first.upto = Some(cut.clone());
        self.window.lower = Some(Bound { inclusive: false, ..cut });
        self.window.include_nulls = false;
        Some(first)
    }

    /// The distance from the first to the last value, if both are known.
    pub fn span(&self) -> Option<i128> {
        Some(place(&self.window.upper.as_ref()?.value)? - start(&self.window)?)
    }
}

/// `loaded` says that every row up to there is in the destination; `None` is a first run.
pub fn next(
    column: &str,
    merge: bool,
    loaded: Option<&Bound>,
    seen: &CursorBounds,
    lookback: Duration,
) -> Result<Step> {
    let mut warning = None;
    // A column that changed its type cannot be compared with what was loaded.
    let retyped = |b: &&Bound| seen.max.as_ref().is_some_and(|max| !comparable(&b.value, max));
    let loaded = match loaded.filter(retyped) {
        Some(_) if merge => {
            warning = Some(format!("cursor {column:?} changed its type, so all rows are read"));
            None
        }
        Some(_) => {
            let why = format!("cursor {column:?} changed its type since the last run");
            return Err(Error::new(ErrorClass::Schema, why));
        }
        None => loaded,
    };
    if seen.has_nulls && !merge {
        let why = format!(
            "some rows have no value in cursor {column:?}, so append cannot tell whether they \
             were already loaded. Give them one, or merge by key instead"
        );
        return Err(Error::config(why));
    }
    let went_back = match (loaded, &seen.max) {
        (Some(b), Some(max)) => place(max).zip(place(&b.value)).is_some_and(|(m, b)| m < b),
        _ => false,
    };
    if went_back {
        warning = Some(format!(
            "the newest value of cursor {column:?} is lower than at the last run. If rows were \
             only deleted, all is well. If the table was emptied and filled again, reload it in \
             full, or rows are missed"
        ));
    }

    let upper = |inclusive| seen.max.clone().map(|value| Bound { value, inclusive });
    let window =
        |lower, upper| Window { cursor: column.into(), lower, upper, include_nulls: false };
    if merge {
        // Reading from the lower of the two is safe, since rows may be loaded again.
        let from = if went_back { seen.max.as_ref() } else { loaded.map(|b| &b.value) };
        let lower = from.map(|v| Bound { value: back(v, lookback), inclusive: true });
        let mut window = window(lower, upper(true));
        window.include_nulls = seen.has_nulls;
        let idle = seen.max.is_none() && !seen.has_nulls;
        let upto = window.upper.clone();
        return Ok(Step { upto, window, idle, warning, held: Held::No });
    }
    let upper = upper(seen.unique);
    let idle = match (loaded, &upper) {
        (_, None) => true,
        (Some(b), Some(u)) => went_back || (b.value == u.value && (b.inclusive || !u.inclusive)),
        (None, _) => false,
    };
    let held = match (loaded, &seen.max) {
        _ if seen.unique => Held::No,
        (_, None) => Held::No,
        (None, _) => Held::Yes,
        (Some(b), Some(max)) if b.value == *max => {
            if b.inclusive {
                warning = Some(format!(
                    "cursor {column:?} is not unique, but the rows with its newest value are \
                     loaded. Any that were added with that same value since are missed"
                ));
                Held::No
            } else {
                Held::Yes
            }
        }
        (Some(_), Some(max)) if place(max).is_none() => Held::IfRows,
        // What was held back has been deleted, and the rest is loaded.
        _ if went_back => Held::No,
        _ => Held::Yes,
    };
    let lower = loaded.map(|b| Bound { value: b.value.clone(), inclusive: !b.inclusive });
    Ok(Step { window: window(lower, upper.clone()), upto: upper, idle, warning, held })
}

/// The rest of a whole table that is read in key order. Rows added meanwhile are included.
pub fn rest_of_table(key: &str, loaded: Option<&Bound>, seen: &CursorBounds) -> Step {
    let upper = seen.max.clone().map(|value| Bound { value, inclusive: true });
    let lower = loaded.map(|b| Bound { inclusive: false, ..b.clone() });
    let window = Window { cursor: key.into(), lower, upper, include_nulls: false };
    Step { window, upto: None, idle: false, warning: None, held: Held::No }
}

/// Opens the end of the last window of [`rest_of_table`], the only one to hold rows without a key.
pub fn to_the_end(step: &mut Step) {
    step.window.upper = None;
    step.window.include_nulls = true;
}

/// How wide the next chunk's window should be, given what this one held. Rows are rarely spread
/// evenly, so it follows the data, but grows slowly in case a gap ends.
pub fn next_width(width: i128, rows: u64, wanted: u64) -> i128 {
    let ideal = width.saturating_mul(i128::from(wanted)) / i128::from(rows.max(1));
    ideal.clamp(1, width.saturating_mul(2))
}

fn comparable(a: &CursorValue, b: &CursorValue) -> bool {
    use CursorValue::TimestampMicros as T;
    match (a, b) {
        (T { utc: a, .. }, T { utc: b, .. }) => a == b,
        _ => discriminant(a) == discriminant(b),
    }
}

/// Where a value lies on a line of whole numbers, for types that have one.
fn place(v: &CursorValue) -> Option<i128> {
    match v {
        CursorValue::Int(n) => Some((*n).into()),
        CursorValue::Date(days) => Some((*days).into()),
        CursorValue::TimestampMicros { micros, .. } => Some((*micros).into()),
        CursorValue::Decimal(_) | CursorValue::Text(_) => None,
    }
}

fn at(like: &CursorValue, place: i128) -> Option<CursorValue> {
    Some(match like {
        CursorValue::Int(_) => CursorValue::Int(place.try_into().ok()?),
        CursorValue::Date(_) => CursorValue::Date(place.try_into().ok()?),
        CursorValue::TimestampMicros { utc, .. } => {
            CursorValue::TimestampMicros { micros: place.try_into().ok()?, utc: *utc }
        }
        CursorValue::Decimal(_) | CursorValue::Text(_) => return None,
    })
}

/// Sources do not report their lowest value. Whole numbers are nearly always ids counting up from
/// zero; anything below still lands in the first window. For times there is no such guess.
fn start(window: &Window) -> Option<i128> {
    match (&window.lower, &window.upper) {
        (Some(b), _) => place(&b.value),
        (None, Some(Bound { value: CursorValue::Int(_), .. })) => Some(0),
        _ => None,
    }
}

fn back(v: &CursorValue, lookback: Duration) -> CursorValue {
    match v {
        CursorValue::TimestampMicros { micros, utc } => {
            let by = i64::try_from(lookback.as_micros()).unwrap_or(i64::MAX);
            CursorValue::TimestampMicros { micros: micros.saturating_sub(by), utc: *utc }
        }
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::collections::{BTreeMap, BTreeSet};

    fn int(value: i64, inclusive: bool) -> Option<Bound> {
        Some(Bound { value: CursorValue::Int(value), inclusive })
    }
    fn seen(max: Option<i64>, unique: bool, has_nulls: bool) -> CursorBounds {
        CursorBounds { max: max.map(CursorValue::Int), unique, has_nulls }
    }
    fn step(merge: bool, loaded: Option<Bound>, seen: CursorBounds) -> Step {
        next("c", merge, loaded.as_ref(), &seen, LOOKBACK).unwrap()
    }
    fn ends(s: &Step) -> (Option<Bound>, Option<Bound>, bool, bool) {
        (s.window.lower.clone(), s.window.upper.clone(), s.window.include_nulls, s.idle)
    }

    #[test]
    fn append_windows() {
        let run = |loaded, seen| ends(&step(false, loaded, seen));
        // First run.
        assert_eq!(run(None, seen(Some(9), true, false)), (None, int(9, true), false, false));
        assert_eq!(run(None, seen(Some(9), false, false)), (None, int(9, false), false, false));
        assert!(run(None, seen(None, false, false)).3, "empty table");
        // Later runs continue where the last one stopped, including rows it held back.
        let later = run(int(9, true), seen(Some(12), true, false));
        assert_eq!(later, (int(9, false), int(12, true), false, false));
        let later = run(int(9, false), seen(Some(12), false, false));
        assert_eq!(later, (int(9, true), int(12, false), false, false));
        // Nothing new.
        assert!(run(int(9, true), seen(Some(9), true, false)).3);
        assert!(run(int(9, false), seen(Some(9), false, false)).3);
        assert!(run(int(9, true), seen(Some(9), false, false)).3);
        assert!(run(int(9, true), seen(None, true, false)).3);
        // It became unique, so rows that were held back can be released.
        let released = run(int(9, false), seen(Some(9), true, false));
        assert_eq!(released, (int(9, true), int(9, true), false, false));
    }

    #[test]
    fn rows_that_wait_are_reported() {
        let run = |loaded, newest, unique, rows| {
            let step = step(false, loaded, seen(newest, unique, false));
            step.waiting(rows).map(|(v, certain)| (v.clone(), certain))
        };
        let nine = Some((CursorValue::Int(9), true));
        assert_eq!(run(None, Some(9), false, 0), nine);
        assert_eq!(run(int(5, false), Some(9), false, 3), nine);
        assert_eq!(run(int(9, false), Some(9), false, 0), nine);
        for (loaded, newest, unique) in [
            (None, Some(9), true),
            (int(9, false), Some(9), true),
            (None, None, false),
            (int(9, false), Some(8), false),
            (int(9, true), Some(9), false),
        ] {
            assert_eq!(run(loaded, newest, unique, 0), None);
        }
        assert!(step(true, None, seen(Some(9), false, false)).waiting(9).is_none(), "merge");
        // Rows that come after the uniqueness was dropped cannot be told apart.
        assert!(step(false, int(9, true), seen(Some(9), false, false)).warning.is_some());

        // Text may have gone back, which only new rows disprove.
        let text = |v: &str| CursorValue::Text(v.into());
        let now = CursorBounds { max: Some(text("b")), unique: false, has_nulls: false };
        let certain = |loaded: &str, rows| {
            let loaded = Bound { value: text(loaded), inclusive: false };
            let step = next("c", false, Some(&loaded), &now, LOOKBACK).unwrap();
            step.waiting(rows).unwrap().1
        };
        assert_eq!([certain("a", 0), certain("a", 1), certain("b", 0)], [false, true, true]);
    }

    #[test]
    fn append_refuses_rows_it_cannot_track() {
        let e = next("c", false, None, &seen(Some(1), true, true), LOOKBACK).unwrap_err();
        assert!(e.class == ErrorClass::Config && e.message.contains("merge by key"), "{e}");
    }

    #[test]
    fn merge_windows() {
        let run = |loaded, seen| ends(&step(true, loaded, seen));
        assert_eq!(run(None, seen(Some(9), false, true)), (None, int(9, true), true, false));
        // Ties are read again. Only timestamps look further back.
        let later = run(int(9, true), seen(Some(9), false, false));
        assert_eq!(later, (int(9, true), int(9, true), false, false));
        assert_eq!(run(int(9, true), seen(None, false, true)), (int(9, true), None, true, false));
        assert!(run(None, seen(None, false, false)).3);
    }

    #[test]
    fn merge_looks_back_five_minutes_on_timestamps() {
        let time = |micros| CursorValue::TimestampMicros { micros, utc: true };
        let loaded = Bound { value: time(1_000_000_000), inclusive: true };
        let now = CursorBounds { max: Some(time(2_000_000_000)), unique: false, has_nulls: false };
        let s = next("c", true, Some(&loaded), &now, LOOKBACK).unwrap();
        assert_eq!(s.window.lower.unwrap().value, time(700_000_000));
        let s = next("c", false, Some(&loaded), &now, LOOKBACK).unwrap();
        assert_eq!(s.window.lower.unwrap().value, time(1_000_000_000), "append must not");
    }

    #[test]
    fn a_newest_value_that_went_back_is_reported() {
        let s = step(false, int(9, true), seen(Some(3), true, false));
        assert!(s.idle && s.warning.is_some());
        assert_eq!(s.after(int(9, true).as_ref(), 0), int(9, true));
        let s = step(true, int(9, true), seen(Some(3), true, false));
        assert_eq!((s.window.lower, s.warning.is_some()), (int(3, true), true));
    }

    #[test]
    fn a_retyped_cursor_starts_over_or_is_refused() {
        let text = Bound { value: CursorValue::Text("9".into()), inclusive: true };
        let now = seen(Some(9), true, false);
        assert!(next("c", false, Some(&text), &now, LOOKBACK).is_err());
        let s = next("c", true, Some(&text), &now, LOOKBACK).unwrap();
        assert!(s.window.lower.is_none() && s.warning.is_some());
    }

    #[test]
    fn only_values_with_a_known_start_are_divided() {
        let max = |v| CursorBounds { max: Some(v), unique: true, has_nulls: false };
        for v in [
            CursorValue::Text("b".into()),
            CursorValue::Decimal("9".into()),
            CursorValue::Date(9),
            CursorValue::Int(-5),
        ] {
            let mut s = next("c", false, None, &max(v), LOOKBACK).unwrap();
            assert!(s.split(1).is_none(), "{s:?}");
        }
    }

    #[test]
    fn widths_follow_the_data() {
        assert_eq!(next_width(100, 1000, 100), 10);
        assert_eq!(next_width(100, 60, 100), 166);
        assert_eq!(next_width(100, 0, 100), 200);
        assert_eq!(next_width(1, 1_000_000, 1), 1);
    }

    /// A row: its cursor and its version.
    type Row = (Option<i64>, u32);

    #[derive(Debug, Clone)]
    enum Op {
        /// How far the cursor moves on first. Zero makes a tie.
        Insert(i64),
        Update(usize, i64),
        InsertNull,
        DeleteNewest,
        /// Run with this chunk width, and die after so many commits.
        Run(i128, usize),
    }

    fn ops(nulls: bool) -> impl Strategy<Value = Vec<Op>> {
        let op = prop_oneof![
            4 => (0..3i64).prop_map(Op::Insert),
            3 => (0..50usize, 0..3i64).prop_map(|(row, by)| Op::Update(row, by)),
            u32::from(nulls) => Just(Op::InsertNull),
            1 => Just(Op::DeleteNewest),
            2 => (1..8i128, 0..5usize).prop_map(|(width, commits)| Op::Run(width, commits)),
        ];
        prop::collection::vec(op, 1..80)
    }

    fn inside(w: &Window, cursor: Option<i64>) -> bool {
        let Some(c) = cursor else { return w.include_nulls };
        let value = |b: &Bound| match b.value {
            CursorValue::Int(n) => n,
            CursorValue::Text(ref n) => n.parse().unwrap(),
            _ => unreachable!(),
        };
        w.lower.as_ref().is_none_or(|b| c > value(b) || (b.inclusive && c == value(b)))
            && w.upper.as_ref().is_none_or(|b| c < value(b) || (b.inclusive && c == value(b)))
    }

    /// Plays both sides. `load` receives what each commit adds. Returns the final table and every
    /// row version that must have been loaded. Text stands for types only the source can compare.
    fn simulate(
        ops: Vec<Op>,
        merge: bool,
        unique: bool,
        text: bool,
        mut load: impl FnMut(usize, Row),
    ) -> (BTreeMap<usize, Row>, BTreeSet<(usize, Row)>) {
        let (mut table, mut clock, mut loaded) = (BTreeMap::<usize, Row>::new(), 1, None);
        let mut history = BTreeSet::<(usize, Row)>::new();
        // A version replaced before any run is rightly never loaded.
        let (mut due, mut ids) = (BTreeSet::new(), 0..);
        for op in ops.into_iter().chain([Op::Run(1000, 99)]) {
            match op {
                Op::Insert(by) => {
                    clock += by.max(i64::from(unique));
                    table.insert(ids.next().unwrap(), (Some(clock), 0));
                }
                Op::InsertNull => drop(table.insert(ids.next().unwrap(), (None, 0))),
                Op::Update(row, by) if !table.is_empty() => {
                    clock += by.max(i64::from(unique));
                    let row = *table.keys().nth_back(row % table.len()).unwrap();
                    let version = table[&row].1 + 1;
                    table.insert(row, (Some(clock), version));
                }
                Op::Update(..) => {}
                Op::DeleteNewest => {
                    let max = table.values().filter_map(|r| r.0).max();
                    // A merge cannot know about deletes, so it is only asked about the others.
                    table.retain(|_, r| merge || max.is_none() || r.0 != max);
                }
                Op::Run(width, commits) => {
                    let max = table.values().filter_map(|r| r.0).max();
                    let nulls = table.values().any(|r| r.0.is_none());
                    let mut bounds = seen(max, unique, nulls);
                    if text {
                        bounds.max = max.map(|n| CursorValue::Text(n.to_string()));
                    }
                    let mut rest = next("c", merge, loaded.as_ref(), &bounds, LOOKBACK).unwrap();
                    for _ in 0..commits {
                        let piece = rest.split(width);
                        let now = piece.as_ref().unwrap_or(&rest);
                        let rows: Vec<_> =
                            table.iter().filter(|(_, r)| inside(&now.window, r.0)).collect();
                        assert!(!now.idle || rows.is_empty());
                        rows.iter().for_each(|(id, r)| load(**id, **r));
                        history.extend(rows.iter().map(|(id, r)| (**id, **r)));
                        loaded = now.after(loaded.as_ref(), rows.len() as u64);
                        if piece.is_none() {
                            // Rows tied on the newest value may wait; all others must be there.
                            let held = |r: &Row| !merge && !unique && r.0 == max;
                            let all = table.iter().filter(|(_, r)| !held(r));
                            due.extend(all.map(|(id, r)| (*id, *r)));
                            // Nobody is told of rows that do not wait, nor left to wonder.
                            let left =
                                table.iter().any(|(id, r)| !merge && !history.contains(&(*id, *r)));
                            match now.waiting(rows.len() as u64) {
                                Some((_, true)) => assert!(left),
                                Some((_, false)) => assert!(text),
                                None => assert!(!left),
                            }
                            break;
                        }
                    }
                }
            }
        }
        (table, due)
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: 3000, failure_persistence: None, ..ProptestConfig::default()
        })]

        #[test]
        fn append_never_duplicates_or_loses(ops in ops(false), unique: bool, text: bool) {
            let mut history = vec![];
            let (_, due) = simulate(ops, false, unique, text, |id, row| history.push((id, row)));
            let loaded: BTreeSet<_> = history.iter().copied().collect();
            prop_assert_eq!(loaded.len(), history.len(), "duplicated");
            prop_assert!(due.is_subset(&loaded), "lost {:?}", due.difference(&loaded));
        }

        #[test]
        fn merge_converges(ops in ops(true), unique: bool, text: bool) {
            let mut target = BTreeMap::new();
            let (table, _) = simulate(ops, true, unique, text, |id, row| {
                target.insert(id, row);
            });
            prop_assert_eq!(target, table);
        }
    }
}
