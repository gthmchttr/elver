//! A table in parts that are read at the same time: ranges of a column that has no nulls.

/// The conditions of the parts that `borders` lie between. They are SQL, in ascending order as the
/// database compares them; each belongs to the part above it. Together the parts have every row once.
pub fn ranges(column: &str, borders: &[String]) -> Vec<String> {
    let above = borders.iter().map(|b| format!("{column} >= {b}"));
    let below = borders.iter().map(|b| format!("{column} < {b}"));
    let mut above = std::iter::once(None).chain(above.map(Some));
    let mut below = below.map(Some).chain([None]);
    let mut parts = vec![];
    while let (Some(from), Some(to)) = (above.next(), below.next()) {
        let both: Vec<String> = from.into_iter().chain(to).collect();
        parts.push(if both.is_empty() { "1 = 1".into() } else { both.join(" AND ") });
    }
    parts
}

/// Borders that cut the whole numbers from `min` to `max` into at most `parts` even ranges.
pub fn cuts(min: i64, max: i64, parts: u32) -> Vec<i64> {
    // Wider, because the distance between two numbers may not fit.
    let (min, numbers) = (i128::from(min), i128::from(max) - i128::from(min) + 1);
    let parts = i128::from(parts).min(numbers);
    (1..parts).map(|i| (min + numbers * i / parts) as i64).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parts_meet_at_their_borders() {
        assert_eq!(ranges("k", &[]), ["1 = 1"]);
        let two = ranges("k", &["5".into(), "9".into()]);
        assert_eq!(two, ["k < 5", "k >= 5 AND k < 9", "k >= 9"]);
    }

    #[test]
    fn numbers_are_cut_evenly() {
        assert_eq!(cuts(0, 99, 4), [25, 50, 75]);
        assert_eq!(cuts(-5, 4, 2), [0]);
        assert_eq!(cuts(1, 3, 10), [2, 3]);
        assert_eq!(cuts(i64::MIN, i64::MAX, 2), [0]);
        for (min, max, parts) in [(7, 7, 4), (0, 9, 1), (0, 9, 0), (5, 4, 3)] {
            assert_eq!(cuts(min, max, parts), [0i64; 0], "{min} to {max}");
        }
    }
}
