//! Dates and times as MySQL writes them.

pub const DAY_MICROS: i64 = 86_400_000_000;

/// Days since 1970. `None` if there is no such day.
pub fn days(year: u16, month: u8, day: u8) -> Option<i32> {
    if month == 0 || day == 0 {
        return None;
    }
    // Counts from March, so that a leap day is the last day of a year.
    let (month, year) = (i32::from(month), i32::from(year));
    let year = if month <= 2 { year - 1 } else { year };
    let (era, of_era) = (year.div_euclid(400), year.rem_euclid(400));
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + i32::from(day) - 1;
    Some(era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year - 719_468)
}

/// Year, month and day of a day since 1970.
pub fn civil(days: i64) -> (i64, u8, u8) {
    let days = days + 719_468;
    let (era, of_era) = (days.div_euclid(146_097), days.rem_euclid(146_097));
    let of_400 = (of_era - of_era / 1460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * of_400 + of_400 / 4 - of_400 / 100);
    let shifted = (5 * of_year + 2) / 153;
    let day = of_year - (153 * shifted + 2) / 5 + 1;
    let month = if shifted < 10 { shifted + 3 } else { shifted - 9 };
    (of_400 + era * 400 + i64::from(month <= 2), month as u8, day as u8)
}

fn two(out: &mut Vec<u8>, number: u8) {
    out.extend([b'0' + number / 10 % 10, b'0' + number % 10]);
}

/// Returns `false` and writes nothing if the year is not one that MySQL takes: 1000 to 9999.
pub fn put_date(out: &mut Vec<u8>, days: i64) -> bool {
    let (year, month, day) = civil(days);
    if !(1000..=9999).contains(&year) {
        return false;
    }
    two(out, (year / 100) as u8);
    two(out, (year % 100) as u8);
    out.push(b'-');
    two(out, month);
    out.push(b'-');
    two(out, day);
    true
}

/// Up to 99 hours.
pub fn put_clock(out: &mut Vec<u8>, micros: i64) {
    let seconds = micros / 1_000_000;
    two(out, (seconds / 3600) as u8);
    out.push(b':');
    two(out, (seconds / 60 % 60) as u8);
    out.push(b':');
    two(out, (seconds % 60) as u8);
    let micros = micros % 1_000_000;
    if micros != 0 {
        out.push(b'.');
        two(out, (micros / 10_000) as u8);
        two(out, (micros / 100 % 100) as u8);
        two(out, (micros % 100) as u8);
    }
}

pub fn put_moment(out: &mut Vec<u8>, micros: i64) -> bool {
    let written = put_date(out, micros.div_euclid(DAY_MICROS));
    if written {
        out.push(b' ');
        put_clock(out, micros.rem_euclid(DAY_MICROS));
    }
    written
}

/// For bounds, which may be in any year.
pub fn date(days: i64) -> String {
    let (year, month, day) = civil(days);
    format!("{year:04}-{month:02}-{day:02}")
}

pub fn moment(micros: i64) -> String {
    let mut clock = vec![];
    put_clock(&mut clock, micros.rem_euclid(DAY_MICROS));
    format!("{} {}", date(micros.div_euclid(DAY_MICROS)), String::from_utf8_lossy(&clock))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn days_and_dates_are_the_same() {
        for (y, m, d, expected) in [
            (1970, 1, 1, 0),
            (2000, 2, 29, 11_016),
            (2000, 3, 1, 11_017),
            (9999, 12, 31, 2_932_896),
            (1000, 1, 1, -354_285),
        ] {
            assert_eq!(days(y, m, d), Some(expected));
            assert_eq!(date(expected.into()), format!("{y:04}-{m:02}-{d:02}"));
            let mut out = vec![];
            assert!(put_date(&mut out, expected.into()));
            assert_eq!(out, date(expected.into()).as_bytes());
        }
        for day in -354_285..=2_932_896 {
            let (y, m, d) = civil(day.into());
            assert_eq!(days(y as u16, m, d), Some(day));
        }
        assert_eq!((days(2024, 0, 1), days(2024, 1, 0)), (None, None));
        assert!(!put_date(&mut vec![], -354_286));
        assert!(!put_moment(&mut vec![], 2_932_897 * DAY_MICROS));
    }

    #[test]
    fn moments() {
        assert_eq!(moment(-1), "1969-12-31 23:59:59.999999");
        assert_eq!(moment(3_600_000_000), "1970-01-01 01:00:00");
        assert_eq!(moment(1_020_304), "1970-01-01 00:00:01.020304");
    }
}
