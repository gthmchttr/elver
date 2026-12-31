//! The source settings `infinite_dates` and `infinite_timestamps`, for databases whose dates and
//! timestamps can be infinite. No destination can be told of infinity on the way, so it either
//! makes its row a bad one or becomes empty.

use crate::protocol::settings::{Setting, SettingKind};
use crate::{ByStream, Config, Error, Result};
use serde_json::Value;
use std::collections::BTreeMap;

const NAMES: [&str; 2] = ["infinite_dates", "infinite_timestamps"];
/// The columns that are not named.
const OTHERS: &str = "*";

/// What one stream does with infinity: dates first, then timestamps.
#[derive(Debug, Clone, Default)]
pub struct Infinite([Rule; 2]);

#[derive(Debug, Clone, Default)]
struct Rule {
    /// Whether it becomes empty, for the columns that are not named.
    others: bool,
    named: BTreeMap<String, bool>,
    /// Given for many streams, so that a named column need not be in each of them.
    broad: bool,
}

impl Infinite {
    pub fn settings() -> [Setting; 2] {
        ["date", "timestamp"].map(|kind| {
            let help = format!(
                "an infinite {kind}: reject (the row is a bad row) or \"null\" (it becomes empty), \
                 or a mapping of column names to these, with \"*\" for the other columns; default \
                 reject"
            );
            Setting::optional(&format!("infinite_{kind}s"), SettingKind::Json, &help)
        })
    }

    pub fn read(config: &Config) -> Result<ByStream<Self>> {
        config.each_own(|own, config| {
            let mut rules = Self::default();
            for (name, rule) in NAMES.into_iter().zip(&mut rules.0) {
                *rule = Rule::new(name, &config[name])?;
                rule.broad = own.is_none_or(|o| !o.sets(name) || o.stream.name.ends_with('*'));
            }
            Ok(rules)
        })
    }

    /// Which columns of a table turn infinity into an empty value. A column is its name, whether it
    /// is a timestamp if it is a date or one, and whether it can be empty. `elsewhere` says whether
    /// any table has a column of this name and kind.
    pub fn emptied<'a>(
        &self,
        table: &str,
        columns: impl Iterator<Item = (&'a str, Option<bool>, bool)>,
        mut elsewhere: impl FnMut(&str, bool) -> Result<bool>,
    ) -> Result<Vec<bool>> {
        let columns: Vec<_> = columns.collect();
        for (kind, (setting, rule)) in NAMES.iter().zip(&self.0).enumerate() {
            let timestamp = kind == 1;
            for name in rule.named.keys() {
                let here = columns.iter().any(|c| c.0 == name && c.1 == Some(timestamp));
                if !here && !(rule.broad && elsewhere(name, timestamp)?) {
                    let what = if timestamp { "timestamp" } else { "date" };
                    let place = if rule.broad { "any table" } else { table };
                    return Err(Error::config(format!(
                        "{setting}: there is no {what} column {name:?} in {place}"
                    )));
                }
            }
        }
        let emptied = |(name, timestamp, nullable): (&str, Option<bool>, bool)| {
            let Some(timestamp) = timestamp else { return Ok(false) };
            let (setting, rule) = (NAMES[usize::from(timestamp)], &self.0[usize::from(timestamp)]);
            // What was not said about this column by name stays reject where it cannot be empty.
            let Some(&empty) = rule.named.get(name) else { return Ok(rule.others && nullable) };
            if empty && !nullable {
                return Err(Error::config(format!(
                    "{setting}: column {name:?} of {table} cannot be empty; leave it at reject"
                )));
            }
            Ok(empty)
        };
        columns.into_iter().map(emptied).collect()
    }
}

impl Rule {
    fn new(setting: &str, value: &Value) -> Result<Self> {
        let empties = |value: &Value| match value.as_str() {
            Some("reject") => Ok(false),
            Some("null") => Ok(true),
            Some("keep") => Err(Error::config(format!(
                "{setting}: keep is not supported, as infinity cannot be carried to a destination"
            ))),
            _ => Err(Error::config(format!("{setting} must be one of reject, \"null\""))),
        };
        let mut rule = Self::default();
        match value {
            Value::Null => {}
            Value::Object(columns) => {
                for (name, value) in columns {
                    // YAML reads an unquoted null as no value.
                    let empty = if value.is_null() { true } else { empties(value)? };
                    match name.as_str() {
                        OTHERS => rule.others = empty,
                        _ => drop(rule.named.insert(name.clone(), empty)),
                    }
                }
            }
            value => rule.others = empties(value)?,
        }
        Ok(rule)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn rules(dates: Value, broad: bool) -> Infinite {
        let mut rule = Rule::new("infinite_dates", &dates).unwrap();
        rule.broad = broad;
        Infinite([rule, Rule::default()])
    }

    #[test]
    fn columns_and_what_is_refused() {
        let columns = || {
            [("a", Some(false), true), ("b", Some(false), false), ("t", Some(true), true)]
                .into_iter()
        };
        let emptied =
            |dates, broad| rules(dates, broad).emptied("x", columns(), |name, _| Ok(name == "far"));
        let got = emptied(json!({"*": null, "b": "reject"}), false).unwrap();
        assert_eq!(got, [true, false, false]);
        assert_eq!(emptied(json!("null"), false).unwrap(), got);
        assert_eq!(emptied(json!({"*": "null"}), false).unwrap(), got);
        assert_eq!(emptied(json!({"a": "null", "far": "null"}), true).unwrap(), got);
        for (dates, broad, why) in [
            (json!({"b": "null"}), false, "cannot be empty"),
            (json!({"far": "null"}), false, "no date column \"far\" in x"),
            (json!({"t": "null"}), true, "no date column \"t\" in any table"),
        ] {
            let e = emptied(dates, broad).unwrap_err().message;
            assert!(e.contains(why), "{e}");
        }
        for bad in [json!("keep"), json!({"a": "drop"}), json!(1)] {
            assert!(Rule::new("infinite_dates", &bad).is_err(), "{bad}");
        }
    }
}
