//! The setting `where`: a condition in the SQL of the source that says which rows are read.

use crate::protocol::settings::{Setting, SettingKind};
use crate::protocol::{Error, ErrorClass, Filter, Result};
use serde_json::Value;

/// What the user wrote. Only after [`check`](Self::check) is it safe to use in a statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Where(String);

impl Where {
    pub fn setting() -> Setting {
        let help = "read only rows for which this is true: a condition in the SQL of the source, \
                    such as status = 'paid' AND total > 100";
        Setting::optional("where", SettingKind::Text, help)
    }

    /// For [`Config::each`](crate::Config::each).
    pub fn read(config: &Value) -> Result<Option<Self>> {
        let Some(text) = config["where"].as_str().map(str::trim) else { return Ok(None) };
        // Libraries take the first as the end of the statement.
        if text.is_empty() || text.contains('\0') {
            let why = "setting \"where\" must be a condition; leave it out to read all rows";
            return Err(Error::config(why));
        }
        Ok(Some(Self(text.into())))
    }

    /// Has the database say whether this is a condition for `table`, which is quoted. `prepare`
    /// must refuse a statement the database would not run, one that is several, and parameters,
    /// and must run nothing.
    ///
    /// What is accepted both alone and in parentheses is complete: it closes no parenthesis of
    /// ours, has no open quote or comment, and nothing that may follow a condition, like `ORDER BY`.
    pub fn check(&self, table: &str, mut prepare: impl FnMut(&str) -> Result<()>) -> Result<()> {
        let select = format!("SELECT 1 FROM {table} WHERE");
        let accepted = prepare(&format!("{select} {}", self.sql()))
            .and_then(|()| prepare(&format!("{select}\n{}\n", self.0)));
        accepted.map_err(|e| match e.class {
            ErrorClass::Transient | ErrorClass::Disconnected | ErrorClass::Cancelled => e,
            _ => Error::config(format!("`where` cannot be used for {table}: {}", e.message)),
        })
    }

    /// On lines of its own, so that a comment ends with it.
    pub fn sql(&self) -> String {
        format!("(\n{}\n)", self.0)
    }

    /// `condition`, narrowed to these rows if there is a filter.
    pub fn and(filter: Option<&Self>, condition: &str) -> String {
        match filter {
            Some(filter) => format!("{condition} AND {}", filter.sql()),
            None => condition.into(),
        }
    }

    /// For [`StreamInfo`](crate::protocol::StreamInfo): one that is wrong matters only if the
    /// stream is loaded.
    pub fn told(&self, checked: Result<()>) -> Result<Filter> {
        let refused = match checked {
            Err(e) if e.class != ErrorClass::Config => return Err(e),
            checked => checked.err().map(|e| e.message),
        };
        Ok(Filter { condition: self.0.clone(), refused, no_resume: None })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn filter(text: &str) -> Where {
        Where::read(&json!({ "where": text })).unwrap().unwrap()
    }

    #[test]
    fn a_condition_stays_apart_from_what_surrounds_it() {
        assert_eq!(Where::read(&json!({})).unwrap(), None);
        for bad in ["", " \n", "a = 1\0"] {
            let e = Where::read(&json!({ "where": bad })).unwrap_err();
            assert!(e.message.contains("leave it out"), "{e}");
        }
        let filter = filter(" a OR b -- why\n");
        assert_eq!(filter.sql(), "(\na OR b -- why\n)");
        assert_eq!(Where::and(Some(&filter), "x"), "x AND (\na OR b -- why\n)");
        assert_eq!(Where::and(None, "x"), "x");
    }

    #[test]
    fn it_is_checked_in_parentheses_and_alone() {
        let mut asked = vec![];
        let mut accept = |sql: &str| {
            asked.push(sql.to_string());
            Ok(())
        };
        filter("a").check("\"t\"", &mut accept).unwrap();
        let expected = ["SELECT 1 FROM \"t\" WHERE (\na\n)", "SELECT 1 FROM \"t\" WHERE\na\n"];
        assert_eq!(asked, expected);

        let fail = |class| filter("a").check("\"t\"", |_| Err(Error::new(class, "no column a")));
        let wrong = fail(ErrorClass::Schema);
        let told = filter("a").told(wrong).unwrap();
        assert_eq!(told.condition, "a");
        assert_eq!(told.refused.unwrap(), "`where` cannot be used for \"t\": no column a");
        // Says nothing about the condition.
        let lost = fail(ErrorClass::Disconnected);
        assert_eq!(filter("a").told(lost).unwrap_err().class, ErrorClass::Disconnected);
        assert_eq!(filter("a").told(Ok(())).unwrap().refused, None);
    }
}
