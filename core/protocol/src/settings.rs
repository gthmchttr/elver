//! What a connector accepts in its configuration. One description drives validation, defaults,
//! secret handling and documentation.

use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SettingKind {
    Text,
    Int,
    Bool,
    Choice {
        options: Vec<String>,
    },
    List,
    /// Anything else. The connector must validate it.
    Json,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Setting {
    pub name: String,
    pub kind: SettingKind,
    pub required: bool,
    /// Belongs to the connection or the whole database, so that one stream cannot have its own.
    /// All others can be set for each stream.
    #[serde(default)]
    pub shared: bool,
    /// Never logged, and removed from every error message.
    pub secret: bool,
    pub default: Option<Value>,
    pub help: String,
    /// The lowest and highest number allowed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range: Option<(i64, i64)>,
    /// The setting it takes the place of. Only one of the two can be set, and this one does if that
    /// is required.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaces: Option<String>,
}

impl Setting {
    pub fn required(name: &str, kind: SettingKind, help: &str) -> Self {
        let (name, help) = (name.into(), help.into());
        let (required, shared, secret) = (true, false, false);
        let (default, range, replaces) = (None, None, None);
        Self { name, kind, required, shared, secret, default, help, range, replaces }
    }
    pub fn optional(name: &str, kind: SettingKind, help: &str) -> Self {
        Self { required: false, ..Self::required(name, kind, help) }
    }
    pub fn default(mut self, value: impl Into<Value>) -> Self {
        self.default = Some(value.into());
        self.required = false;
        self
    }
    pub fn shared(mut self) -> Self {
        self.shared = true;
        self
    }
    pub fn secret(mut self) -> Self {
        self.secret = true;
        self
    }

    pub fn replaces(mut self, other: &str) -> Self {
        self.replaces = Some(other.into());
        self
    }

    /// For numbers. Anything else is refused before the connector sees it.
    pub fn between(mut self, lowest: i64, highest: i64) -> Self {
        self.range = Some((lowest, highest));
        self
    }
    pub fn at_least(self, lowest: i64) -> Self {
        self.between(lowest, i64::MAX)
    }

    /// Environment variables are always text, so numbers and booleans may arrive that way.
    fn parse_text(&self, v: &Value) -> Option<Value> {
        let text = v.as_str()?;
        match self.kind {
            SettingKind::Int => text.parse::<i64>().ok().map(Value::from),
            SettingKind::Bool => text.parse::<bool>().ok().map(Value::from),
            _ => None,
        }
    }

    fn accepts(&self, v: &Value) -> bool {
        match &self.kind {
            SettingKind::Text => v.is_string(),
            SettingKind::Int => v
                .as_i64()
                .is_some_and(|n| self.range.is_none_or(|(low, high)| (low..=high).contains(&n))),
            SettingKind::Bool => v.is_boolean(),
            SettingKind::Choice { options } => {
                v.as_str().is_some_and(|s| options.iter().any(|o| o == s))
            }
            SettingKind::List => v.is_array(),
            SettingKind::Json => true,
        }
    }
    fn expected(&self) -> String {
        match &self.kind {
            SettingKind::Text => "text".into(),
            SettingKind::Int => match self.range {
                None => "a whole number".into(),
                Some((low, i64::MAX)) => format!("a whole number, {low} or more"),
                Some((low, high)) => format!("a whole number from {low} to {high}"),
            },
            SettingKind::Bool => "true or false".into(),
            SettingKind::Choice { options } => format!("one of: {}", options.join(", ")),
            SettingKind::List => "a list".into(),
            SettingKind::Json => "any value".into(),
        }
    }
}

/// Checks `config`, reports every problem at once and fills in defaults. Values are never quoted
/// in errors, since a secret may have been put under the wrong name.
pub fn validate(settings: &[Setting], config: Value) -> Result<Value> {
    let mut config = match config {
        Value::Null => Map::new(),
        Value::Object(map) => map,
        _ => return Err(Error::config("settings must be a mapping of names to values")),
    };
    config.retain(|_, v| !v.is_null());
    let mut problems = vec![];
    for s in settings {
        let Some(v) = config.get_mut(&s.name) else { continue };
        if let Some(typed) = s.parse_text(v) {
            *v = typed;
        }
        if !s.accepts(v) {
            let quote = s.kind == SettingKind::Text && (v.is_number() || v.is_boolean());
            let hint = if quote { ", so put it in quotes" } else { "" };
            problems.push(format!("setting {:?} must be {}{hint}", s.name, s.expected()));
        }
    }
    for name in config.keys().filter(|n| settings.iter().all(|s| s.name != **n)) {
        if name == "where" {
            let why = "\"where\" is only for a source that is a database; files are read whole";
            problems.push(why.into());
            continue;
        }
        let near = settings.iter().map(|s| (distance(name, &s.name), &s.name)).min();
        problems.push(match near.filter(|(d, _)| *d <= 2) {
            Some((_, near)) => format!("unknown setting {name:?}, did you mean {near:?}?"),
            None => format!("unknown setting {name:?}"),
        });
    }
    for s in settings {
        let instead = settings.iter().find(|other| other.replaces.as_ref() == Some(&s.name));
        if let Some(instead) = instead.filter(|i| config.contains_key(&i.name)) {
            if config.contains_key(&s.name) {
                let (a, b) = (&instead.name, &s.name);
                problems.push(format!("setting {a:?} takes the place of {b:?}, so set only one"));
            }
            continue;
        }
        match (config.get(&s.name), &s.default) {
            (None, Some(default)) => drop(config.insert(s.name.clone(), default.clone())),
            (None, None) if s.required => problems.push(format!("missing setting {:?}", s.name)),
            _ => {}
        }
    }
    if problems.is_empty() {
        Ok(Value::Object(config))
    } else {
        Err(Error::config(problems.join("; ")))
    }
}

/// How many edits turn one name into the other, to suggest what a typo was meant to be.
pub fn distance(a: &str, b: &str) -> usize {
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn settings() -> Vec<Setting> {
        let modes = SettingKind::Choice { options: vec!["on".into(), "off".into()] };
        vec![
            Setting::required("host", SettingKind::Text, ""),
            Setting::required("password", SettingKind::Text, "").secret(),
            Setting::optional("port", SettingKind::Int, "").default(5432),
            Setting::optional("tls", modes, ""),
        ]
    }

    #[test]
    fn fills_defaults_and_treats_null_as_absent() {
        let got = validate(&settings(), json!({"host": "h", "password": "p", "tls": null}));
        assert_eq!(got.unwrap(), json!({"host": "h", "password": "p", "port": 5432}));
    }

    #[test]
    fn text_becomes_the_declared_type_and_never_the_other_way() {
        let got = validate(&settings(), json!({"host": "h", "password": "0123", "port": "99"}));
        assert_eq!(got.unwrap(), json!({"host": "h", "password": "0123", "port": 99}));
        let e = validate(&settings(), json!({"host": "h", "password": 123})).unwrap_err();
        assert_eq!(e.message, r#"setting "password" must be text, so put it in quotes"#);
    }

    #[test]
    fn one_setting_may_take_the_place_of_another() {
        let text = |name| Setting::required(name, SettingKind::Text, "");
        let settings = [text("path"), Setting::optional("run", SettingKind::List, "")];
        let settings = settings.map(|s| if s.name == "run" { s.replaces("path") } else { s });
        assert_eq!(validate(&settings, json!({"run": []})).unwrap(), json!({"run": []}));
        validate(&settings, json!({"path": "p", "run": null})).unwrap();
        let e = validate(&settings, json!({"path": "p", "run": []})).unwrap_err().message;
        assert_eq!(e, r#"setting "run" takes the place of "path", so set only one"#);
        let e = validate(&settings, json!({})).unwrap_err().message;
        assert_eq!(e, r#"missing setting "path""#);
    }

    #[test]
    fn numbers_stay_in_their_range() {
        let int = |name| Setting::optional(name, SettingKind::Int, "");
        let settings = [int("port").between(1, 65_535), int("rows").at_least(0)];
        validate(&settings, json!({"port": 65_535, "rows": "0"})).unwrap();
        let e = validate(&settings, json!({"port": "0", "rows": -1})).unwrap_err().message;
        assert!(e.contains("\"port\" must be a whole number from 1 to 65535"), "{e}");
        assert!(e.contains("\"rows\" must be a whole number, 0 or more"), "{e}");
    }

    #[test]
    fn reports_every_problem_without_leaking_values() {
        let bad = json!({"pasword": "hunter2", "port": "hunter3", "tls": "maybe"});
        let e = validate(&settings(), bad).unwrap_err().message;
        for part in [
            r#"unknown setting "pasword", did you mean "password"?"#,
            r#"missing setting "host""#,
            r#"missing setting "password""#,
            r#""port" must be a whole number"#,
            r#""tls" must be one of: on, off"#,
        ] {
            assert!(e.contains(part), "{part} not in {e}");
        }
        assert!(!e.contains("hunter"), "{e}");
        let e = validate(&settings(), json!({"host": "h", "password": "p", "where": "a > 1"}));
        let e = e.unwrap_err().message;
        assert_eq!(e, "\"where\" is only for a source that is a database; files are read whole");
    }
}
