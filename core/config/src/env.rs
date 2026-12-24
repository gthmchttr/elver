//! `${VAR}` in values. It runs on the parsed tree, so whatever a variable holds is one value and
//! can never become structure.

use crate::error::Problems;
use crate::yaml::{Kind, Node};
use serde_json::Value;

pub(crate) type Lookup<'a> = &'a dyn Fn(&str) -> Option<String>;

/// Replaces variables in every value below `node`. Keys are left alone.
pub(crate) fn substitute(node: &mut Node, env: Lookup, problems: &mut Problems) {
    match &mut node.kind {
        Kind::List(items) => items.iter_mut().for_each(|n| substitute(n, env, problems)),
        Kind::Map(entries) => entries.iter_mut().for_each(|(_, n)| substitute(n, env, problems)),
        Kind::Scalar(s) if s.value.is_string() && s.text.contains('$') => {
            match expand(&s.text, env) {
                Ok((text, whole)) => {
                    s.value =
                        if whole && s.plain { typed(&text) } else { Value::String(text.clone()) };
                    s.text = text;
                }
                Err(whys) => {
                    whys.into_iter().for_each(|why| problems.add(node.pos, why));
                    node.kind = Kind::Bad;
                }
            }
        }
        _ => {}
    }
}

/// An unquoted value that is nothing but one variable may be a number or a boolean, but only if
/// writing it back gives the very same characters. `007`, `+1`, `TRUE` and `1.0` stay text.
fn typed(text: &str) -> Value {
    if let Ok(b) = text.parse::<bool>() {
        return b.into();
    }
    let number = text.parse::<i64>().ok().filter(|n| n.to_string() == text);
    number.map_or_else(|| text.into(), Value::from)
}

/// The expanded text, and whether all of it was a single variable.
pub(crate) fn expand(text: &str, env: Lookup) -> Result<(String, bool), Vec<String>> {
    let is_name = |n: &str| {
        !n.starts_with(|c: char| c.is_ascii_digit())
            && !n.is_empty()
            && n.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    };
    if text.strip_prefix('$').is_some_and(is_name) {
        return Err(vec!["a variable is written ${NAME}, with braces (write $$ for a $)".into()]);
    }
    let (mut out, mut errors, mut whole) = (String::new(), vec![], false);
    let mut rest = text;
    while let Some(at) = rest.find('$') {
        out.push_str(&rest[..at]);
        let after = &rest[at + 1..];
        if let Some(r) = after.strip_prefix('$') {
            out.push('$');
            rest = r;
        } else if let Some(body) = after.strip_prefix('{') {
            let Some(end) = body.find('}') else {
                errors.push("`${` has no closing `}` (write $${ for a literal one)".into());
                rest = "";
                break;
            };
            let (name, default) = match body[..end].split_once(":-") {
                Some((name, default)) => (name, Some(default)),
                None => (&body[..end], None),
            };
            whole = at == 0 && rest.len() == text.len() && end + 1 == body.len();
            if !is_name(name) {
                errors.push(
                    "expected ${NAME} or ${NAME:-default}, where NAME is letters, digits and _"
                        .into(),
                );
            } else if default.is_some_and(|d| d.contains("${")) {
                errors.push("a default cannot contain another variable".into());
            } else {
                // As in a shell, a default also stands in for a variable that is empty.
                match (env(name).filter(|v| default.is_none() || !v.is_empty()), default) {
                    (Some(value), _) => out.push_str(&value),
                    (None, Some(default)) => out.push_str(&default.replace("$$", "$")),
                    (None, None) => errors.push(format!(
                        "environment variable {name} is not set (set it, or write \
                         ${{{name}:-default}})"
                    )),
                }
            }
            rest = &body[end + 1..];
        } else {
            out.push('$');
            rest = after;
        }
    }
    out.push_str(rest);
    if errors.is_empty() {
        Ok((out, whole))
    } else {
        Err(errors)
    }
}
