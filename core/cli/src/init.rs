//! `elver init`: a pipeline file to start from.

use crate::catalog;
use crate::connectors::{failure, Connector, Connectors};
use crate::ui::{clean, Ui};
use crate::{shell_word, Outcome};
use elver_config::Pipeline;
use elver_protocol::*;
use elver_runner::{Cancel, Failure};
use std::fmt::Write as _;
use std::io::{ErrorKind, IsTerminal, Write as _};
use std::path::Path;
use std::sync::mpsc::{channel, RecvTimeoutError};
use std::sync::Arc;
use std::time::Duration;

pub struct Side {
    name: String,
    /// `None` if the connector could not be asked.
    settings: Option<Vec<Setting>>,
}

pub fn init(
    ui: &Arc<Ui>,
    connectors: &Connectors,
    file: &Path,
    from: Option<String>,
    to: Option<String>,
    cancel: &Cancel,
) -> Result<Outcome, Vec<Failure>> {
    let shown = file.display().to_string();
    let exists = || {
        let what = format!("{shown} already exists, and is never overwritten");
        let next = "give another name, as in: elver init other.yaml";
        vec![failure(what, ErrorClass::Config, next)]
    };
    if file.symlink_metadata().is_ok() {
        return Err(exists());
    }
    for name in [&from, &to].into_iter().flatten() {
        if !is_name(name) {
            let what = format!("{:?} is not the name of a connector", clean(name));
            let next = "use a short name in lower case, as in postgres or duckdb";
            return Err(vec![failure(what, ErrorClass::Config, next)]);
        }
    }
    let (from, to) = match (from, to) {
        (Some(from), Some(to)) => (from, to),
        (from, to) => choose(ui, connectors, file, from, to, cancel)?,
    };

    let waiting = ui.waiting(format!("asking {from} and {to} for their settings"));
    let ask = |name: String, side, role| -> Result<Side, Vec<Failure>> {
        if connectors.require(&[&name]).is_err() {
            return Ok(Side { name, settings: None });
        }
        let asked = Connector::start(connectors, side, &name, cancel).and_then(|c| {
            let caps = c.info().capabilities.clone();
            let feature = if role == Role::Source { Feature::Source } else { Feature::Sink };
            caps.require(feature).map_err(|e| c.blame(e))?;
            c.stop();
            Ok(if role == Role::Source { caps.source_settings } else { caps.sink_settings })
        });
        match asked {
            Ok(settings) => Ok(Side { name, settings: Some(settings) }),
            Err(e) => Err(vec![failure(e.message, e.class, "choose another connector")]),
        }
    };
    let from = ask(from, "source", Role::Source)?;
    let to = ask(to, "destination", Role::Sink)?;
    drop(waiting);

    let text = starter(&from, &to);
    debug_assert!(Pipeline::parse(&text, "x", |_| Some("x".into())).is_ok(), "{text}");
    let written = std::fs::File::options().write(true).create_new(true).open(file);
    written.and_then(|mut f| f.write_all(text.as_bytes())).map_err(|e| match e.kind() {
        ErrorKind::AlreadyExists => exists(),
        _ => {
            let next = "choose a directory that exists and that you may write to";
            vec![failure(format!("cannot write {shown}: {e}"), ErrorClass::Config, next)]
        }
    })?;

    let style = ui.out();
    let mut out = format!(
        "{} {}, which loads from {} to {}.\n",
        style.good("Wrote"),
        clean(&shown),
        from.name,
        to.name
    );
    let mut unknown: Vec<_> =
        [&from, &to].iter().filter(|s| s.settings.is_none()).map(|s| s.name.as_str()).collect();
    unknown.dedup();
    if !unknown.is_empty() {
        let note = format!(
            "Not installed: {}, so its settings are missing from the file. To install it: elver \
             install {}",
            unknown.join(", "),
            unknown.join(" ")
        );
        writeln!(out, "{}", style.warn(&style.wrap(&note, 0))).unwrap();
    }
    let word = shell_word(file);
    let step =
        |n: u32, what: &str, why: &str| format!("  {n}. {what:<w$}  {why}\n", w = word.len() + 14);
    out += "\nNext:\n";
    out += &step(1, &format!("edit {word}"), "fill in the settings, choose the streams");
    out += &step(2, &format!("elver check {word}"), "are both ends reachable?");
    out += &step(3, &format!("elver plan {word}"), "what a run would do, and why");
    out += &step(4, &format!("elver run {word}"), "load");
    Ok(Outcome::said(ui.print(&out)))
}

fn is_name(name: &str) -> bool {
    let ok = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_';
    name.starts_with(|c: char| c.is_ascii_lowercase()) && name.chars().all(ok)
}

/// Asks for the source and the destination that were not given.
fn choose(
    ui: &Arc<Ui>,
    connectors: &Connectors,
    file: &Path,
    from: Option<String>,
    to: Option<String>,
    cancel: &Cancel,
) -> Result<(String, String), Vec<Failure>> {
    let names = connectors.installed();
    let not_said = || {
        let what = match (&from, &to) {
            (None, None) => "the source and the destination are missing",
            (None, _) => "the source is missing",
            _ => "the destination is missing",
        };
        let next = format!(
            "name both, as in: elver init {} --from {} --to {}",
            shell_word(file),
            from.as_deref().unwrap_or("postgres"),
            to.as_deref().unwrap_or("duckdb")
        );
        vec![failure(what, ErrorClass::Config, next)]
    };
    if !std::io::stdin().is_terminal() || !std::io::stderr().is_terminal() {
        return Err(not_said());
    }
    let answers = catalog::ask(ui, connectors, &names, cancel);
    let able = |feature: Feature| -> Vec<&str> {
        let known = names.iter().zip(&answers);
        let able = known.filter(|(_, a)| {
            a.as_ref().is_ok_and(|info| info.capabilities.require(feature).is_ok())
        });
        able.map(|(name, _)| name.as_str()).collect()
    };
    let one = |given: &Option<String>, side: &str, feature| match given {
        Some(name) => Ok(name.clone()),
        None => pick(ui, side, &able(feature), cancel)?.ok_or_else(not_said),
    };
    Ok((one(&from, "Source", Feature::Source)?, one(&to, "Destination", Feature::Sink)?))
}

/// One of `names` by its number or name, or another connector by its name. `None` if there is no
/// answer to come.
fn pick(
    ui: &Ui,
    side: &str,
    names: &[&str],
    cancel: &Cancel,
) -> Result<Option<String>, Vec<Failure>> {
    let style = ui.err();
    let wide = names.len().to_string().len();
    let mut list = format!("{}\n", style.bold(side));
    for (i, name) in names.iter().enumerate() {
        writeln!(list, "  {}  {}", style.dim(&format!("{:>wide$}", i + 1)), style.name(name))
            .unwrap();
    }
    ui.say(list.trim_end());
    let asked = if names.is_empty() { "Name of a connector" } else { "Number or name" };
    loop {
        eprint!("{asked}: ");
        // In a thread, as Ctrl-C does not end a read.
        let (tx, rx) = channel();
        std::thread::spawn(move || {
            let mut line = String::new();
            _ = tx
                .send(std::io::stdin().read_line(&mut line).ok().filter(|n| *n > 0).map(|_| line));
        });
        let line = loop {
            match rx.recv_timeout(Duration::from_millis(50)) {
                Ok(line) => break line,
                Err(RecvTimeoutError::Timeout) if !cancel.is_set() => {}
                Err(_) => {
                    eprintln!();
                    return Err(vec![]);
                }
            }
        };
        let Some(line) = line else {
            eprintln!();
            return Ok(None);
        };
        let answer = line.trim();
        let number = answer.parse::<usize>().ok().and_then(|n| names.get(n.checked_sub(1)?));
        if let Some(name) = number {
            return Ok(Some((*name).to_owned()));
        }
        if is_name(answer) {
            return Ok(Some(answer.to_owned()));
        }
        if !answer.is_empty() {
            ui.say(&style.warn(&format!("There is no {:?} to choose.", clean(answer))));
        }
    }
}

fn starter(from: &Side, to: &Side) -> String {
    let mut out = String::from(
        "# Check this file with `elver check`, see what it does with `elver plan`, load with\n\
         # `elver run`. ${NAME} stands for an environment variable: keep passwords there.\n\n",
    );
    for (key, prefix, side) in [("from", "SOURCE", from), ("to", "DESTINATION", to)] {
        writeln!(out, "{key}:\n  {}:", side.name).unwrap();
        let Some(settings) = &side.settings else {
            out += "    # its settings, as in\n    # name: value\n\n";
            continue;
        };
        let (required, optional): (Vec<_>, Vec<_>) = settings.iter().partition(|s| s.required);
        for s in required {
            let (name, help) = setting(s, prefix);
            writeln!(out, "    # {help} (required)\n    {name}").unwrap();
        }
        // One line each, as there can be many.
        let optional: Vec<_> = optional.into_iter().map(|s| setting(s, prefix)).collect();
        let wide = optional.iter().map(|(name, _)| name.chars().count()).max().unwrap_or(0);
        if wide > 0 {
            out += "    # Optional:\n";
        }
        for (name, help) in optional {
            writeln!(out, "    # {name:<wide$}  # {help}").unwrap();
        }
        out.push('\n');
    }
    out += "# Every table the source has. Or name them, with settings of their own:\n\
            #   streams:\n\
            #     - orders\n\
            #     - customers: { read: { cursor: updated_at }, write: merge }\n\
            streams: all\n";
    out
}

/// What a setting is for, the values it takes and what it is if left out.
pub fn meaning(s: &Setting) -> String {
    let mut help = clean(&s.help);
    if let SettingKind::Choice { options } = &s.kind {
        write!(help, "; one of {}", options.join(", ")).unwrap();
    }
    if let Some(default) = s.default.as_ref().filter(|_| !s.secret) {
        write!(help, "; {default} if left out").unwrap();
    }
    help
}

/// `name:`, with a value if it should come from the environment, and what it means.
fn setting(s: &Setting, prefix: &str) -> (String, String) {
    let plain = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '-';
    let name = if s.name.chars().all(plain) {
        s.name.clone()
    } else {
        serde_json::json!(s.name).to_string()
    };
    let value = if s.secret {
        let upper = |c: char| if c.is_ascii_alphanumeric() { c.to_ascii_uppercase() } else { '_' };
        format!(" ${{{prefix}_{}}}", s.name.chars().map(upper).collect::<String>())
    } else {
        String::new()
    };
    (format!("{name}:{value}"), meaning(s))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_starter_is_valid_whatever_the_connector_needs() {
        let settings = vec![
            Setting::optional("port", SettingKind::Int, "Port\nof the server").default(5432),
            Setting::required("url", SettingKind::Text, "Where it is: a # URL").secret(),
            Setting::required("odd: name", SettingKind::Text, "Odd"),
        ];
        let side = |settings| Side { name: "x".into(), settings };
        for (from, to) in
            [(Some(settings.clone()), Some(vec![])), (None, Some(settings)), (None, None)]
        {
            let known = from.is_some();
            let text = starter(&side(from), &side(to));
            let p = Pipeline::parse(&text, "x", |name| Some(format!("value of {name}")))
                .unwrap_or_else(|e| panic!("{e}\n{text}"));
            if known {
                assert_eq!(p.source.settings["url"], "value of SOURCE_URL");
                assert!(p.source.settings["odd: name"].is_null() && text.contains("5432 if left"));
            }
        }
    }
}
