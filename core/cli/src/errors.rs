//! `elver errors`: gives saved bad rows back as they were.

use crate::connectors::{failure, Connector, Connectors};
use crate::preview::batches;
use crate::ui::{clean, clean_lines, count, Ui};
use crate::{label, Outcome};
use arrow::array::{Array, AsArray, RecordBatch};
use elver_config::{Endpoint, Names, Pipeline, Stream};
use elver_protocol::*;
use elver_runner::{Cancel, Failure, ALL};
use std::io::IsTerminal;
use std::sync::Arc;

struct Row {
    source: Option<String>,
    raw: Option<Vec<u8>>,
    format: String,
    header: Option<Vec<u8>>,
}

pub fn errors(
    ui: &Arc<Ui>,
    connectors: &Connectors,
    pipeline: &Pipeline,
    stream: &str,
    from: Option<&str>,
    cancel: &Cancel,
) -> Result<Outcome, Vec<Failure>> {
    let end = &pipeline.sink;
    connectors.require(&[&pipeline.source.connector, &end.connector])?;
    let fail = |e: Error| {
        let next = match e.class {
            ErrorClass::Config => "correct `to` in the pipeline file and try again",
            ErrorClass::Cancelled => "run it again whenever you like",
            _ => "make sure that the destination is running and can be reached, then try again",
        };
        vec![failure(connectors.scrub.apply(&e.message), e.class, next)]
    };
    let waiting = ui.waiting(format!("reading from {}", end.connector));
    let start = |side, end: &Endpoint| Connector::start(connectors, side, &end.connector, cancel);
    let saved = start("destination", end).map_err(fail)?;
    let source = start("source", &pipeline.source).map_err(fail)?;
    let names = Names::new(source.capabilities(), saved.capabilities());
    source.stop();
    let (table, one) = table(pipeline, stream, &names)?;
    // The connector is told which one to look for.
    let pipeline = &Pipeline { streams: vec![one], ..pipeline.clone() };
    if let Some(storage) = pipeline.storage_for(saved.capabilities()) {
        saved.call(storage).map_err(fail)?;
    }
    saved.call(pipeline.configure(Role::Saved, &names)).map_err(fail)?;
    let mut why = None;
    let found = match saved.call(Request::Discover) {
        Ok(Response::Streams { streams }) => streams,
        Ok(other) => return saved.unexpected(&other).map_err(fail),
        // An empty folder is an error for a source, but so is a wrong password.
        Err(e) if e.class == ErrorClass::Config => {
            why = Some(connectors.scrub.apply(&e.message));
            vec![]
        }
        Err(e) => return Err(fail(e)),
    };
    let namespace = |f: &StreamInfo| {
        // Not every connector has schemas.
        [&table.namespace, &f.id.namespace].contains(&&None) || f.id.namespace == table.namespace
    };
    let ours = |f: &&StreamInfo| {
        let has = |name: &str| f.schema.fields.iter().any(|c| c.name == name);
        f.id.name == table.name
            && namespace(f)
            && errors_schema().fields.iter().all(|c| has(&c.name))
    };
    let matching: Vec<_> = found.iter().filter(ours).collect();
    let info = match matching[..] {
        [one] => one,
        [] => {
            let next = "with `errors: true` in the settings, the next run saves them there";
            let (what, next) = match why {
                None => (format!("no bad rows are saved in {}", label(&table)), next.into()),
                Some(why) => (
                    format!("no bad rows were found in {}: {why}", label(&table)),
                    format!("correct `to` in the pipeline file if it is wrong; {next}"),
                ),
            };
            return Err(vec![failure(what, ErrorClass::Config, next)]);
        }
        _ => {
            let what = format!("there are several tables named {}", label(&table));
            let next = "name the one to use with its schema in `errors`";
            return Err(vec![failure(what, ErrorClass::Config, next)]);
        }
    };
    let rows = read(&saved, &info.id, cancel).map_err(fail)?;
    saved.stop();
    drop(waiting);

    let mut rows = rows;
    if let Some(from) = from {
        rows.retain(|r| r.source.as_deref() == Some(from));
    }
    let lost = rows.iter().filter(|r| r.raw.is_none()).count() as u64;
    rows.retain(|r| r.raw.is_some());
    if let Some(other) =
        rows.iter().find(|r| (&r.format, &r.header) != (&rows[0].format, &rows[0].header))
    {
        let named = |r: &Row| r.source.as_deref().map_or("a table".into(), clean);
        let what = format!(
            "the bad rows have different columns, such as those of {} and {}",
            named(&rows[0]),
            named(other)
        );
        let next = "choose the file whose rows you want with --source";
        return Err(vec![failure(what, ErrorClass::Config, next)]);
    }
    let mut out = vec![];
    for (i, row) in rows.iter().enumerate() {
        if let Some(header) = row.header.as_ref().filter(|_| i == 0) {
            out.extend(header);
            if !header.ends_with(b"\n") {
                out.push(b'\n');
            }
        }
        let start = out.len();
        out.extend(row.raw.iter().flatten());
        if row.format == "json" {
            // Line breaks can only be between values, and here each object needs a line.
            out[start..].iter_mut().filter(|b| matches!(b, b'\n' | b'\r')).for_each(|b| *b = b' ');
        }
        out.push(b'\n');
    }
    let printed =
        if std::io::stdout().is_terminal() { ui.print(&shown(&out)) } else { ui.write(&out) };
    let mut said = format!("{} from {}.", count(rows.len() as u64, "bad row"), label(&table));
    if lost > 0 {
        said += &format!(" Of {}, the content is not saved.", count(lost, "more row"));
    }
    ui.say(&said);
    Ok(Outcome::said(printed))
}

/// Where the bad rows of a stream are, which may be named as in the source or the destination.
fn table(
    pipeline: &Pipeline,
    stream: &str,
    names: &Names,
) -> Result<(StreamId, Stream), Vec<Failure>> {
    let refuse = |what: String, next: &str| Err(vec![failure(what, ErrorClass::Config, next)]);
    let known = |s: &&Stream| {
        let named = |id: &StreamId| label(id) == stream || id.name == stream;
        s.source.name != ALL && (named(&s.target) || named(&s.source))
    };
    let streams: Vec<_> = pipeline.streams.iter().map(|s| names.settle(s)).collect();
    let mut one = match streams.iter().find(known) {
        Some(s) => s.clone(),
        None => {
            let Some(all) = pipeline.streams.iter().find(|s| s.source.name == ALL) else {
                let what = format!("the file has no stream {stream:?}");
                return refuse(what, "choose one of the streams in the file");
            };
            let mut one = all.clone();
            let (namespace, name) = match stream.rsplit_once('.') {
                Some((namespace, name)) => (Some(namespace.to_owned()), name),
                None => (None, stream),
            };
            // Unless it is moved to another, each table keeps its schema.
            if one.target.namespace == one.source.namespace {
                one.target.namespace = one.target.namespace.or(namespace);
            }
            one.target.name = name.into();
            names.settle(&one)
        }
    };
    one.source.name = one.target.name.clone();
    one.renamed = true;
    match one.errors_target() {
        Some(target) => Ok((target, one)),
        None => {
            let what = format!("the bad rows of {stream} are not saved");
            refuse(what, "set `errors: true` in the settings and run it again")
        }
    }
}

fn read(saved: &Connector, id: &StreamId, cancel: &Cancel) -> Result<Vec<Row>> {
    let streams = vec![StreamOpen { stream: id.clone(), cursor: None, repeats: false }];
    saved.call(Request::OpenRead(OpenSpec { streams, mode: ReadMode::Table }))?;
    let columns = ["source", "raw", "format", "header"].map(String::from).to_vec();
    let spec = ReadSpec {
        columns: Some(columns),
        window: None,
        target_partitions: 1,
        max_rejected: 0,
        required: vec![],
        keep_rejected: false,
    };
    let plan = match saved.call(Request::PlanRead { stream: 0, spec })? {
        Response::ReadPlan(plan) => plan,
        other => return saved.unexpected(&other),
    };
    let (batches, _) = batches(saved, plan.partitions, usize::MAX, cancel)?;
    batches
        .iter()
        .map(rows)
        .collect::<Result<Vec<_>>>()
        .map(|all| all.into_iter().flatten().collect())
}

fn rows(batch: &RecordBatch) -> Result<Vec<Row>> {
    let column = |name: &str| {
        let texts = batch.column_by_name(name).and_then(|c| c.as_string_opt::<i32>());
        texts.ok_or_else(|| Error::fatal(format!("the column {name} is not text")))
    };
    let (source, raw, format, header) =
        (column("source")?, column("raw")?, column("format")?, column("header")?);
    let text = |c: &arrow::array::StringArray, i| c.is_valid(i).then(|| c.value(i).to_owned());
    Ok((0..batch.num_rows())
        .map(|i| {
            let format = text(format, i).unwrap_or_default();
            let coded = format.strip_suffix(" base64");
            let bytes = |t: String| match coded {
                Some(_) => decode(&t),
                None => t.into_bytes(),
            };
            Row {
                source: text(source, i),
                raw: text(raw, i).map(bytes),
                header: text(header, i).filter(|h| !h.is_empty()).map(bytes),
                format: coded.unwrap_or(&format).into(),
            }
        })
        .collect())
}

/// The rows as a terminal can show them. What is said next begins on a line of its own.
fn shown(rows: &[u8]) -> String {
    match rows {
        [] => String::new(),
        _ => clean_lines(&String::from_utf8_lossy(rows)) + "\n",
    }
}

/// The other way round of what bytes that are not text are saved as.
fn decode(text: &str) -> Vec<u8> {
    let digit = |b: u8| match b {
        b'A'..=b'Z' => Some(b - b'A'),
        b'a'..=b'z' => Some(b - b'a' + 26),
        b'0'..=b'9' => Some(b - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    };
    let digits: Vec<_> = text.bytes().filter_map(digit).collect();
    let mut out = vec![];
    for part in digits.chunks(4) {
        let n = part.iter().fold(0u32, |n, d| n << 6 | u32::from(*d)) << (6 * (4 - part.len()));
        out.extend(&n.to_be_bytes()[1..part.len().max(1)]);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_on_a_terminal_end_their_line() {
        assert_eq!(shown(b"id\n1\x1b[2J\n").matches('\n').count(), 2);
        assert!(shown(b"id\n1\n").ends_with("1\n") && shown(b"").is_empty());
    }

    #[test]
    fn coded_bytes_come_back() {
        for (coded, plain) in [
            ("", &b""[..]),
            ("Zg==", b"f"),
            ("Zm8=", b"fo"),
            ("Zm9v", b"foo"),
            ("//79/A==", &[255, 254, 253, 252]),
        ] {
            assert_eq!(decode(coded), plain);
        }
    }
}
