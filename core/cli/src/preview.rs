//! `elver preview`: a few rows of a source stream. The runner can only move rows into a sink, so
//! this takes the sink's place in one lane, and stops the source once it has seen enough.

use crate::connectors::{failure, Connector, Connectors};
use crate::ui::{clean, count, table, text_column, Cell, Column, Room, Style, Ui};
use crate::{label, type_name, Outcome};
use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::TimestampMicrosecondType;
use arrow::ipc::reader::StreamReader;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use elver_config::{Limit, Pipeline};
use elver_protocol::client::InFlight;
use elver_protocol::*;
use elver_runner::stdio::Input;
use elver_runner::{Cancel, Failure, LaneDir, ALL};
use std::fmt::Write;
use std::io::{BufReader, ErrorKind};
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::mpsc::{channel, RecvTimeoutError};
use std::sync::Arc;
use std::time::Duration;

/// Longer values are cut, or one text would push everything else off the screen.
const LONGEST: usize = 40;
const POLL: Duration = Duration::from_millis(20);
/// How long the source gets to say why a lane broke.
const REASON: Duration = Duration::from_secs(2);

struct Rows {
    schema: Schema,
    cells: Vec<Vec<Cell>>,
    /// There are no others.
    all: bool,
}

pub fn preview(
    ui: &Arc<Ui>,
    connectors: &Connectors,
    pipeline: &Pipeline,
    wanted: Option<&str>,
    limit: usize,
    cancel: &Cancel,
) -> Result<Outcome, Vec<Failure>> {
    let end = &pipeline.source;
    connectors.require(&[&end.connector])?;
    let fail = |e: Error| {
        let next = match e.class {
            ErrorClass::Config => "correct `from` in the pipeline file and try again",
            ErrorClass::BadRows => {
                "correct the data in the source, or set `max_rejected` to skip rows like this one"
            }
            ErrorClass::Cancelled => "run it again whenever you like",
            _ => "make sure that the source is running and can be reached, then try again",
        };
        vec![failure(connectors.scrub.apply(&e.message), e.class, next)]
    };
    let waiting = ui.waiting(format!("reading from {}", end.connector));
    let source = Connector::configured(connectors, pipeline, Role::Source, Input::Take, cancel)
        .map_err(fail)?;
    let found = match source.call(Request::Discover).map_err(fail)? {
        Response::Streams { streams } => streams,
        other => return source.unexpected(&other).map_err(fail),
    };
    let info = choose(pipeline, &found, wanted)?;
    let rows = read(&source, pipeline, info, limit, cancel).map_err(fail)?;
    source.stop();
    drop(waiting);

    Ok(Outcome::said(ui.print(&show(ui.out(), info, rows, wanted.is_none(), &found))))
}

/// The stream to show: the one that was named, or else the first of the pipeline.
fn choose<'a>(
    pipeline: &Pipeline,
    found: &'a [StreamInfo],
    wanted: Option<&str>,
) -> Result<&'a StreamInfo, Vec<Failure>> {
    let named = |name: &str| {
        let exact = found.iter().find(|f| label(&f.id) == name);
        exact
            .map(|f| vec![f])
            .unwrap_or_else(|| found.iter().filter(|f| f.id.name == name).collect())
    };
    let (name, matching) = match (wanted, &pipeline.streams[0].source) {
        (Some(name), _) => (name.to_owned(), named(name)),
        (None, id) if id.name == ALL => {
            let inside = |f: &&StreamInfo| id.namespace.is_none() || f.id.namespace == id.namespace;
            (label(id), found.iter().find(inside).into_iter().collect())
        }
        (None, id) => (label(id), named(&label(id))),
    };
    if let [one] = matching[..] {
        return Ok(one);
    }
    let list = |streams: &mut dyn Iterator<Item = &StreamInfo>| {
        let names: Vec<_> = streams.map(|f| clean(&label(&f.id))).collect();
        match names.len() {
            0 => "none".into(),
            n if n > 20 => format!("{} and {} more", names[..20].join(", "), n - 20),
            _ => names.join(", "),
        }
    };
    let (what, next) = if matching.is_empty() {
        let next = format!("choose one of the source's streams: {}", list(&mut found.iter()));
        (format!("the source has no stream {name:?}"), next)
    } else {
        let next = format!("choose one: {}", list(&mut matching.iter().copied()));
        (format!("the source has several streams named {name:?}"), next)
    };
    Err(vec![failure(what, ErrorClass::Config, next)])
}

fn read(
    source: &Connector,
    pipeline: &Pipeline,
    info: &StreamInfo,
    limit: usize,
    cancel: &Cancel,
) -> Result<Rows> {
    // Reading changes instead could make a source keep a log, which is no matter for a preview.
    source.info().capabilities.require(Feature::ReadTable).map_err(|e| source.blame(e))?;
    // The options the pipeline gives this stream, if it has any for it.
    let same = |s: &&elver_config::Stream| {
        let namespace = s.source.namespace.is_none() || s.source.namespace == info.id.namespace;
        namespace && (s.source.name == info.id.name || s.source.name == ALL)
    };
    let options = pipeline.streams.iter().filter(same).min_by_key(|s| s.source.name == ALL);

    let stream = StreamOpen { stream: info.id.clone(), cursor: None, repeats: false };
    let open = OpenSpec { streams: vec![stream], mode: ReadMode::Table };
    source.call(Request::OpenRead(open))?;
    let spec = ReadSpec {
        columns: options.and_then(|s| s.columns.clone()),
        window: None,
        target_partitions: 1,
        max_rejected: match options.map_or(Limit::NONE, |s| s.max_rejected) {
            Limit::Rows(n) => n,
            Limit::Percent(_) | Limit::All => u64::MAX,
        },
        required: vec![],
        keep_rejected: false,
    };
    let plan = match source.call(Request::PlanRead { stream: 0, spec })? {
        Response::ReadPlan(plan) => plan,
        other => return source.unexpected(&other),
    };
    let (batches, all) = batches(source, plan.partitions, limit, cancel)?;
    let unshown = |e| Error::fatal(format!("the rows cannot be shown: {e}"));
    let mut cells = vec![];
    for batch in &batches {
        cells.extend(format(batch, &plan.schema).map_err(unshown)?);
    }
    Ok(Rows { schema: plan.schema, cells, all })
}

/// The first rows of a stream that is open and planned, and whether those are all.
pub fn batches(
    source: &Connector,
    partitions: Vec<Partition>,
    limit: usize,
    cancel: &Cancel,
) -> Result<(Vec<RecordBatch>, bool)> {
    let dir = LaneDir::new()?;
    let (mut out, mut left) = (vec![], limit);
    for (i, partition) in partitions.into_iter().enumerate() {
        let lane = LaneSpec::new(dir.path(), &i.to_string())?;
        let listener = UnixListener::bind(&lane.path)?;
        listener.set_nonblocking(true)?;
        let request = Request::ReadPartition { stream: 0, partition, lane: lane.clone() };
        let reply = source.send(request)?;
        // One more than needed tells whether there are any others.
        let more = left.saturating_add(1);
        let (more, all) = receive(source, &listener, &lane, &reply, more, cancel)?;
        let all = all && more.iter().map(RecordBatch::num_rows).sum::<usize>() <= left;
        for batch in more {
            let take = batch.num_rows().min(left);
            left -= take;
            out.push(batch.slice(0, take));
        }
        if !all {
            return Ok((out, false));
        }
    }
    Ok((out, true))
}

/// The first rows of a lane, and whether that was the whole lane.
fn receive(
    source: &Connector,
    listener: &UnixListener,
    lane: &LaneSpec,
    reply: &InFlight,
    limit: usize,
    cancel: &Cancel,
) -> Result<(Vec<RecordBatch>, bool)> {
    // A short lane can be done before anyone has looked at it.
    let mut answer = None;
    let stream = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {}
            Err(e) => return Err(e.into()),
        }
        // The source connected before it answered, so by now that would have been seen.
        if let Some(Ok(answer)) = &answer {
            return source.unexpected(answer);
        }
        if cancel.is_set() {
            return Err(Error::cancelled());
        }
        match reply.wait_timeout(POLL) {
            Some(Err(e)) => return Err(source.blame(e)),
            done => answer = done,
        }
    };
    // Some platforms let accepted sockets inherit this from the listener.
    stream.set_nonblocking(false)?;
    // Reading blocks, so it happens on the side. It ends at the latest when the source does.
    let (tx, rx) = channel();
    let token = lane.token.clone();
    std::thread::spawn(move || drop(tx.send(lane_batches(stream, &token, limit))));
    let got = loop {
        match rx.recv_timeout(POLL) {
            Ok(got) => break got,
            Err(RecvTimeoutError::Timeout) if cancel.is_set() => return Err(Error::cancelled()),
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => {
                return Err(Error::fatal("the rows cannot be shown"))
            }
        }
    };
    match got {
        Ok((rows, false)) => Ok((rows, false)),
        // The source has the last word on whether that was everything, and on what went wrong.
        got => match (answer.or_else(|| reply.wait_timeout(REASON)), got) {
            (Some(Err(e)), _) => Err(source.blame(e)),
            (Some(Ok(_)), Ok(got)) => Ok(got),
            (_, Err(e)) => Err(source.blame(e)),
            (None, Ok(_)) => Err(source.blame(Error::fatal("did not say that it was done"))),
        },
    }
}

fn lane_batches(stream: UnixStream, token: &str, limit: usize) -> Result<(Vec<RecordBatch>, bool)> {
    let mut input = BufReader::new(stream);
    lane::read_header(&mut input, token)?;
    let mut reader = StreamReader::try_new(input, None).map_err(lane::broken)?;
    let (mut out, mut rows, mut left) = (vec![], 0, limit);
    for batch in reader.by_ref() {
        let batch = batch.map_err(lane::broken)?;
        rows += batch.num_rows() as u64;
        let take = batch.num_rows().min(left);
        left -= take;
        out.push(batch.slice(0, take));
        if left == 0 {
            return Ok((out, false));
        }
    }
    lane::read_trailer(reader.get_mut(), rows)?;
    Ok((out, true))
}

fn format(
    batch: &RecordBatch,
    schema: &Schema,
) -> std::result::Result<Vec<Vec<Cell>>, arrow::error::ArrowError> {
    let options = FormatOptions::default().with_timestamp_format(Some("%Y-%m-%d %H:%M:%S%.f"));
    // Times with a zone are in UTC, which the heading says. Arrow would look the zone up in a
    // database of all zones, which is not built in.
    let plain = |c: &ArrayRef| match c.as_primitive_opt::<TimestampMicrosecondType>() {
        Some(times) => Arc::new(times.clone().with_timezone_opt(None::<Arc<str>>)),
        None => c.clone(),
    };
    let arrays: Vec<ArrayRef> = batch.columns().iter().map(plain).collect();
    let columns = arrays.iter().map(|c| ArrayFormatter::try_new(c, &options));
    let columns = columns.collect::<Result<Vec<_>, _>>()?;
    let mut rows = vec![];
    for r in 0..batch.num_rows() {
        let mut row = vec![];
        for (c, column) in columns.iter().enumerate() {
            let uuid = schema.fields.get(c).is_some_and(|f| f.ty == ColumnType::Uuid);
            row.push(match batch.column(c).is_null(r) {
                true => None,
                false => {
                    let mut text = column.value(r).try_to_string()?;
                    if uuid && text.len() == 32 && text.is_ascii() {
                        [20, 16, 12, 8].iter().for_each(|at| text.insert(*at, '-'));
                    }
                    // Enough for any width, without cleaning a megabyte of text.
                    let short: String = text.chars().take(LONGEST + 1).collect();
                    Some(crate::ui::fit(&clean(&short), LONGEST))
                }
            });
        }
        rows.push(row);
    }
    Ok(rows)
}

fn show(style: Style, info: &StreamInfo, rows: Rows, hint: bool, found: &[StreamInfo]) -> String {
    let columns = rows.schema.fields.iter().map(|f| {
        use ColumnType::*;
        let number = matches!(
            f.ty,
            Int16 | Int32 | Int64 | Float32 | Float64 | Decimal { .. } | NumericText
        );
        let key = if info.primary_key.contains(&f.name) { ", key" } else { "" };
        let note = Some(format!("{}{key}", type_name(&f.ty)));
        let room = if matches!(f.ty, Text | Json | Binary) { Room::Cut } else { Room::Whole };
        Column { note, number, room, ..text_column(&clean(&f.name)) }
    });
    let columns: Vec<_> = columns.collect();
    let shown = rows.cells.len() as u64;
    let (mut out, hidden) = table(style, &columns, &rows.cells);
    if !hidden.is_empty() {
        let note = format!("Too wide to show here: {}", hidden.join(", "));
        writeln!(out, "{}", style.dim(&style.wrap(&note, 0))).unwrap();
    }
    let how_many = match info.est_rows {
        _ if rows.all && shown == 0 => "No rows".into(),
        _ if rows.all => format!("All {}", count(shown, "row")),
        Some(n) if n > shown => {
            format!("{} of about {}", count(shown, "row"), crate::ui::number(n))
        }
        _ => format!("{} of more", count(shown, "row")),
    };
    let note = format!("{how_many} in {}. Nothing was written.", clean(&label(&info.id)));
    writeln!(out, "\n{}", style.wrap(&note, 0)).unwrap();
    if hint && found.len() > 1 {
        let others = found.iter().filter(|f| f.id != info.id).map(|f| clean(&label(&f.id)));
        let mut others: Vec<_> = others.collect();
        let more = others.len().saturating_sub(10);
        others.truncate(10);
        let more = if more > 0 { format!(" and {more} more") } else { String::new() };
        let note = format!("Other streams to preview: {}{more}", others.join(", "));
        writeln!(out, "{}", style.dim(&style.wrap(&note, 0))).unwrap();
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::*;
    use arrow::ipc::writer::StreamWriter;
    use std::io::Write as _;

    /// What a source sends that stops without saying that it is done, or does.
    fn sent(limit: usize, trailer: Option<u64>) -> Result<(Vec<Vec<Cell>>, bool)> {
        let id: ArrayRef = Arc::new(
            FixedSizeBinaryArray::try_from_iter([[7u8; 16], [8; 16]].into_iter()).unwrap(),
        );
        let n: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None]));
        let batch = RecordBatch::try_from_iter_with_nullable([("id", id, false), ("n", n, true)]);
        let batch = batch.unwrap();
        let (mut from, to) = UnixStream::pair().unwrap();
        lane::write_header(&mut from, "t").unwrap();
        let mut out = StreamWriter::try_new(&mut from, &batch.schema()).unwrap();
        out.write(&batch).unwrap();
        if trailer.is_some() {
            out.finish().unwrap();
        }
        drop(out);
        if let Some(rows) = trailer {
            lane::write_trailer(&mut from, rows).unwrap();
        }
        from.flush().unwrap();
        drop(from);
        let fields = vec![
            Field::new("id", ColumnType::Uuid, false),
            Field::new("n", ColumnType::Int64, true),
        ];
        let (batches, all) = lane_batches(to, "t", limit)?;
        let schema = Schema { fields };
        Ok((batches.iter().flat_map(|b| format(b, &schema).unwrap()).collect(), all))
    }

    #[test]
    fn a_lane_that_broke_off_is_not_taken_for_all_rows() {
        let (rows, all) = sent(5, Some(2)).unwrap();
        assert!(all && rows.len() == 2);
        assert_eq!(rows[0][0].as_deref(), Some("07070707-0707-0707-0707-070707070707"));
        assert_eq!((rows[0][1].as_deref(), &rows[1][1]), (Some("1"), &None));
        assert!(sent(5, None).is_err());
        assert!(sent(5, Some(3)).is_err());
        // Whoever has seen enough does not wait for the end.
        assert!(!sent(1, None).unwrap().1);
    }

    /// A value of every type a source can send.
    #[test]
    fn every_type_can_be_shown() {
        let day = 86_400_000_000;
        let time = TimestampMicrosecondArray::from(vec![Some(day + 1_500_000), None]);
        let decimal = Decimal128Array::from(vec![Some(-1234), None]);
        let columns: Vec<(ColumnType, ArrayRef, &str)> = vec![
            (ColumnType::Bool, Arc::new(BooleanArray::from(vec![Some(true), None])), "true"),
            (ColumnType::Int16, Arc::new(Int16Array::from(vec![Some(-1), None])), "-1"),
            (ColumnType::Int32, Arc::new(Int32Array::from(vec![Some(2), None])), "2"),
            (ColumnType::Int64, Arc::new(Int64Array::from(vec![Some(3), None])), "3"),
            (ColumnType::Float32, Arc::new(Float32Array::from(vec![Some(0.5), None])), "0.5"),
            (ColumnType::Float64, Arc::new(Float64Array::from(vec![Some(1.25), None])), "1.25"),
            (
                ColumnType::Decimal { precision: 10, scale: 2 },
                Arc::new(decimal.with_precision_and_scale(10, 2).unwrap()),
                "-12.34",
            ),
            (ColumnType::NumericText, Arc::new(StringArray::from(vec![Some("1e9"), None])), "1e9"),
            (ColumnType::Text, Arc::new(StringArray::from(vec![Some("a"), None])), "a"),
            (ColumnType::Json, Arc::new(StringArray::from(vec![Some("[1]"), None])), "[1]"),
            (
                ColumnType::Binary,
                Arc::new(BinaryArray::from(vec![Some(&b"\x01\xff"[..]), None])),
                "01ff",
            ),
            (ColumnType::Date, Arc::new(Date32Array::from(vec![Some(1), None])), "1970-01-02"),
            (
                ColumnType::Time,
                Arc::new(Time64MicrosecondArray::from(vec![Some(1_000_000), None])),
                "00:00:01",
            ),
            (
                ColumnType::Timestamp { utc: false },
                Arc::new(time.clone()),
                "1970-01-02 00:00:01.500",
            ),
            (
                ColumnType::Timestamp { utc: true },
                Arc::new(time.with_timezone("UTC")),
                "1970-01-02 00:00:01.500",
            ),
        ];
        for (ty, array, want) in columns {
            let batch = RecordBatch::try_from_iter_with_nullable([("c", array, true)]).unwrap();
            let schema = Schema { fields: vec![Field::new("c", ty.clone(), true)] };
            let got = format(&batch, &schema).unwrap_or_else(|e| panic!("{ty:?}: {e}"));
            assert_eq!(got, [[Some(want.to_owned())], [None]], "{ty:?}");
        }
    }
}
