use crate::reject::{json_row, Kept, Raw, Reject};
use crate::serve::contain;
use crate::{protocol, Cancel, Error, ErrorClass, Result, Rows};
use arrow::compute::filter_record_batch;
use arrow::datatypes::{FieldRef, Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::ipc::{reader::StreamReader, writer::StreamWriter};
use arrow::record_batch::RecordBatch;
use protocol::{lane as frame, LaneSpec, Rejected};
use std::collections::VecDeque;
use std::io::{BufReader, BufWriter, ErrorKind, Read, Write};
use std::net::Shutdown;
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

const BUFFER: usize = 1 << 20;
const SAMPLES: usize = 10;
/// How much one lane may hold between the socket and the sink.
const QUEUE: u64 = 16 << 20;

/// Rows this process has moved, for progress reports.
pub(crate) static MOVED: AtomicU64 = AtomicU64::new(0);

/// Where a source sends one partition's rows. Blocks while the sink is behind.
pub struct LaneWriter<W: Write = UnixStream> {
    out: StreamWriter<BufWriter<W>>,
    /// Of the batches the source builds.
    schema: SchemaRef,
    /// What the sink gets, which differs only where [`required`](Self::required) says so.
    complete: SchemaRef,
    rows: u64,
    rejected: Rejected,
    max_rejected: u64,
    pub(crate) required: Vec<usize>,
    kept: Option<Arc<Kept>>,
    /// Rows were built but dropped before they were sent.
    pub(crate) lost_rows: bool,
}

impl<W: Write> LaneWriter<W> {
    pub(crate) fn start(
        out: W,
        token: &str,
        schema: SchemaRef,
        max_rejected: u64,
        required: Vec<usize>,
        kept: Option<Arc<Kept>>,
    ) -> Result<Self> {
        let mut out = BufWriter::with_capacity(BUFFER, out);
        frame::write_header(&mut out, token).map_err(frame::broken)?;
        let complete = match &required[..] {
            [] => schema.clone(),
            _ => {
                let field = |(i, f): (usize, &FieldRef)| match required.contains(&i) {
                    true => Arc::new(f.as_ref().clone().with_nullable(false)),
                    false => f.clone(),
                };
                Arc::new(Schema::new(
                    schema.fields().iter().enumerate().map(field).collect::<Vec<_>>(),
                ))
            }
        };
        let out = StreamWriter::try_new(out, &complete).map_err(unsent)?;
        let rejected = Rejected::default();
        Ok(Self {
            out,
            schema,
            complete,
            rows: 0,
            rejected,
            max_rejected,
            required,
            kept,
            lost_rows: false,
        })
    }

    /// Builds and sends batches row by row, for sources that do not get whole columns.
    pub fn rows(&mut self) -> Rows<'_, W> {
        Rows::new(self.schema.clone(), self)
    }

    /// The batch must match the planned schema exactly, except that a column whose values are only
    /// needed by the target may contain nulls. Those rows are rejected.
    pub fn send(&mut self, batch: &RecordBatch) -> Result<()> {
        same_schema(&self.schema, &batch.schema())?;
        if !self.required.is_empty() {
            return self.send_complete(batch);
        }
        self.write(batch)
    }

    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        self.out.write(batch).map_err(unsent)?;
        self.rows += batch.num_rows() as u64;
        MOVED.fetch_add(batch.num_rows() as u64, Relaxed);
        Ok(())
    }

    /// Sends the rows that have all values they need.
    fn send_complete(&mut self, batch: &RecordBatch) -> Result<()> {
        let failed = |e: ArrowError| Error::fatal(format!("building a batch: {e}"));
        let mut keep = vec![];
        for column in self.required.clone() {
            let array = batch.column(column);
            if array.null_count() == 0 {
                continue;
            }
            keep.resize(batch.num_rows(), true);
            for (row, keep) in keep.iter_mut().enumerate().filter(|(row, _)| array.is_null(*row)) {
                if std::mem::take(keep) {
                    let reject = Reject::missing(self.schema.field(column).name());
                    self.reject(self.with_row(reject, batch, row))?;
                }
            }
        }
        let columns = match &keep[..] {
            [] => batch.columns().to_vec(),
            _ => filter_record_batch(batch, &keep.into()).map_err(failed)?.columns().to_vec(),
        };
        let batch = RecordBatch::try_new(self.complete.clone(), columns).map_err(failed)?;
        if batch.num_rows() > 0 {
            self.write(&batch)?;
        }
        Ok(())
    }

    /// Adds the row as JSON, if rejected rows are kept.
    pub fn with_row<'r>(&self, reject: Reject<'r>, batch: &RecordBatch, row: usize) -> Reject<'r> {
        if !self.keeps_rejected() {
            return reject;
        }
        let schema = batch.schema();
        let names = schema.fields().iter().map(|f| f.name().as_str());
        let bytes = json_row(names.zip(batch.columns()), row).into();
        reject.raw(Raw { format: "json", bytes, header: None })
    }

    /// Columns, as places in the schema, that need a value although the source may not have one.
    /// [`send`](Self::send) rejects rows without, but cannot say where they are.
    pub fn required(&self) -> &[usize] {
        &self.required
    }

    /// Whether a rejected row is saved, so that [`Reject::raw`] is of use.
    pub fn keeps_rejected(&self) -> bool {
        self.kept.is_some()
    }

    /// Skips a row that cannot be represented, saying where it is and why. Fails once more rows
    /// were rejected than the user allowed, which by default is none.
    pub fn reject<'r>(&mut self, reject: impl Into<Reject<'r>>) -> Result<()> {
        let reject = reject.into();
        let why: String = reject.message().chars().take(200).collect();
        self.rejected.count += 1;
        if self.rejected.count > self.max_rejected {
            return Err(Error::new(ErrorClass::BadRows, why));
        }
        if let Some(kept) = &self.kept {
            kept.add(reject)?;
        }
        if self.rejected.samples.len() < SAMPLES {
            self.rejected.samples.push(why);
        }
        Ok(())
    }

    /// Marks the lane complete. Only the SDK calls this, and only after the source returned `Ok`.
    pub(crate) fn finish(mut self) -> Result<(u64, Rejected)> {
        if self.lost_rows {
            return Err(Error::fatal("rows were built but never sent: call Rows::finish"));
        }
        self.out.finish().map_err(unsent)?;
        let out = self.out.get_mut();
        frame::write_trailer(out, self.rows).and_then(|()| out.flush()).map_err(frame::broken)?;
        Ok((self.rows, self.rejected))
    }
}

pub(crate) fn connect(lane: &LaneSpec) -> Result<UnixStream> {
    UnixStream::connect(&lane.path).map_err(frame::broken)
}

pub(crate) fn bind(lane: &LaneSpec) -> Result<UnixListener> {
    let listener = UnixListener::bind(&lane.path)
        .map_err(|e| Error::from(e).context(format!("binding lane {}", lane.path.display())))?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}

/// Waits for the source, then hands every batch to `each`. `Ok` means the lane was complete.
pub(crate) fn receive(
    listener: UnixListener,
    token: &str,
    schema: &SchemaRef,
    cancel: &Cancel,
    each: impl FnMut(RecordBatch) -> Result<()>,
) -> Result<u64> {
    let stream = loop {
        cancel.check()?;
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(e) => return Err(e.into()),
        }
    };
    // Some platforms let accepted sockets inherit this from the listener.
    stream.set_nonblocking(false)?;
    receive_from(stream, token, schema, cancel, QUEUE, each)
}

/// Reads ahead on a second thread. A socket holds less than one batch, so without this the source
/// and the sink would take turns waiting for each other.
fn receive_from(
    stream: UnixStream,
    token: &str,
    schema: &SchemaRef,
    cancel: &Cancel,
    limit: u64,
    mut each: impl FnMut(RecordBatch) -> Result<()>,
) -> Result<u64> {
    let queue = Arc::new(Queue {
        state: Mutex::default(),
        changed: Condvar::new(),
        socket: stream.try_clone()?,
        limit,
    });
    let for_cancel = queue.clone();
    let _guard = cancel.on_cancel(move || for_cancel.stop());
    let result = std::thread::scope(|scope| {
        // Also on a panic in `each`: the scope waits for the reader, which must not stay blocked.
        let _stop = StopOnDrop(&queue);
        std::thread::Builder::new().name("lane-reader".into()).spawn_scoped(scope, || {
            queue.end(contain(|| read_all(stream, token, schema, &queue)));
        })?;
        loop {
            match queue.pop()? {
                Next::Batch(batch) => {
                    let rows = batch.num_rows() as u64;
                    each(batch)?;
                    MOVED.fetch_add(rows, Relaxed);
                }
                Next::End(rows) => return Ok(rows),
            }
        }
    });
    // An interrupted read looks like a broken lane; report the real cause.
    if cancel.is_set() {
        Err(Error::cancelled())
    } else {
        result
    }
}

fn read_all(stream: UnixStream, token: &str, schema: &SchemaRef, queue: &Queue) -> Result<u64> {
    let mut input = Counting { from: BufReader::with_capacity(BUFFER, stream), bytes: 0 };
    frame::read_header(&mut input, token)?;
    let mut reader = StreamReader::try_new(input, None).map_err(frame::broken)?;
    same_schema(schema, &reader.schema())?;
    let (mut rows, mut before) = (0, reader.get_ref().bytes);
    // `?` stops at the first error: Arrow readers may repeat an error forever.
    while let Some(batch) = reader.next() {
        let batch = batch.map_err(frame::broken)?;
        rows += batch.num_rows() as u64;
        let read = reader.get_ref().bytes;
        queue.push(batch, read - before)?;
        before = read;
    }
    frame::read_trailer(reader.get_mut(), rows)?;
    Ok(rows)
}

/// Measures batches by what crossed the socket. Arrow's own memory sizes count a buffer once for
/// every column that shares it, and here all columns of a batch do.
struct Counting<R> {
    from: R,
    bytes: u64,
}

impl<R: Read> Read for Counting<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.from.read(buf)?;
        self.bytes += n as u64;
        Ok(n)
    }
}

/// Between the thread that reads a lane and the one that writes to the sink.
struct Queue {
    state: Mutex<Queued>,
    changed: Condvar,
    socket: UnixStream,
    limit: u64,
}

#[derive(Default)]
struct Queued {
    batches: VecDeque<(RecordBatch, u64)>,
    bytes: u64,
    /// How reading ended. Rows only if the lane was complete.
    end: Option<Result<u64>>,
    stopped: bool,
}

enum Next {
    Batch(RecordBatch),
    End(u64),
}

impl Queue {
    /// Waits for room. A batch larger than the limit passes once the queue is empty.
    fn push(&self, batch: RecordBatch, bytes: u64) -> Result<()> {
        let full = |s: &mut Queued| !s.stopped && s.bytes > 0 && s.bytes + bytes > self.limit;
        let mut s = self.changed.wait_while(self.state.lock().unwrap(), full).unwrap();
        if s.stopped {
            return Err(Error::cancelled());
        }
        s.batches.push_back((batch, bytes));
        s.bytes += bytes;
        self.changed.notify_all();
        Ok(())
    }

    /// Waits for a batch or the end. A failed lane fails at once, whatever is still queued.
    fn pop(&self) -> Result<Next> {
        let idle = |s: &mut Queued| !s.stopped && s.end.is_none() && s.batches.is_empty();
        let mut s = self.changed.wait_while(self.state.lock().unwrap(), idle).unwrap();
        if s.stopped {
            return Err(Error::cancelled());
        }
        if let Some(Err(e)) = &s.end {
            return Err(e.clone());
        }
        if let Some((batch, bytes)) = s.batches.pop_front() {
            s.bytes -= bytes;
            self.changed.notify_all();
            return Ok(Next::Batch(batch));
        }
        Ok(Next::End(*s.end.as_ref().expect("not idle").as_ref().expect("checked above")))
    }

    fn end(&self, how: Result<u64>) {
        self.state.lock().unwrap().end = Some(how);
        self.changed.notify_all();
    }

    /// Frees both threads, wherever they are waiting.
    fn stop(&self) {
        self.state.lock().unwrap().stopped = true;
        self.changed.notify_all();
        let _ = self.socket.shutdown(Shutdown::Both);
    }
}

struct StopOnDrop<'a>(&'a Queue);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.stop();
    }
}

pub(crate) fn interrupt_on_cancel(s: &UnixStream, c: &Cancel) -> Result<crate::cancel::HookGuard> {
    let s = s.try_clone()?;
    Ok(c.on_cancel(move || drop(s.shutdown(Shutdown::Both))))
}

fn same_schema(expected: &SchemaRef, got: &SchemaRef) -> Result<()> {
    if expected.fields() == got.fields() {
        return Ok(());
    }
    let why =
        format!("batch does not match the planned schema: expected {expected:?}, got {got:?}");
    Err(Error::new(ErrorClass::Schema, why))
}

fn unsent(e: ArrowError) -> Error {
    match e {
        ArrowError::IoError(..) => frame::broken(e),
        // The socket is fine; these rows cannot be sent.
        e => Error::fatal(format!("cannot send a batch: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::mpsc::channel;
    use std::thread::JoinHandle;

    /// Fails instead of hanging the test run.
    fn soon<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
        let (tx, rx) = channel();
        std::thread::spawn(move || tx.send(f()));
        rx.recv_timeout(Duration::from_secs(20)).expect("still blocked, or panicked")
    }

    fn ids(rows: i64) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let ids = Arc::new(Int64Array::from_iter_values(0..rows));
        RecordBatch::try_new(schema, vec![ids]).unwrap()
    }

    /// Everything a source sends, whole.
    fn lane(batches: &[RecordBatch]) -> Vec<u8> {
        let mut bytes = vec![];
        let mut lane =
            LaneWriter::start(&mut bytes, "t", batches[0].schema(), 0, vec![], None).unwrap();
        batches.iter().for_each(|b| lane.send(b).unwrap());
        lane.finish().unwrap();
        bytes
    }

    /// Sends `bytes` from another thread and keeps the socket open unless told to close it.
    fn source(bytes: Vec<u8>, close: bool) -> (UnixStream, JoinHandle<Option<UnixStream>>) {
        let (mut from, to) = UnixStream::pair().unwrap();
        let sender = std::thread::spawn(move || {
            let sent = from.write_all(&bytes).is_ok();
            (sent && !close).then_some(from)
        });
        (to, sender)
    }

    fn read(
        from: UnixStream,
        cancel: &Cancel,
        limit: u64,
        each: impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<u64> {
        receive_from(from, "t", &ids(0).schema(), cancel, limit, each)
    }

    /// The property that matters most: a source dying at any byte is never a clean finish.
    #[test]
    fn no_truncated_lane_is_ever_accepted() {
        soon(|| {
            let bytes = lane(&[ids(5), ids(5)]);
            for n in 0..=bytes.len() {
                let (from, sender) = source(bytes[..n].to_vec(), true);
                let mut rows = 0;
                let result = read(from, &Cancel::default(), QUEUE, |b| {
                    rows += b.num_rows();
                    Ok(())
                });
                sender.join().unwrap();
                if n < bytes.len() {
                    assert!(result.is_err(), "accepted {n} of {} bytes", bytes.len());
                } else {
                    assert_eq!((result.unwrap(), rows), (10, 10));
                }
            }
        });
    }

    #[test]
    fn the_source_works_while_the_sink_is_busy() {
        soon(|| {
            // Far more than a socket holds, but within the queue.
            let (from, sender) = source(lane(&vec![ids(100_000); 10]), true);
            let mut sender = Some(sender);
            let rows = read(from, &Cancel::default(), QUEUE, |_| {
                // Only possible if someone reads the other batches meanwhile.
                sender.take().map(|s| s.join().unwrap());
                Ok(())
            });
            assert_eq!(rows.unwrap(), 1_000_000);
        });
    }

    #[test]
    fn the_queue_is_bounded_but_passes_oversized_batches() {
        soon(|| {
            let (from, sender) = source(lane(&vec![ids(100_000); 20]), true);
            let (mut first, mut rows) = (true, 0);
            // Every batch is over this limit.
            let result = read(from, &Cancel::default(), 1000, |b| {
                if std::mem::take(&mut first) {
                    std::thread::sleep(Duration::from_millis(200));
                    assert!(!sender.is_finished(), "16 MB went into a queue of 1 kB");
                }
                rows += b.num_rows() as u64;
                Ok(())
            });
            assert_eq!((result.unwrap(), rows), (2_000_000, 2_000_000));
        });
    }

    #[test]
    fn cancel_frees_both_threads_wherever_they_wait() {
        let cancel_soon = |cancel: &Cancel| {
            let cancel = cancel.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(100));
                cancel.cancel();
            });
        };
        // Reader waits for the header, for a batch, or for the trailer; writer for the queue.
        let whole = lane(&[ids(5), ids(5)]);
        for n in [0, whole.len() / 2, whole.len() - 1] {
            let part = whole[..n].to_vec();
            soon(move || {
                let (cancel, (from, _sender)) = (Cancel::default(), source(part, false));
                cancel_soon(&cancel);
                let e = read(from, &cancel, QUEUE, |_| Ok(())).unwrap_err();
                assert_eq!(e.class, ErrorClass::Cancelled);
            });
        }
        // Reader waits for room; writer is inside the sink, which polls.
        soon(move || {
            let (cancel, (from, _s)) = (Cancel::default(), source(lane(&vec![ids(9999); 9]), true));
            cancel_soon(&cancel);
            let e = read(from, &cancel, 1000, |_| loop {
                cancel.check()?;
                std::thread::sleep(Duration::from_millis(1));
            });
            assert_eq!(e.unwrap_err().class, ErrorClass::Cancelled);
        });
    }

    #[test]
    fn an_error_or_panic_in_the_sink_stops_the_source() {
        for (limit, panics) in [(1000, false), (1000, true), (QUEUE, false), (QUEUE, true)] {
            soon(move || {
                // Without the final bytes, so the reader ends up waiting for more.
                let mut bytes = lane(&vec![ids(99_999); 9]);
                bytes.pop();
                let (from, sender) = source(bytes, false);
                let e = contain(|| {
                    read(from, &Cancel::default(), limit, |_| {
                        assert!(!panics, "sink broke");
                        Err(Error::new(ErrorClass::BadData, "sink broke"))
                    })
                })
                .unwrap_err();
                assert!(e.message.contains("sink broke"), "{e}");
                sender.join().unwrap();
            });
        }
    }

    #[test]
    fn a_broken_lane_stops_a_waiting_sink() {
        soon(|| {
            let mut bytes = lane(&[ids(5)]);
            let last = bytes.len() - 1;
            bytes[last] ^= 1; // the row count
            let (from, _sender) = source(bytes, false);
            let e = read(from, &Cancel::default(), QUEUE, |_| Ok(())).unwrap_err();
            assert!(e.message.contains("lost rows"), "{e}");
        });
    }

    #[test]
    fn schema_mismatch_is_refused() {
        let schema =
            |n| -> SchemaRef { Arc::new(Schema::new(vec![Field::new(n, DataType::Int64, false)])) };
        let mut lane = LaneWriter::start(vec![], "t", schema("a"), 0, vec![], None).unwrap();
        let wrong = RecordBatch::new_empty(schema("b"));
        assert_eq!(lane.send(&wrong).unwrap_err().class, ErrorClass::Schema);
    }

    #[test]
    fn rejects_are_counted_sampled_and_limited() {
        let schema: SchemaRef = Arc::new(Schema::empty());
        let mut lane = LaneWriter::start(vec![], "t", schema, 12, vec![], None).unwrap();
        (0..12).for_each(|i| lane.reject(format!("line {i}")).unwrap());
        assert_eq!((lane.rejected.count, lane.rejected.samples.len()), (12, SAMPLES));
        assert_eq!(lane.reject("line 12").unwrap_err().class, ErrorClass::BadRows);
    }
}
