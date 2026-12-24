use crate::{protocol, Cancel, Error, ErrorClass, Result};
use arrow::datatypes::SchemaRef;
use arrow::error::ArrowError;
use arrow::ipc::{reader::StreamReader, writer::StreamWriter};
use arrow::record_batch::RecordBatch;
use protocol::{lane as frame, LaneSpec, Rejected};
use std::io::{BufReader, BufWriter, ErrorKind, Write};
use std::net::Shutdown;
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

const BUFFER: usize = 1 << 20;
const SAMPLES: usize = 10;

/// Rows this process has moved, for progress reports.
pub(crate) static MOVED: AtomicU64 = AtomicU64::new(0);

/// Where a source sends one partition's rows. Blocks while the sink is behind.
pub struct LaneWriter<W: Write = UnixStream> {
    out: StreamWriter<BufWriter<W>>,
    schema: SchemaRef,
    rows: u64,
    rejected: Rejected,
    max_rejected: u64,
}

impl<W: Write> LaneWriter<W> {
    pub(crate) fn start(out: W, token: &str, schema: SchemaRef, max_rejected: u64) -> Result<Self> {
        let mut out = BufWriter::with_capacity(BUFFER, out);
        frame::write_header(&mut out, token)?;
        let out = StreamWriter::try_new(out, &schema).map_err(broken)?;
        Ok(Self { out, schema, rows: 0, rejected: Rejected::default(), max_rejected })
    }

    /// The batch must match the planned schema exactly.
    pub fn send(&mut self, batch: &RecordBatch) -> Result<()> {
        same_schema(&self.schema, &batch.schema())?;
        self.out.write(batch).map_err(broken)?;
        self.rows += batch.num_rows() as u64;
        MOVED.fetch_add(batch.num_rows() as u64, Relaxed);
        Ok(())
    }

    /// Skips a row that cannot be represented, saying where it is and why. Fails once more rows
    /// were rejected than the user allowed, which by default is none.
    pub fn reject(&mut self, why: impl Into<String>) -> Result<()> {
        let why: String = why.into().chars().take(200).collect();
        self.rejected.count += 1;
        if self.rejected.count > self.max_rejected {
            return Err(Error::new(ErrorClass::BadData, why));
        }
        if self.rejected.samples.len() < SAMPLES {
            self.rejected.samples.push(why);
        }
        Ok(())
    }

    /// Marks the lane complete. Only the SDK calls this, and only after the source returned `Ok`.
    pub(crate) fn finish(mut self) -> Result<(u64, Rejected)> {
        self.out.finish().map_err(broken)?;
        let out = self.out.get_mut();
        frame::write_trailer(out, self.rows)?;
        out.flush()?;
        Ok((self.rows, self.rejected))
    }
}

pub(crate) fn connect(lane: &LaneSpec) -> Result<UnixStream> {
    UnixStream::connect(&lane.path).map_err(|e| Error::from(e).context("connecting to sink lane"))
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
    mut each: impl FnMut(RecordBatch) -> Result<()>,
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
    let _guard = interrupt_on_cancel(&stream, cancel)?;
    let mut input = BufReader::with_capacity(BUFFER, stream);
    let result = receive_from(&mut input, token, schema, cancel, &mut each);
    // An interrupted read looks like a broken lane; report the real cause.
    if cancel.is_set() {
        Err(Error::cancelled())
    } else {
        result
    }
}

fn receive_from(
    input: &mut impl std::io::Read,
    token: &str,
    schema: &SchemaRef,
    cancel: &Cancel,
    each: &mut impl FnMut(RecordBatch) -> Result<()>,
) -> Result<u64> {
    frame::read_header(input, token)?;
    let mut reader = StreamReader::try_new(input, None).map_err(broken)?;
    same_schema(schema, &reader.schema())?;
    let mut rows = 0;
    // `by_ref` stops at the first error: Arrow readers may repeat an error forever.
    for batch in reader.by_ref() {
        cancel.check()?;
        let batch = batch.map_err(broken)?;
        rows += batch.num_rows() as u64;
        MOVED.fetch_add(batch.num_rows() as u64, Relaxed);
        each(batch)?;
    }
    frame::read_trailer(reader.get_mut(), rows)?;
    Ok(rows)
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

fn broken(e: ArrowError) -> Error {
    Error::fatal(format!("lane broke: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    fn read(bytes: &[u8], schema: &SchemaRef) -> Result<u64> {
        receive_from(&mut &bytes[..], "t", schema, &Cancel::default(), &mut |_| Ok(()))
    }

    /// The property that matters most: a source dying at any byte is never a clean finish.
    #[test]
    fn no_truncated_lane_is_ever_accepted() {
        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let ids = Arc::new(Int64Array::from_iter_values(0..5));
        let batch = RecordBatch::try_new(schema.clone(), vec![ids]).unwrap();
        let mut bytes = vec![];
        let mut lane = LaneWriter::start(&mut bytes, "t", schema.clone(), 0).unwrap();
        lane.send(&batch).unwrap();
        lane.send(&batch).unwrap();
        assert_eq!(lane.finish().unwrap().0, 10);

        assert_eq!(read(&bytes, &schema).unwrap(), 10);
        for n in 0..bytes.len() {
            assert!(read(&bytes[..n], &schema).is_err(), "accepted {n} of {} bytes", bytes.len());
        }
    }

    #[test]
    fn schema_mismatch_is_refused() {
        let schema =
            |n| -> SchemaRef { Arc::new(Schema::new(vec![Field::new(n, DataType::Int64, false)])) };
        let mut lane = LaneWriter::start(vec![], "t", schema("a"), 0).unwrap();
        let wrong = RecordBatch::new_empty(schema("b"));
        assert_eq!(lane.send(&wrong).unwrap_err().class, ErrorClass::Schema);
    }

    #[test]
    fn rejects_are_counted_sampled_and_limited() {
        let schema: SchemaRef = Arc::new(Schema::empty());
        let mut lane = LaneWriter::start(vec![], "t", schema, 12).unwrap();
        (0..12).for_each(|i| lane.reject(format!("line {i}")).unwrap());
        assert_eq!((lane.rejected.count, lane.rejected.samples.len()), (12, SAMPLES));
        assert_eq!(lane.reject("line 12").unwrap_err().class, ErrorClass::BadData);
    }
}
