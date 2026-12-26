//! The other end of a lane: a test source that sends exactly the given batches, and a test sink
//! that records exactly what arrives. Both live in the test process, so a test controls the order,
//! the timing and the moment of failure.

use crate::data::{from_batch, to_batch, Row};
use elver_protocol::{lane as frame, Error, LaneSpec, Result, Schema};
use elver_sdk::arrow::ipc::{reader::StreamReader, writer::StreamWriter};
use std::io::{BufReader, BufWriter, ErrorKind, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::time::{Duration, Instant};

const PATIENCE: Duration = Duration::from_secs(20);

fn lane_error(e: impl std::fmt::Display) -> Error {
    Error::fatal(format!("lane broke: {e}"))
}

/// The test source's end of a lane the sink has bound.
pub struct Feed {
    out: StreamWriter<BufWriter<UnixStream>>,
    schema: Schema,
    rows: u64,
}

impl Feed {
    /// `schema` is the lane schema.
    pub fn connect(lane: &LaneSpec, schema: &Schema) -> Result<Self> {
        let stream = UnixStream::connect(&lane.path).map_err(lane_error)?;
        stream.set_write_timeout(Some(PATIENCE))?;
        let mut out = BufWriter::new(stream);
        frame::write_header(&mut out, &lane.token)?;
        let arrow = elver_sdk::convert::to_arrow(schema);
        let out = StreamWriter::try_new(out, &arrow).map_err(lane_error)?;
        Ok(Self { out, schema: schema.clone(), rows: 0 })
    }

    pub fn send(&mut self, rows: &[Row]) -> Result<()> {
        self.out.write(&to_batch(&self.schema, rows)?).map_err(lane_error)?;
        self.out.get_mut().flush()?;
        self.rows += rows.len() as u64;
        Ok(())
    }

    /// Ends the lane properly. Dropping the feed instead looks like a source that crashed.
    pub fn finish(mut self) -> Result<u64> {
        self.out.finish().map_err(lane_error)?;
        frame::write_trailer(self.out.get_mut(), self.rows)?;
        self.out.get_mut().flush()?;
        Ok(self.rows)
    }
}

/// The test sink: a bound lane waiting for a source.
pub struct Capture {
    listener: UnixListener,
    token: String,
}

impl Capture {
    pub fn bind(lane: &LaneSpec) -> Result<Self> {
        let listener = UnixListener::bind(&lane.path).map_err(lane_error)?;
        listener.set_nonblocking(true)?;
        Ok(Self { listener, token: lane.token.clone() })
    }

    /// Waits for the source. `gave_up` is polled so a source that fails early cannot hang us.
    pub fn accept(&self, mut gave_up: impl FnMut() -> Option<Error>) -> Result<UnixStream> {
        let deadline = Instant::now() + PATIENCE;
        loop {
            match self.listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false)?;
                    // macOS refuses if the source has closed its end already. Reading then ends
                    // by itself.
                    match stream.set_read_timeout(Some(PATIENCE)) {
                        Err(e) if e.kind() != ErrorKind::InvalidInput => return Err(e.into()),
                        _ => {}
                    }
                    return Ok(stream);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {}
                Err(e) => return Err(e.into()),
            }
            if let Some(e) = gave_up() {
                return Err(e);
            }
            if Instant::now() > deadline {
                return Err(Error::fatal("the source never connected to its lane"));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Reads a whole lane. `Ok` means it was complete and matched `schema` exactly.
    pub fn read(&self, stream: UnixStream, schema: &Schema) -> Result<Vec<Row>> {
        let mut input = BufReader::new(stream);
        frame::read_header(&mut input, &self.token)?;
        let mut reader = StreamReader::try_new(input, None).map_err(lane_error)?;
        let expected = elver_sdk::convert::to_arrow(schema);
        if expected.fields() != reader.schema().fields() {
            let got = reader.schema();
            return Err(Error::fatal(format!(
                "the lane's columns differ from the plan: planned {expected:?}, sent {got:?}"
            )));
        }
        let mut rows = vec![];
        for batch in reader.by_ref() {
            rows.extend(from_batch(schema, &batch.map_err(lane_error)?));
        }
        frame::read_trailer(reader.get_mut(), rows.len() as u64)?;
        Ok(rows)
    }
}
