//! Reading. A file says where its batches are, so batches are read in parallel and only the
//! columns that are wanted are decoded. It says nothing about the values in them, so a cursor's
//! highest value is found by reading that column.

use crate::config::ENDINGS;
use crate::input::Input;
use elver_files::cursor;
use elver_files::handle::Handle;
use elver_files::list::Entry;
use elver_files::open::{self, Looked as _};
use elver_files::typed::{self, column_type, send, File, Found, Nanoseconds, MIN_PIECE};
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::protocol::*;
use elver_sdk::{Cancel, Error, ErrorClass, LaneWriter, Result};
use serde::{Deserialize, Serialize};

/// Most rows converted and sent at once, as a batch of a file may have any number.
const BATCH_ROWS: usize = 64 << 10;

pub struct Arrow;

type Work<'a> = typed::Work<'a, Input>;
type ViewFile = File<Input>;

/// Batches of one file: file, first event, one past the last event, first row, rows.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Piece(usize, usize, usize, u64, u64);

impl typed::Format for Arrow {
    const NAME: &'static str = "Arrow";
    const ENDINGS: &'static [&'static str] = &ENDINGS;
    type Meta = Input;
    type Piece = Piece;

    fn look(entry: &Entry, file: &Handle, _: Nanoseconds, _: &Cancel) -> Result<(Input, u64)> {
        let input = Input::look(file, file.size(entry.size)).map_err(|e| e.context(&entry.name))?;
        let rows = input.rows;
        Ok((input, rows))
    }

    fn fields(input: &Input, nanoseconds: Nanoseconds) -> Result<Vec<Field>> {
        let fields = input.schema.fields().iter().map(|f| {
            let ty = column_type(f, nanoseconds)?;
            Ok(Field::new(f.name(), ty, f.is_nullable()))
        });
        fields.collect()
    }

    /// A file says nothing about the values in its batches, so the column is read.
    fn bounds(work: &Work, column: usize) -> Result<CursorBounds> {
        let ty = &work.stream.readers[column].ty;
        let threads = std::thread::available_parallelism().map_or(2, usize::from);
        let parts = share(work, threads as u32);
        let find = |pieces: &[Piece]| -> Result<(Option<CursorValue>, bool)> {
            let (mut max, mut nulls) = (None, false);
            // A file without the column, and without a folder giving it, has nulls.
            for piece in pieces {
                let file = &work.stream.files[piece.0];
                if file.roots[column].is_none() && file.given[column].is_none() && piece.4 > 0 {
                    nulls = true;
                }
            }
            rows(work, pieces, &[column], |found| found.highest(ty, &mut max, &mut nulls))?;
            Ok((max, nulls))
        };
        cursor::highest(&parts, ty, |p| find(p))
    }

    fn pieces(work: &Work, _: Option<&Window>, lanes: u32) -> Result<Vec<Vec<Piece>>> {
        Ok(share(work, lanes))
    }

    fn read(
        work: &Work,
        pieces: &[Piece],
        columns: Vec<usize>,
        window: Option<&Window>,
        schema: SchemaRef,
        out: &mut LaneWriter,
    ) -> Result<()> {
        send(work.stream, columns, window, schema, out, |wanted, each| {
            rows(work, pieces, wanted, each)
        })
    }
}

/// Calls `each` for all rows of the pieces, with the values of `columns`.
fn rows(
    work: &Work,
    pieces: &[Piece],
    columns: &[usize],
    mut each: impl FnMut(Found) -> Result<()>,
) -> Result<()> {
    for piece in pieces {
        let file = &work.stream.files[piece.0];
        let handle = file.open(work.cancel)?;
        self::piece(work, file, &handle, piece, columns, &mut each)?;
        file.entry.verify(&handle)?;
    }
    Ok(())
}

fn piece(
    work: &Work,
    file: &ViewFile,
    handle: &Handle,
    piece: &Piece,
    columns: &[usize],
    each: &mut impl FnMut(Found) -> Result<()>,
) -> Result<()> {
    let named = |e: Error| e.context(&file.entry.name);
    let roots = file.wanted(columns);
    let mut first = piece.3;
    let mut left = piece.4;
    let mut failure = None;
    let read = file.meta.read(handle, piece.1..piece.2, Some(roots.clone()), |batch| {
        let mut send = || -> Result<()> {
            for at in (0..batch.num_rows()).step_by(BATCH_ROWS) {
                work.cancel.check()?;
                let batch = batch.slice(at, BATCH_ROWS.min(batch.num_rows() - at));
                let from = &file.meta.schema;
                let nanoseconds = work.nanoseconds;
                each(file.found(
                    work.stream,
                    columns,
                    &roots,
                    &batch,
                    from,
                    first,
                    nanoseconds,
                )?)?;
                first += batch.num_rows() as u64;
                left = left.saturating_sub(batch.num_rows() as u64);
            }
            Ok(())
        };
        // A failure of `each` is not a failure of the file, so it is kept apart.
        send().map_err(|e| {
            failure = Some(e);
            Error::cancelled()
        })
    });
    if let Some(e) = failure {
        return Err(e);
    }
    read.map_err(named)?;
    if left > 0 {
        let why = format!("{left} rows are missing from the batches");
        return Err(named(Error::new(ErrorClass::BadData, why)));
    }
    Ok(())
}

/// Every batch of the stream, as pieces of about the same size, at most `lanes` lists.
/// A batch is not divided: it is encoded as one.
fn share(work: &Work, lanes: u32) -> Vec<Vec<Piece>> {
    let files = &work.stream.files;
    let lanes = u64::from(lanes.max(1));
    let total: u64 =
        files.iter().flat_map(|f| f.meta.batches()).map(|(_, _, _, bytes)| bytes).sum();
    let size = total.div_ceil(lanes).max(MIN_PIECE);
    let mut pieces = vec![];
    for (f, file) in files.iter().enumerate() {
        // Consecutive batches of one file stay in one piece until it is large enough.
        let mut current: Option<(u64, Piece)> = None;
        for (event, first, rows, bytes) in file.meta.batches() {
            if rows == 0 {
                continue;
            }
            match &mut current {
                Some((held, piece)) if *held < size => {
                    *held += bytes;
                    piece.2 = event + 1;
                    piece.4 += rows;
                }
                _ => {
                    if let Some(piece) = current.take() {
                        pieces.push(piece);
                    }
                    current = Some((bytes, Piece(f, event, event + 1, first, rows)));
                }
            }
        }
        if let Some(piece) = current {
            pieces.push(piece);
        }
    }
    open::share(pieces, lanes as usize)
}
