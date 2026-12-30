//! Hands the bytes of a file to the Parquet library, which wants to jump around in it. Far away
//! each jump would be a request, so there larger parts are fetched before they are asked for.

use crate::broken;
use bytes::{Bytes, BytesMut};
use elver_files::handle::Handle;
use elver_sdk::arrow::datatypes::{DataType, Schema, TimeUnit};
use elver_sdk::Error;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::basic::Type as Physical;
use parquet::errors::ParquetError;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::reader::{ChunkReader, Length};
use std::io::{BufReader, Error as IoError, ErrorKind, Read, Result};
use std::ops::Range;
use std::sync::{Arc, Mutex};

/// The end of a file, which usually has everything it says about itself.
const TAIL: u64 = 512 << 10;
/// Parts that are closer than this are fetched as one.
const GAP: u64 = 1 << 20;
/// One request.
const BLOCK: u64 = 8 << 20;
/// Held for one reader. Row groups may be much larger.
const BUDGET: u64 = 64 << 20;

#[derive(Clone)]
pub struct Input(Arc<Inner>);

struct Inner {
    file: Handle,
    size: u64,
    /// Those that are known to be needed, in order.
    parts: Mutex<Vec<Part>>,
    /// How much of a part is there at a time.
    step: u64,
    /// The first error. The library keeps only its text.
    failed: Mutex<Option<Error>>,
}

struct Part {
    range: Range<u64>,
    /// Where `bytes` are.
    at: u64,
    bytes: Bytes,
}

/// Joins ranges that are close to each other, and cuts large ones.
fn requests(mut ranges: Vec<Range<u64>>) -> Vec<Range<u64>> {
    ranges.sort_by_key(|r| r.start);
    let mut joined: Vec<Range<u64>> = vec![];
    for range in ranges {
        match joined.last_mut() {
            Some(last) if range.start <= last.end + GAP => last.end = last.end.max(range.end),
            _ => joined.push(range),
        }
    }
    let cut = |r: Range<u64>| {
        let end = r.end;
        r.step_by(BLOCK as usize).map(move |at| at..(at + BLOCK).min(end))
    };
    joined.into_iter().flat_map(cut).collect()
}

/// The bytes of some columns that have these rows.
fn needed(
    metadata: &ParquetMetaData,
    group: usize,
    leaves: impl Iterator<Item = usize>,
    rows: Range<u64>,
) -> Vec<Range<u64>> {
    let mut out = vec![];
    let whole = metadata.row_group(group).num_rows().max(0) as u64;
    for leaf in leaves {
        let column = metadata.row_group(group).column(leaf);
        let start = column.dictionary_page_offset().unwrap_or(column.data_page_offset()).max(0);
        let all = start as u64..start as u64 + column.compressed_size().max(0) as u64;
        let index = metadata.page_index().and_then(|index| index.offset_index(group, leaf));
        let pages = index.map(|index| &index.page_locations()[..]).unwrap_or_default();
        if pages.is_empty() || rows == (0..whole) {
            out.push(all);
            continue;
        }
        let first = |i: usize| pages.get(i).map_or(whole, |p| p.first_row_index.max(0) as u64);
        // In front of the first page may be a dictionary.
        out.push(all.start..(pages[0].offset.max(0) as u64).clamp(all.start, all.end));
        for (i, page) in pages.iter().enumerate() {
            if first(i) < rows.end && first(i + 1) > rows.start {
                let at = page.offset.max(0) as u64;
                out.push(at..at + page.compressed_page_size.max(0) as u64);
            }
        }
    }
    out.retain(|r| !r.is_empty());
    out
}

impl Input {
    /// To find out what is in a file.
    pub fn look(file: Handle, size: u64) -> Self {
        Self::new(file, Some(size.saturating_sub(TAIL)..size), BLOCK, size)
    }

    /// To read it from front to back.
    pub fn all(file: Handle, size: u64) -> Self {
        Self::new(file, Some(0..size), BLOCK, size)
    }

    /// To read some rows of a row group.
    pub fn rows(
        file: Handle,
        size: u64,
        metadata: &ParquetMetaData,
        group: usize,
        leaves: impl Iterator<Item = usize>,
        rows: Range<u64>,
    ) -> Self {
        if !file.is_far() {
            return Self::new(file, vec![], BLOCK, size);
        }
        let ranges = needed(metadata, group, leaves, rows);
        let total: u64 = ranges.iter().map(|r| r.end - r.start).sum();
        if total <= BUDGET {
            return Self::new(file, requests(ranges), BLOCK, size);
        }
        // The columns are read side by side, each from front to back.
        let step = (BUDGET / ranges.len() as u64).clamp(256 << 10, BLOCK);
        Self::new(file, ranges, step, size)
    }

    fn new(
        file: Handle,
        ranges: impl IntoIterator<Item = Range<u64>>,
        step: u64,
        size: u64,
    ) -> Self {
        let mut ranges: Vec<_> = ranges.into_iter().collect();
        ranges.sort_by_key(|r| r.start);
        ranges.iter_mut().for_each(|r| r.end = r.end.min(size));
        let far = file.is_far();
        let parts = ranges.into_iter().filter(|r| far && !r.is_empty());
        let parts = parts.map(|r| Part { at: r.start, range: r, bytes: Bytes::new() }).collect();
        let (parts, failed) = (Mutex::new(parts), Mutex::default());
        Self(Arc::new(Inner { file, size, parts, step, failed }))
    }

    /// Asks for the beginning of all parts at once.
    pub fn fetch(&self) -> elver_sdk::Result<()> {
        let mut parts = self.0.parts.lock().unwrap();
        let first = |p: &Part| p.at..(p.at + self.0.step).min(p.range.end);
        let ranges: Vec<_> = parts.iter().map(first).collect();
        for (part, bytes) in parts.iter_mut().zip(self.0.file.all_bytes(&ranges)?) {
            part.bytes = bytes;
        }
        Ok(())
    }

    /// What the file says about itself.
    pub fn metadata(
        &self,
        options: impl Fn() -> ArrowReaderOptions,
    ) -> elver_sdk::Result<ArrowReaderMetadata> {
        self.fetch()?;
        let load = |options| {
            ArrowReaderMetadata::load(self, options)
                .map_err(|e| self.failed().unwrap_or_else(|| broken(e)))
        };
        let found = load(options())?;
        // Old programs have times that nanoseconds cannot hold in this type.
        let roots = found.parquet_schema().root_schema().get_fields();
        let old =
            |i: usize| roots[i].is_primitive() && roots[i].get_physical_type() == Physical::INT96;
        if !(0..roots.len()).any(old) {
            return Ok(found);
        }
        let fields = found.schema().fields().iter().enumerate().map(|(i, f)| match f.data_type() {
            DataType::Timestamp(_, zone) if old(i) => {
                let ty = DataType::Timestamp(TimeUnit::Microsecond, zone.clone());
                f.as_ref().clone().with_data_type(ty)
            }
            _ => f.as_ref().clone(),
        });
        load(options().with_schema(Arc::new(Schema::new(fields.collect::<Vec<_>>()))))
    }

    /// Why reading failed, if it did.
    pub fn failed(&self) -> Option<Error> {
        self.0.failed.lock().unwrap().clone()
    }
}

impl Inner {
    /// Some bytes from `at` on, of the `want` that are wanted.
    fn some(&self, at: u64, want: u64) -> Result<Bytes> {
        let mut parts = self.parts.lock().unwrap();
        let next = parts.partition_point(|p| p.range.end <= at);
        match parts.get_mut(next) {
            Some(part) if part.range.start <= at => {
                let end = part.at + part.bytes.len() as u64;
                if !(part.at..end).contains(&at) {
                    let end = (at + want.max(self.step)).min(part.range.end);
                    part.bytes = self.file.bytes(at..end)?;
                    part.at = at;
                }
                Ok(part.bytes.slice((at - part.at) as usize..))
            }
            other => {
                let end = other.map_or(self.size, |p| p.range.start);
                drop(parts);
                self.file.bytes(at..(at + want).min(end))
            }
        }
    }

    fn exactly(&self, start: u64, size: u64) -> Result<Bytes> {
        if start.checked_add(size).is_none_or(|end| end > self.size) {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        if !self.file.is_far() {
            return self.file.bytes(start..start + size);
        }
        let first = self.some(start, size)?;
        if first.len() as u64 >= size {
            return Ok(first.slice(..size as usize));
        }
        let mut out = BytesMut::with_capacity(size as usize);
        out.extend_from_slice(&first);
        while (out.len() as u64) < size {
            let left = size - out.len() as u64;
            let more = self.some(start + out.len() as u64, left)?;
            out.extend_from_slice(&more[..more.len().min(left as usize)]);
        }
        Ok(out.freeze())
    }

    fn noted<T>(&self, result: Result<T>) -> Result<T> {
        let Err(e) = result else { return result };
        if e.kind() == ErrorKind::UnexpectedEof {
            return Err(e);
        }
        let e = Error::from(e);
        self.failed.lock().unwrap().get_or_insert_with(|| e.clone());
        Err(IoError::other(e))
    }
}

pub struct From(Input, u64);

impl Read for From {
    fn read(&mut self, out: &mut [u8]) -> Result<usize> {
        let Self(Input(input), at) = self;
        let n = if input.file.is_far() {
            if out.is_empty() || *at >= input.size {
                return Ok(0);
            }
            let some = input.noted(input.some(*at, out.len() as u64))?;
            let n = some.len().min(out.len());
            out[..n].copy_from_slice(&some[..n]);
            n
        } else {
            input.file.read_at(out, *at)?
        };
        *at += n as u64;
        Ok(n)
    }
}

impl Length for Input {
    fn len(&self) -> u64 {
        self.0.size
    }
}

impl ChunkReader for Input {
    type T = BufReader<From>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(BufReader::new(From(self.clone(), start)))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        self.0.noted(self.0.exactly(start, length as u64)).map_err(|e| match e.kind() {
            ErrorKind::UnexpectedEof => ParquetError::EOF("it ends too early".into()),
            _ => e.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use elver_cloud::{memory::Memory, Address, Objects, When};
    use elver_sdk::Cancel;

    /// Whatever is fetched ahead, each read gives what is in the file.
    #[test]
    fn reads_anywhere_are_right() {
        let (store, cancel) = (Arc::new(Memory::default()), Cancel::default());
        let body: Vec<u8> = (0..100_000u32).map(|i| ((i * 7919) >> 5) as u8).collect();
        store.put("a", body.clone().into(), When::Always, &cancel).unwrap();
        let object = store.head("a", &cancel).unwrap().object;
        let address = Address::parse("s3://lake/a").unwrap();
        let size = body.len() as u64;
        let mut state = 1u64;
        let mut random = |most: u64| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (state >> 33) % most
        };
        for step in [1, 100, 5000, 1 << 20] {
            let file = Handle::object(store.clone(), object.clone(), address.clone(), &cancel);
            // They do not overlap, and there may be gaps.
            let mut at = 0;
            let mut parts = vec![];
            while at < size {
                let start = at + random(9000);
                at = start + random(30_000);
                parts.push(start..at);
            }
            let input = Input::new(file, parts, step, size);
            input.fetch().unwrap();
            for _ in 0..200 {
                let start = random(size);
                let length = random(20_000).min(size - start) as usize;
                let wanted = &body[start as usize..][..length];
                assert!(input.get_bytes(start, length).unwrap() == wanted, "{step} {start}");
                let mut out = vec![0; length];
                input.get_read(start).unwrap().read_exact(&mut out).unwrap();
                assert!(out == wanted, "{step} {start}");
            }
            let end = input.get_bytes(size - 1, 2).unwrap_err();
            assert!(matches!(end, ParquetError::EOF(_)) && input.failed().is_none(), "{end}");
        }
        // It is another file now.
        store.put("a", body.clone().into(), When::Always, &cancel).unwrap();
        let fresh = Handle::object(store, object, address, &cancel);
        let input = Input::new(fresh, vec![], 100, size);
        input.get_bytes(0, 10).unwrap_err();
        assert!(input.failed().unwrap().message.contains("changed"));
    }

    #[test]
    fn close_parts_are_one_request_and_large_ones_several() {
        const M: u64 = 1 << 20;
        assert_eq!(requests(vec![5 * M..6 * M, 0..M, M + 5..2 * M]), [0..2 * M, 5 * M..6 * M]);
        assert_eq!(
            requests(vec![0..9 * M, 9 * M..20 * M]),
            [0..8 * M, 8 * M..16 * M, 16 * M..20 * M]
        );
        assert_eq!(requests(vec![]), []);
    }
}
