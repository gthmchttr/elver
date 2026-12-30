//! Which rows of a file are gone. Iceberg has three ways to say it: the numbers of rows in files of
//! their own, the same as a bitmap, and values that deleted rows have.

use crate::manifest::{Entry, Part, EQUALITY};
use crate::spec::{Metadata, ID};
use crate::table::{read_error, reader, Table};
use elver_lake::fatal;
use elver_lake::read::Look;
use elver_sdk::arrow::array::*;
use elver_sdk::arrow::compute::cast;
use elver_sdk::arrow::datatypes::{DataType, Int64Type};
use elver_sdk::arrow::row::{RowConverter, SortField};
use elver_sdk::{Cancel, Error, ErrorClass, Result};
use roaring::RoaringTreemap;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

/// The ids of the columns of a file with numbers of rows.
pub const PATH: i32 = 2_147_483_546;
pub const POS: i32 = 2_147_483_545;
const MAGIC: u32 = 1_681_511_377;

/// A file that says what is deleted. It is read once, however many files with rows it is about.
pub struct DeleteFile {
    entry: Entry,
    read: Mutex<Option<Arc<Read>>>,
}

enum Read {
    /// The numbers of rows, by file.
    Rows(HashMap<String, Vec<u64>>),
    /// The values that deleted rows have.
    Values { keys: RowConverter, all: HashSet<Box<[u8]>> },
}

/// All of a table, by what they can be about.
#[derive(Default)]
pub struct Deletes {
    /// Bitmaps, which stand for all the numbers for a file.
    vectors: HashMap<String, Arc<DeleteFile>>,
    by_file: HashMap<String, Vec<Arc<DeleteFile>>>,
    by_part: HashMap<(i32, Part), Vec<Arc<DeleteFile>>>,
    /// For files in any partition.
    everywhere: Vec<Arc<DeleteFile>>,
}

impl DeleteFile {
    pub fn new(entry: Entry) -> Self {
        Self { entry, read: Mutex::default() }
    }

    fn is_equality(&self) -> bool {
        self.entry.file.content == EQUALITY
    }

    /// The only file it is about, if there is just one.
    fn about(&self) -> Option<String> {
        let file = &self.entry.file;
        let ends = || {
            let (low, high) = (file.lower.get(&PATH)?, file.upper.get(&PATH)?);
            (low == high).then(|| String::from_utf8(low.clone()).ok()).flatten()
        };
        file.about.clone().or_else(ends)
    }

    fn read(&self, table: &Table, cancel: &Cancel) -> Result<Arc<Read>> {
        let mut read = self.read.lock().unwrap();
        if let Some(read) = &*read {
            return Ok(read.clone());
        }
        let new = match (&self.entry.file.blob, self.is_equality()) {
            (Some(blob), _) => self.vector(table, *blob),
            (None, true) => self.values(table, cancel),
            (None, false) => self.numbers(table, cancel),
        };
        let new = Arc::new(new.map_err(|e| e.context(&self.entry.file.path))?);
        Ok(read.insert(new).clone())
    }

    fn vector(&self, table: &Table, (at, size): (i64, i64)) -> Result<Read> {
        let range = at.max(0) as u64..(at.max(0) + size.max(0)) as u64;
        let bytes = table.files.read(&self.entry.file.path, Some(range))?;
        let damaged = || Error::new(ErrorClass::BadData, "a deletion vector is damaged");
        let number = |at: usize| Some(u32::from_be_bytes(bytes.get(at..at + 4)?.try_into().ok()?));
        let end = bytes.len().checked_sub(4).filter(|end| *end >= 8).ok_or_else(damaged)?;
        let body = &bytes[4..end];
        let fine = number(0) == Some(body.len() as u32)
            && body.starts_with(&MAGIC.to_le_bytes())
            && number(end) == Some(crc32fast::hash(body));
        let rows = RoaringTreemap::deserialize_from(&body[4..]);
        let rows = rows.ok().filter(|_| fine).ok_or_else(damaged)?;
        if rows.len() != self.entry.file.rows.max(0) as u64 {
            return Err(damaged());
        }
        let about = self.about().ok_or_else(damaged)?;
        Ok(Read::Rows(HashMap::from([(about, rows.iter().collect())])))
    }

    fn numbers(&self, table: &Table, cancel: &Cancel) -> Result<Read> {
        let look = table.open(&self.entry)?;
        let find = |id: i32, name: &str| {
            let mut fields = look.meta.schema().fields().iter();
            let is = |text: &String| *text == id.to_string();
            fields
                .position(|f| f.metadata().get(ID).map_or(f.name() == name, is))
                .ok_or_else(|| Error::new(ErrorClass::BadData, format!("it has no column {name}")))
        };
        let (path, pos) = (find(PATH, "file_path")?, find(POS, "pos")?);
        let mut out: HashMap<String, Vec<u64>> = HashMap::new();
        let (input, reader) = reader(&look)?;
        for batch in reader {
            cancel.check()?;
            let batch = batch.map_err(|e| read_error(&input, e))?;
            let paths = cast(batch.column(path), &DataType::Utf8).map_err(fatal)?;
            let numbers = cast(batch.column(pos), &DataType::Int64).map_err(fatal)?;
            let numbers = numbers.as_primitive::<Int64Type>();
            if paths.null_count() + numbers.null_count() > 0 {
                return Err(Error::new(ErrorClass::BadData, "it has a null"));
            }
            for (path, number) in paths.as_string::<i32>().iter().flatten().zip(numbers.values()) {
                let number = u64::try_from(*number).map_err(fatal)?;
                match out.get_mut(path) {
                    Some(all) => all.push(number),
                    None => drop(out.insert(path.into(), vec![number])),
                }
            }
        }
        Ok(Read::Rows(out))
    }

    fn values(&self, table: &Table, cancel: &Cancel) -> Result<Read> {
        let columns = table.by_ids(&self.entry.file.equal)?;
        let look = table.open(&self.entry)?;
        let (mut keys, mut all) = (None, HashSet::new());
        for group in 0..look.meta.metadata().num_row_groups() {
            let part = (group, 0..look.count(group));
            table.read((&self.entry, &look), &columns, part, cancel, &mut |batch, _| {
                let keys = match &keys {
                    Some(keys) => keys,
                    None => keys.insert(converter(&batch)?),
                };
                let rows = keys.convert_columns(batch.columns()).map_err(fatal)?;
                all.extend(rows.iter().map(|row| Box::from(row.as_ref())));
                Ok(())
            })?;
        }
        let none = || RowConverter::new(vec![]).map_err(fatal);
        Ok(Read::Values { keys: keys.map_or_else(none, Ok)?, all })
    }
}

fn converter(batch: &elver_sdk::arrow::record_batch::RecordBatch) -> Result<RowConverter> {
    let fields = batch.columns().iter().map(|a| SortField::new(a.data_type().clone()));
    RowConverter::new(fields.collect()).map_err(fatal)
}

impl Deletes {
    pub fn new(files: Vec<DeleteFile>, meta: &Metadata) -> Result<Self> {
        let mut out = Self::default();
        for file in files.into_iter().map(Arc::new) {
            let entry = &file.entry;
            let whole = meta.spec_of(entry.spec).is_none_or(|spec| spec.is_whole());
            match (file.is_equality(), file.about()) {
                (true, _) if whole => out.everywhere.push(file),
                (false, Some(path)) if entry.file.blob.is_some() => {
                    out.vectors.insert(path, file);
                }
                (false, None) if entry.file.blob.is_some() => {
                    return Err(fatal("a deletion vector does not say which file it is about"));
                }
                (false, Some(path)) => out.by_file.entry(path).or_default().push(file),
                _ => {
                    let part = (entry.spec, entry.file.part.clone());
                    out.by_part.entry(part).or_default().push(file);
                }
            }
        }
        Ok(out)
    }

    /// Those that can be about a file.
    pub fn of(&self, data: &Entry) -> Vec<Arc<DeleteFile>> {
        let vector = self.vectors.get(&data.file.path);
        let near = self.by_file.get(&data.file.path);
        let near = near.into_iter().chain(self.by_part.get(&(data.spec, data.file.part.clone())));
        let near = near.flatten().chain(&self.everywhere).filter(|d| match d.is_equality() {
            // Rows that were added together with them are not meant.
            true => d.entry.sequence > data.sequence,
            false => vector.is_none() && d.entry.sequence >= data.sequence,
        });
        vector.into_iter().chain(near).cloned().collect()
    }
}

/// The numbers of the rows of a file that are gone, in order.
pub fn rows(
    table: &Table,
    entry: &Entry,
    look: &Look,
    deletes: &[Arc<DeleteFile>],
    cancel: &Cancel,
) -> Result<Vec<u64>> {
    let mut out = vec![];
    // Those with the same columns are looked at together.
    let mut values: HashMap<&[i32], Vec<Arc<Read>>> = HashMap::new();
    for file in deletes {
        let read = file.read(table, cancel)?;
        match &*read {
            Read::Rows(all) => out.extend(all.get(&entry.file.path).into_iter().flatten()),
            Read::Values { .. } => values.entry(&file.entry.file.equal).or_default().push(read),
        }
    }
    for (ids, all) in values {
        let columns = table.by_ids(ids)?;
        for group in 0..look.meta.metadata().num_row_groups() {
            let part = (group, 0..look.count(group));
            table.read((entry, look), &columns, part, cancel, &mut |batch, numbers| {
                for read in &all {
                    let Read::Values { keys, all } = &**read else { continue };
                    if all.is_empty() {
                        continue;
                    }
                    let rows = keys.convert_columns(batch.columns()).map_err(fatal)?;
                    let gone =
                        rows.iter().zip(&numbers).filter(|(row, _)| all.contains(row.as_ref()));
                    out.extend(gone.map(|(_, number)| number));
                }
                Ok(())
            })?;
        }
    }
    out.sort_unstable();
    out.dedup();
    let total = look.total();
    if out.last().is_some_and(|last| *last >= total) {
        let why = format!("{}: more rows are deleted than it has", entry.file.path);
        return Err(Error::new(ErrorClass::BadData, why));
    }
    Ok(out)
}
