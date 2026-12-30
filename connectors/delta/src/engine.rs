//! What the Delta library needs from the outside: files, JSON and Parquet. It has an engine of its
//! own for that, but it would bring a second way to reach object stores, with other settings.

use bytes::Bytes;
use delta_kernel::engine::arrow_conversion::{TryFromArrow as _, TryIntoArrow as _};
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::arrow_expression::ArrowEvaluationHandler;
use delta_kernel::engine::arrow_utils::{
    build_json_reorder_indices, fixup_json_read, fixup_parquet_read, json_arrow_schema,
    ordering_needs_row_indexes, parquet_read_plan, parse_json, to_json_bytes, RowIndexBuilder,
};
use delta_kernel::engine::parquet_row_group_skipping::ParquetRowGroupSkipping;
use delta_kernel::engine::{reader_options, writer_options};
use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::schema::{SchemaRef, StructType};
use delta_kernel::{
    Engine, EngineData, EvaluationHandler, FileDataReadResultIterator, FileMeta, FileSize,
    FileSlice, JsonHandler, KernelError, KernelResult, KernelResultIterator, ParquetFooter,
    ParquetHandler, PredicateRef, StorageHandler,
};
use elver_lake::folder::Folder;
use elver_lake::input::Input;
use elver_sdk::arrow::json::ReaderBuilder;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::Error;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ArrowWriter;
use std::sync::{Arc, Mutex};
use url::Url;

const ROWS: usize = 8 << 10;

/// The files of one table.
#[derive(Clone)]
pub struct Files(Arc<Inner>);

struct Inner {
    folder: Folder,
    root: Url,
    /// The first error of ours. The library keeps only its text.
    failed: Mutex<Option<Error>>,
}

/// The address the library knows a table by. It is never opened.
fn root(folder: &Folder) -> Url {
    let mut url = Url::parse("elver://table/").expect("a constant");
    url.path_segments_mut().expect("it has a path").pop_if_empty().push(&folder.name()).push("");
    url
}

impl Files {
    pub fn new(folder: Folder) -> Self {
        let root = root(&folder);
        Self(Arc::new(Inner { folder, root, failed: Mutex::default() }))
    }

    pub fn root(&self) -> &Url {
        &self.0.root
    }

    pub fn folder(&self) -> &Folder {
        &self.0.folder
    }

    /// The error behind one of the library.
    pub fn explain(&self, e: impl std::fmt::Display) -> Error {
        let ours = self.0.failed.lock().unwrap().take();
        ours.unwrap_or_else(|| {
            let text = e.to_string();
            let text = text.strip_prefix("Generic delta kernel error: ").unwrap_or(&text);
            Error::fatal(format!("{}: {text}", self.0.folder.shown("")))
        })
    }

    fn noted<T>(&self, result: elver_sdk::Result<T>) -> KernelResult<T> {
        result.map_err(|e| {
            let text = e.message.clone();
            self.0.failed.lock().unwrap().get_or_insert(e);
            KernelError::generic(text)
        })
    }

    /// The name of a file in the folder of the table.
    pub fn name(&self, url: &Url) -> KernelResult<String> {
        let name = url.as_str().strip_prefix(self.0.root.as_str());
        let name = name.ok_or_else(|| {
            KernelError::unsupported(format!(
                "the table has a file in another place, {url}, as shallow clones do"
            ))
        })?;
        Ok(percent(name))
    }

    /// The address of a file in the folder of the table.
    pub fn url(&self, name: &str) -> Url {
        let mut url = self.0.root.clone();
        url.path_segments_mut().expect("it has a path").pop_if_empty().extend(name.split('/'));
        url
    }

    fn missing(url: &Url) -> KernelError {
        KernelError::FileNotFound(url.to_string())
    }

    fn bytes(&self, url: &Url) -> KernelResult<Bytes> {
        let read = self.noted(self.0.folder.read(&self.name(url)?, None))?;
        read.ok_or_else(|| Self::missing(url))
    }

    /// Opens a Parquet file.
    fn look(&self, url: &Url) -> KernelResult<(Input, ArrowReaderMetadata)> {
        let found = self.noted(self.0.folder.open(&self.name(url)?))?;
        let (file, size) = found.ok_or_else(|| Self::missing(url))?;
        let input = Input::look(file.clone(), size);
        let meta = self.noted(input.metadata(reader_options))?;
        Ok((Input::all(file, size), meta))
    }
}

/// Undoes the escapes of an address.
fn percent(text: &str) -> String {
    let (mut out, bytes, mut i) = (vec![], text.as_bytes(), 0);
    while i < bytes.len() {
        let code = text.get(i + 1..i + 3).and_then(|h| u8::from_str_radix(h, 16).ok());
        match code.filter(|_| bytes[i] == b'%') {
            Some(code) => {
                out.push(code);
                i += 3;
            }
            None => {
                out.push(bytes[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

impl StorageHandler for Files {
    fn list_from(
        &self,
        path: &Url,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        // All after this file, or all in this folder.
        let after = self.name(path)?;
        let end = end.map(|end| self.name(end)).transpose()?;
        let (folder, _) = after.rsplit_once('/').unwrap_or(("", &after));
        let mut out = vec![];
        for item in self.noted(self.0.folder.list(folder))? {
            let name =
                if folder.is_empty() { item.name } else { format!("{folder}/{}", item.name) };
            if name > after && end.as_ref().is_none_or(|end| name <= *end) {
                let url = self.url(&name);
                out.push(Ok(FileMeta::new(url, item.modified, item.size)));
            }
        }
        Ok(Box::new(out.into_iter()))
    }

    fn read_files(
        &self,
        files: Vec<FileSlice>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        let this = self.clone();
        Ok(Box::new(files.into_iter().map(move |(url, range)| {
            let read = this.noted(this.0.folder.read(&this.name(&url)?, range))?;
            read.ok_or_else(|| Self::missing(&url))
        })))
    }

    fn copy_atomic(&self, _: &Url, dest: &Url) -> KernelResult<()> {
        Err(KernelError::unsupported(format!("{dest} belongs to a table of a catalog")))
    }

    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
        match self.noted(self.0.folder.put(&self.name(path)?, &data, overwrite))? {
            true => Ok(()),
            false => Err(KernelError::FileAlreadyExists(path.to_string())),
        }
    }

    fn head(&self, path: &Url) -> KernelResult<FileMeta> {
        let size = self.noted(self.0.folder.size(&self.name(path)?))?;
        let size = size.ok_or_else(|| Self::missing(path))?;
        Ok(FileMeta::new(path.clone(), 0, size))
    }

    fn delete(&self, path: &Url) -> KernelResult<()> {
        self.noted(self.0.folder.delete(&self.name(path)?))
    }
}

impl JsonHandler for Files {
    fn parse_json(
        &self,
        json_strings: Box<dyn EngineData>,
        output_schema: SchemaRef,
    ) -> KernelResult<Box<dyn EngineData>> {
        parse_json(json_strings, output_schema)
    }

    fn read_json_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        _: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        let schema = Arc::new(json_arrow_schema(&physical_schema)?);
        let order = build_json_reorder_indices(&physical_schema)?;
        let (this, files) = (self.clone(), files.to_vec());
        let read = move |file: FileMeta| -> KernelResult<Vec<KernelResult<Box<dyn EngineData>>>> {
            let bytes = this.bytes(&file.location)?;
            let reader = ReaderBuilder::new(schema.clone())
                .with_batch_size(ROWS)
                .with_coerce_primitive(true)
                .build(&bytes[..])?;
            let batch = |batch: Result<RecordBatch, _>| -> KernelResult<Box<dyn EngineData>> {
                Ok(Box::new(fixup_json_read(batch?, &order, file.location.as_str())?))
            };
            Ok(reader.map(batch).collect())
        };
        Ok(Box::new(
            files.into_iter().flat_map(move |file| read(file).unwrap_or_else(|e| vec![Err(e)])),
        ))
    }

    fn write_json_file(
        &self,
        path: &Url,
        data: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        overwrite: bool,
    ) -> KernelResult<FileSize> {
        let bytes = to_json_bytes(data)?;
        let size = bytes.len() as FileSize;
        StorageHandler::put(self, path, bytes.into(), overwrite)?;
        Ok(size)
    }
}

impl ParquetHandler for Files {
    fn read_parquet_files(
        &self,
        files: &[FileMeta],
        physical_schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        type Rows = Box<dyn Iterator<Item = KernelResult<Box<dyn EngineData>>> + Send>;
        let (this, files) = (self.clone(), files.to_vec());
        let read = move |file: FileMeta| -> KernelResult<Rows> {
            let (input, meta) = this.look(&file.location)?;
            let (order, mask) = parquet_read_plan(&physical_schema, &meta)?;
            let mut numbers = ordering_needs_row_indexes(&order)
                .then(|| RowIndexBuilder::new(meta.metadata().row_groups()));
            let mut builder =
                ParquetRecordBatchReaderBuilder::new_with_metadata(input.clone(), meta)
                    .with_batch_size(ROWS);
            if let Some(mask) = mask {
                builder = builder.with_projection(mask);
            }
            if let Some(predicate) = &predicate {
                builder = builder.with_row_group_filter(predicate, numbers.as_mut());
            }
            let mut numbers = numbers.map(|n| n.build()).transpose()?;
            let (this, schema) = (this.clone(), physical_schema.clone());
            Ok(Box::new(builder.build()?.map(move |batch| {
                let batch = batch.map_err(|e| match input.failed() {
                    Some(ours) => this.noted::<()>(Err(ours)).unwrap_err(),
                    None => KernelError::from(e),
                })?;
                let name = file.location.as_str();
                let read =
                    fixup_parquet_read(batch, &order, numbers.as_mut(), Some(name), Some(&schema));
                Ok(Box::new(read?) as Box<dyn EngineData>)
            })))
        };
        Ok(Box::new(files.into_iter().flat_map(move |file| {
            read(file).unwrap_or_else(|e| Box::new(std::iter::once(Err(e))))
        })))
    }

    /// Only for checkpoints.
    fn write_parquet_file(
        &self,
        location: Url,
        mut data: Box<dyn KernelResultIterator<Box<dyn EngineData>>>,
    ) -> KernelResult<FileSize> {
        let batch = |data: Box<dyn EngineData>| -> KernelResult<RecordBatch> {
            Ok((*ArrowEngineData::try_from_engine_data(data)?).into())
        };
        let first = data.next().ok_or_else(|| KernelError::generic("nothing to write"))??;
        let first = batch(first)?;
        let mut out = vec![];
        let mut writer =
            ArrowWriter::try_new_with_options(&mut out, first.schema(), writer_options())?;
        writer.write(&first)?;
        for data in data {
            writer.write(&batch(data?)?)?;
        }
        writer.close()?;
        let size = out.len() as FileSize;
        StorageHandler::put(self, &location, out.into(), true)?;
        Ok(size)
    }

    fn read_parquet_footer(&self, file: &FileMeta) -> KernelResult<ParquetFooter> {
        let (_, meta) = self.look(&file.location)?;
        Ok(ParquetFooter { schema: Arc::new(StructType::try_from_arrow(meta.schema().as_ref())?) })
    }
}

impl Engine for Files {
    fn evaluation_handler(&self) -> Arc<dyn EvaluationHandler> {
        Arc::new(ArrowEvaluationHandler)
    }
    fn storage_handler(&self) -> Arc<dyn StorageHandler> {
        Arc::new(self.clone())
    }
    fn json_handler(&self) -> Arc<dyn JsonHandler> {
        Arc::new(self.clone())
    }
    fn parquet_handler(&self) -> Arc<dyn ParquetHandler> {
        Arc::new(self.clone())
    }
}

/// The schema as Arrow has it.
pub fn arrow(schema: &StructType) -> KernelResult<elver_sdk::arrow::datatypes::SchemaRef> {
    let schema: elver_sdk::arrow::datatypes::Schema = schema.try_into_arrow()?;
    Ok(Arc::new(schema))
}
