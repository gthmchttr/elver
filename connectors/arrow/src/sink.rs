//! Writing. Each lane encodes and compresses its batches by itself, and only putting them into the
//! one file takes turns. The file format ends with a footer that says where each batch is, so
//! parts are joined by copying their batches.

use crate::config::ENDINGS;
use crate::input::{broken, Event, Input};
use arrow::ipc::writer::{
    write_message, DictionaryTracker, FileWriter, IpcDataGenerator, IpcWriteContext,
    IpcWriteOptions, StreamWriter,
};
use arrow::ipc::{Block, CompressionType, FooterBuilder};
use elver_files::out::Out;
use elver_files::sink::{self, Input as From, Part};
use elver_files::typed::{arrow_schema, filled};
use elver_files::write::Target;
use elver_sdk::arrow::array::RecordBatchOptions;
use elver_sdk::arrow::datatypes::SchemaRef;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::{Error, Result};
use flatbuffers::FlatBufferBuilder;
use serde::Deserialize;
use std::io::Write;
use std::sync::{Arc, Mutex};

/// What ends a stream, and what is before the footer of a file.
const END: [u8; 8] = [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    File,
    Stream,
}

#[derive(Debug, Clone)]
pub struct Format {
    pub kind: Kind,
    pub compression: Option<CompressionType>,
    pub batch_rows: usize,
}

impl Format {
    fn options(&self) -> Result<IpcWriteOptions> {
        IpcWriteOptions::default().try_with_compression(self.compression).map_err(broken)
    }

    /// What a file begins with, up to the first batch.
    fn header(&self, schema: &SchemaRef) -> Result<Vec<u8>> {
        let mut out = vec![];
        let options = self.options()?;
        // Neither is finished, which would end the file.
        match self.kind {
            Kind::File => {
                FileWriter::try_new_with_options(&mut out, schema, options).map_err(broken)?;
            }
            Kind::Stream => {
                StreamWriter::try_new_with_options(&mut out, schema, options).map_err(broken)?;
            }
        }
        Ok(out)
    }

    fn open(&self, out: Out, schema: &SchemaRef) -> Result<Output> {
        let mut output = Output { out, bytes: 0, blocks: vec![], ended: false };
        output.write(&self.header(schema)?)?;
        Ok(output)
    }
}

/// The file being written.
struct Output {
    out: Out,
    bytes: u64,
    /// Where the batches are.
    blocks: Vec<Block>,
    ended: bool,
}

impl Output {
    fn write(&mut self, bytes: &[u8]) -> Result<()> {
        self.out.write_all(bytes)?;
        self.bytes += bytes.len() as u64;
        Ok(())
    }

    /// A batch of a header and a body with these lengths.
    fn batch(&mut self, message: &[u8], header: usize, body: usize) -> Result<()> {
        self.blocks.push(Block::new(self.bytes as i64, header as i32, body as i64));
        self.write(message)
    }

    fn end(&mut self, kind: Kind, schema: &SchemaRef) -> Result<()> {
        if self.ended {
            return Ok(());
        }
        self.write(&END)?;
        if kind == Kind::File {
            let footer = footer(schema, &self.blocks);
            self.write(&footer)?;
            self.write(&(footer.len() as i32).to_le_bytes())?;
            self.write(b"ARROW1")?;
        }
        self.out.flush()?;
        self.ended = true;
        Ok(())
    }
}

fn footer(schema: &SchemaRef, blocks: &[Block]) -> Vec<u8> {
    let mut fbb = FlatBufferBuilder::new();
    let dictionaries = fbb.create_vector::<Block>(&[]);
    let batches = fbb.create_vector(blocks);
    let schema = arrow::ipc::convert::IpcSchemaEncoder::new()
        .with_dictionary_tracker(&mut DictionaryTracker::new(true))
        .schema_to_fb_offset(&mut fbb, schema);
    let mut footer = FooterBuilder::new(&mut fbb);
    footer.add_version(arrow::ipc::MetadataVersion::V5);
    footer.add_schema(schema);
    footer.add_dictionaries(dictionaries);
    footer.add_recordBatches(batches);
    let footer = footer.finish();
    fbb.finish(footer, None);
    fbb.finished_data().to_vec()
}

impl sink::Format for Format {
    const ENDINGS: &'static [&'static str] = &ENDINGS;
    const HEADER: bool = true;
    type Body = Body;

    fn ending(&self) -> &'static str {
        match self.kind {
            Kind::File => ".arrow",
            Kind::Stream => ".ipc",
        }
    }

    fn begin(&self, out: Out, part: Part) -> Result<Body> {
        let schema = arrow_schema(part.fields);
        let output = Mutex::new(self.open(out, &schema)?);
        Ok(Body { format: self.clone(), schema, columns: part.columns, output })
    }

    /// Copies the batches of the parts as they are.
    fn join(&self, parts: &[From], whole: Out) -> Result<()> {
        let (mut output, mut whole) = (None, Some(whole));
        for From { name, file, size } in parts {
            let at = |e: Error| e.context(name);
            let part = Input::look(file, *size).map_err(at)?;
            let (output, schema) = match &mut output {
                Some(found) => found,
                none => {
                    let out = whole.take().ok_or_else(|| Error::fatal("lost the file"))?;
                    none.insert((self.open(out, &part.schema)?, part.schema.clone()))
                }
            };
            if *schema != part.schema {
                return Err(at(Error::fatal("the parts do not have the same columns")));
            }
            for event in &part.events {
                let Event::Batch(place, _) = event else {
                    return Err(at(Error::fatal("a part has a dictionary")));
                };
                let message = file.bytes(place.offset..place.offset + place.bytes())?;
                output.batch(&message, place.header as usize, place.body as usize)?;
            }
        }
        if let Some((mut output, schema)) = output {
            output.end(self.kind, &schema)?;
        }
        Ok(())
    }
}

pub struct Body {
    format: Format,
    schema: SchemaRef,
    columns: Vec<Target>,
    output: Mutex<Output>,
}

impl sink::Body for Body {
    type Lane = Lane;

    fn lane(self: &Arc<Self>) -> Result<Lane> {
        Ok(Lane {
            body: self.clone(),
            options: self.format.options()?,
            context: IpcWriteContext::default(),
            message: vec![],
        })
    }

    /// Every part is a complete file, or it could not be read to join it.
    fn end(&self, _: bool) -> Result<u64> {
        let mut output = self.output.lock().unwrap();
        output.end(self.format.kind, &self.schema)?;
        Ok(output.bytes)
    }

    fn size(&self) -> u64 {
        self.output.lock().unwrap().bytes
    }
}

pub struct Lane {
    body: Arc<Body>,
    options: IpcWriteOptions,
    context: IpcWriteContext,
    /// One encoded batch.
    message: Vec<u8>,
}

impl sink::Lane for Lane {
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let body = self.body.clone();
        let columns = filled(&body.columns, &body.schema, batch)?;
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        let batch = RecordBatch::try_new_with_options(body.schema.clone(), columns, &options)
            .map_err(|e| Error::fatal(e.to_string()))?;
        let rows = body.format.batch_rows;
        for at in (0..batch.num_rows()).step_by(rows) {
            let batch = batch.slice(at, rows.min(batch.num_rows() - at));
            // No column of a lane is a dictionary.
            let (_, encoded) = IpcDataGenerator::default()
                .encode(&batch, &mut DictionaryTracker::new(true), &self.options, &mut self.context)
                .map_err(broken)?;
            self.message.clear();
            let (header, data) =
                write_message(&mut self.message, encoded, &self.options).map_err(broken)?;
            body.output.lock().unwrap().batch(&self.message, header, data)?;
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        Ok(())
    }
}
