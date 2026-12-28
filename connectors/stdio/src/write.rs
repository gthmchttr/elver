//! Rows as CSV, JSON or Arrow, staged in a temporary file. Nothing reaches stdout
//! until commit copies the staged file there: a pipe cannot take bytes back, so the
//! whole document is ready before the first byte is written.

use crate::config::{Format, JsonShape, Write};
use elver_sdk::arrow::ipc::writer::StreamWriter;
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{ColumnType, Error, Result, Schema};

pub use elver_files::write::Target;

/// Writes one stream's batches into `out`, in the order lanes finish. The sink gives
/// each lane its own staging file and copies them in slot order at commit, so the
/// document's rows are in a known order however lanes raced.
pub struct Formatter {
    config: Write,
    schema: Schema,
    targets: Vec<Target>,
    /// Rows written in this lane, for JSON array commas.
    pub rows: u64,
}

impl Formatter {
    pub fn new(config: Write, schema: Schema) -> Self {
        let targets = schema
            .fields
            .iter()
            .enumerate()
            .map(|(i, f)| Target { from: Some(i), ty: f.ty.clone() })
            .collect();
        Self { config, schema, targets, rows: 0 }
    }

    /// What comes before the first row: a CSV header, or the opening of a JSON array.
    /// Written at commit, before the lanes, so lanes hold rows only and can be copied
    /// in slot order however they raced. Arrow's header is written by its writer at
    /// commit instead; see sink.rs.
    pub fn begin(&self, out: &mut impl std::io::Write) -> Result<()> {
        match self.config.format {
            Format::Csv if self.config.header => {
                let names: Vec<Vec<u8>> =
                    self.schema.fields.iter().map(|f| f.name.as_bytes().to_vec()).collect();
                self.csv_row(out, &names.iter().map(|n| Some(n.as_slice())).collect::<Vec<_>>())
            }
            Format::Json if self.config.json_shape == JsonShape::Array => {
                out.write_all(b"[")?;
                Ok(())
            }
            _ => Ok(()),
        }
    }

    pub fn batch(&mut self, out: &mut impl std::io::Write, batch: &RecordBatch) -> Result<()> {
        for row in 0..batch.num_rows() {
            match self.config.format {
                Format::Csv => self.csv_batch_row(out, batch, row)?,
                Format::Json => self.json_row(out, batch, row)?,
                Format::Arrow => unreachable!("Arrow is encoded at commit"),
            }
            self.rows += 1;
        }
        Ok(())
    }

    /// What comes after the last row, written at commit after the lanes.
    pub fn finish(&self, out: &mut impl std::io::Write) -> Result<()> {
        if self.config.format == Format::Json && self.config.json_shape == JsonShape::Array {
            out.write_all(b"]\n")?;
        }
        Ok(())
    }

    fn cell(&self, batch: &RecordBatch, column: usize, row: usize) -> Result<Option<Vec<u8>>> {
        let cells = elver_files::write::Cells::of(&self.targets[column], batch);
        if cells.is_null(row) {
            return Ok(None);
        }
        let mut out = Vec::new();
        cells.show(row, b'T', &mut out)?;
        Ok(Some(out))
    }

    fn csv_batch_row(
        &self,
        out: &mut impl std::io::Write,
        batch: &RecordBatch,
        row: usize,
    ) -> Result<()> {
        let mut fields = Vec::with_capacity(self.schema.fields.len());
        for column in 0..self.schema.fields.len() {
            fields.push(self.cell(batch, column, row)?);
        }
        let shown: Vec<Option<&[u8]>> = fields.iter().map(|f| f.as_deref()).collect();
        self.csv_row(out, &shown)
    }

    fn csv_row(&self, out: &mut impl std::io::Write, fields: &[Option<&[u8]>]) -> Result<()> {
        let (delimiter, quote) = (self.config.delimiter, self.config.quote);
        let mut line = Vec::new();
        for (i, field) in fields.iter().enumerate() {
            if i > 0 {
                line.push(delimiter);
            }
            match field {
                None => line.extend(self.config.null.as_bytes()),
                Some(value) => {
                    // Quote what would otherwise be read back as something else:
                    // empty text (null is empty), the null text, and anything with
                    // a delimiter, quote or line break in it.
                    let risky = value.is_empty()
                        || *value == self.config.null.as_bytes()
                        || value.iter().any(|b| [delimiter, quote, b'\n', b'\r'].contains(b));
                    if risky {
                        line.push(quote);
                        for b in *value {
                            if *b == quote {
                                line.push(quote);
                            }
                            line.push(*b);
                        }
                        line.push(quote);
                    } else {
                        line.extend(*value);
                    }
                }
            }
        }
        line.push(b'\n');
        out.write_all(&line)?;
        Ok(())
    }

    fn json_row(
        &mut self,
        out: &mut impl std::io::Write,
        batch: &RecordBatch,
        row: usize,
    ) -> Result<()> {
        let mut line = Vec::new();
        if self.config.json_shape == JsonShape::Array && self.rows > 0 {
            line.push(b',');
        }
        line.push(b'{');
        let mut first = true;
        for (column, field) in self.schema.fields.iter().enumerate() {
            let value = self.cell(batch, column, row)?;
            // In a json column, null is a value, so a missing key is the null.
            if value.is_none() && field.ty == ColumnType::Json {
                continue;
            }
            if !first {
                line.push(b',');
            }
            first = false;
            line.extend(serde_json::to_vec(&field.name).expect("a name is JSON"));
            line.push(b':');
            match value {
                None => line.extend(b"null"),
                Some(value) => line.extend(json_value(&field.ty, &value)),
            }
        }
        line.push(b'}');
        if self.config.json_shape == JsonShape::Lines {
            line.push(b'\n');
        }
        out.write_all(&line)?;
        Ok(())
    }
}

/// One value as JSON, exactly: numbers keep every digit, text is quoted, a json
/// column is the value itself.
fn json_value(ty: &ColumnType, value: &[u8]) -> Vec<u8> {
    let text = String::from_utf8_lossy(value);
    match ty {
        ColumnType::Bool
        | ColumnType::Int16
        | ColumnType::Int32
        | ColumnType::Int64
        | ColumnType::Decimal { .. } => value.to_vec(),
        ColumnType::Float32 | ColumnType::Float64 => match text.as_ref() {
            "NaN" => b"\"NaN\"".to_vec(),
            "inf" => b"\"Infinity\"".to_vec(),
            "-inf" => b"\"-Infinity\"".to_vec(),
            _ => value.to_vec(),
        },
        ColumnType::NumericText => match text.as_ref() {
            "NaN" | "Infinity" | "-Infinity" => {
                serde_json::to_vec(&text.as_ref()).expect("text is JSON")
            }
            _ => value.to_vec(),
        },
        ColumnType::Json => {
            // Line breaks between its parts become spaces, so one record is one line.
            value.iter().map(|b| if matches!(b, b'\n' | b'\r') { b' ' } else { *b }).collect()
        }
        _ => serde_json::to_vec(&text.as_ref()).expect("text is JSON"),
    }
}

/// Encodes staged Arrow batches as one IPC stream. Batches arrive as Arrow already,
/// so this is a copy with a header: the cheapest format here, and the only one that
/// carries its types with it.
pub fn arrow_stream(
    schema: &Schema,
    batches: &[RecordBatch],
    out: &mut impl std::io::Write,
) -> Result<()> {
    let arrow_schema = elver_sdk::convert::to_arrow(schema);
    let mut writer = StreamWriter::try_new(out, &arrow_schema)
        .map_err(|e| Error::fatal(format!("cannot write Arrow to stdout: {e}")))?;
    for batch in batches {
        writer
            .write(batch)
            .map_err(|e| Error::fatal(format!("cannot write Arrow to stdout: {e}")))?;
    }
    writer.finish().map_err(|e| Error::fatal(format!("cannot finish Arrow on stdout: {e}")))?;
    Ok(())
}
