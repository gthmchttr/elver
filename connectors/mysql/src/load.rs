//! How lanes send rows: with `LOAD DATA LOCAL`, or with `INSERT` where the server does not allow it.

use crate::encode::{Form, Rows};
use crate::wire::{without_values, Connection, Done};
use elver_sdk::arrow::record_batch::RecordBatch;
use elver_sdk::protocol::{ColumnType as T, Schema};
use elver_sdk::sql::{list, quote, Table};
use elver_sdk::{Error, ErrorClass, Result};

/// How many bytes are committed together. Clusters refuse transactions that are too large.
const COMMIT: usize = 64 << 20;
/// The rows and bytes of one `INSERT`.
const ROWS: usize = 1000;
const BYTES: usize = 1 << 20;

/// `LOAD DATA`, for rows with these columns. `number` is one more before them.
pub fn load_data(table: &Table, schema: &Schema, number: Option<&str>) -> String {
    let mut names: Vec<_> = number.map(quote).into_iter().collect();
    let mut set = vec![];
    for (i, f) in schema.fields.iter().enumerate() {
        match f.ty {
            // These take bytes for something else than text.
            T::Json | T::Uuid => {
                names.push(format!("@v{i}"));
                set.push(format!("{} = CONVERT(@v{i} USING utf8mb4)", quote(&f.name)));
            }
            _ => names.push(quote(&f.name)),
        }
    }
    let set = if set.is_empty() { String::new() } else { format!(" SET {}", set.join(", ")) };
    // Escapes mean nothing in this session, so the characters are written as numbers.
    format!(
        "LOAD DATA LOCAL INFILE 'elver' INTO TABLE {} CHARACTER SET binary \
         FIELDS TERMINATED BY X'09' ESCAPED BY X'5C' LINES TERMINATED BY X'0A' ({}){set}",
        table.sql(),
        names.join(", ")
    )
}

fn insert(table: &Table, schema: &Schema, number: Option<&str>) -> String {
    let names = number.into_iter().chain(schema.fields.iter().map(|f| &*f.name));
    format!("INSERT INTO {} ({}) VALUES ", table.sql(), list(names))
}

/// `LOAD DATA LOCAL` cuts and skips what does not fit, and only warns. So whoever loads has to ask.
pub fn check(db: &mut Connection, done: Done, sent: u64) -> Result<()> {
    if let Some(e) = warning(db, done)? {
        return Err(e);
    }
    if done.rows != sent {
        let why = format!("{sent} rows sent, but the server took {}", done.rows);
        return Err(Error::fatal(why));
    }
    Ok(())
}

/// What the server warns of, unless it is only about how a statement is written.
pub fn warning(db: &mut Connection, done: Done) -> Result<Option<Error>> {
    if done.warnings == 0 {
        return Ok(None);
    }
    let rows = db.query("SHOW WARNINGS", &[])?;
    let all = rows.len() == usize::from(done.warnings);
    for row in rows {
        let mut row = row.into_iter().map(Option::unwrap_or_default).skip(1);
        let code: u16 = row.next().and_then(|c| c.parse().ok()).unwrap_or(0);
        // Something is deprecated, or a replica may do it in another order.
        if ![1287, 1681, 1592].contains(&code) {
            let why = without_values(code, &row.next().unwrap_or_default());
            let why = format!("the server would change a value: {why} [{code}]");
            return Ok(Some(Error::new(ErrorClass::BadData, why)));
        }
    }
    let why = "the server gave more warnings than it can show";
    Ok((!all).then(|| Error::new(ErrorClass::BadData, why)))
}

/// Sends rows into a staging table over a connection of its own.
pub struct Loader {
    db: Connection,
    form: Form,
    /// The statement, or its start.
    head: String,
    /// The longest message that the server takes.
    longest: usize,
    /// `INSERT`: the rows of the next statement. `LOAD DATA`: those of one batch.
    buffer: Vec<u8>,
    buffered: usize,
    /// Since the last commit.
    bytes: usize,
    rows: u64,
    open: bool,
    /// Rows that are in the table for certain.
    confirmed: u64,
}

impl Loader {
    pub fn new(
        mut db: Connection,
        form: Form,
        table: &Table,
        schema: &Schema,
        number: Option<&str>,
    ) -> Result<Self> {
        let head = match form {
            Form::Lines => load_data(table, schema, number),
            Form::Values => insert(table, schema, number),
        };
        let row = db.query("SELECT @@max_allowed_packet", &[])?;
        let longest = row.into_iter().flatten().flatten().next().and_then(|v| v.parse().ok());
        Ok(Self {
            db,
            form,
            head,
            longest: longest.unwrap_or(BYTES),
            buffer: vec![],
            buffered: 0,
            bytes: 0,
            rows: 0,
            open: false,
            confirmed: 0,
        })
    }

    /// `next` is the number of the first row, if they are numbered.
    pub fn write(&mut self, batch: &RecordBatch, schema: &Schema, next: Option<i64>) -> Result<()> {
        let rows = Rows::new(batch, schema, self.form);
        for i in 0..batch.num_rows() {
            let before = self.buffer.len();
            if self.form == Form::Values {
                self.buffer.push(b',');
            }
            rows.write(i, next.map(|n| n + i as i64), &mut self.buffer)?;
            let length = self.buffer.len() - before;
            if length + self.head.len() + 16 > self.longest {
                let why = format!(
                    "a row of {length} bytes is longer than max_allowed_packet, which is {} on \
                     this server",
                    self.longest
                );
                return Err(Error::new(ErrorClass::BadData, why));
            }
            self.rows += 1;
            self.buffered += 1;
            if self.form == Form::Values {
                let limit = BYTES.min(self.longest).saturating_sub(self.head.len() + 16);
                if self.buffer.len() > limit && before > 0 {
                    let row = self.buffer.split_off(before);
                    self.buffered -= 1;
                    self.send()?;
                    self.buffer = row;
                    self.buffered = 1;
                }
                if self.buffered == ROWS {
                    self.send()?;
                }
            } else if self.buffer.len() >= BYTES {
                self.send()?;
            }
        }
        if self.form == Form::Lines {
            self.send()?;
        }
        if self.bytes >= COMMIT {
            self.commit()?;
        }
        Ok(())
    }

    fn send(&mut self) -> Result<()> {
        if self.buffered == 0 {
            return Ok(());
        }
        let first = !std::mem::replace(&mut self.open, true);
        self.bytes += self.buffer.len();
        match self.form {
            Form::Lines => {
                if first {
                    self.db.start_load(&self.head)?;
                }
                self.db.load(&self.buffer)?;
            }
            Form::Values => {
                if first {
                    self.db.execute("START TRANSACTION")?;
                }
                // Every row has a comma before it.
                let done = self.db.insert(self.head.as_bytes(), &self.buffer[1..])?;
                check(&mut self.db, done, self.buffered as u64)?;
            }
        }
        self.buffer.clear();
        self.buffered = 0;
        Ok(())
    }

    fn commit(&mut self) -> Result<()> {
        self.send()?;
        if !std::mem::take(&mut self.open) {
            return Ok(());
        }
        if self.form == Form::Lines {
            let done = self.db.end_load()?;
            check(&mut self.db, done, self.rows)?;
        } else {
            self.db.execute("COMMIT")?;
        }
        self.confirmed += std::mem::take(&mut self.rows);
        self.bytes = 0;
        Ok(())
    }

    /// Returns how many rows the server has committed.
    pub fn finish(mut self) -> Result<u64> {
        self.commit()?;
        Ok(self.confirmed)
    }
}
