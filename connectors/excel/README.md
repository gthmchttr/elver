# elver-connector-excel

Reads and writes Excel and OpenDocument spreadsheets: `.xlsx`, `.xlsm`, `.xlsb`, `.xls` and
`.ods` are read, `.xlsx` and `.ods` are written. A workbook may also be gzip or zstd
compressed (`.xlsx.gz`) when reading.

```yaml
from: { excel: { path: orders.xlsx } }
to:   { duckdb: { path: warehouse.db } }
streams: [orders]
```

## Reading

### Which files, which streams, which sheet

A workbook file is a stream part, exactly as a CSV file is, and one sheet of it is the table:

| `path` | Streams |
| --- | --- |
| `data/orders.xlsx` | `orders` |
| `data` (a folder) | each workbook is a stream with its name; each subfolder is one stream of all workbooks in it, at any depth |
| `data/orders-*.xlsx`, `data/**/*.xlsx` | each match is a stream with its name; a matching folder is one stream |

Set `stream: orders` to load everything `path` finds as one stream of that name.

Folders are searched for `.xlsx`, `.xlsm`, `.xlsb`, `.xls` and `.ods`, also followed by `.gz`
or `.zst`. Names starting with a dot are ignored. Two files that would give the same stream
name are an error.

**`sheet`** says which sheet of each workbook is the table. Without it, the first visible
worksheet is read. A hidden sheet can be named and is read; a chart sheet cannot, and naming
one is an error that lists the worksheets. To load two sheets of one workbook, make them two
streams, each with its own `path` and `sheet`:

```yaml
from: { excel: { path: book.xlsx } }
to:   { duckdb: { path: warehouse.db } }
streams:
  - orders:
      from: { sheet: orders }
  - items:
      from: { sheet: items }
```

Workbooks of one stream may differ in their columns. Columns are matched by name, and one
that a workbook lacks is null for its rows.

Folders like `country=IN` do not make streams of their own. Their files belong to the folder
above, and `country` is a column. Its type is worked out like any other, and
`partitions: false` turns this off. With `read: { cursor: day }` and folders like
`day=2026-01-31`, `day` is the cursor.

### Settings

| Setting | Default | |
| --- | --- | --- |
| `path` | this or `run` | a file, a folder or a pattern, or `-` for [standard input](#standard-input-and-output) |
| `run` | | a program whose output is read, like `[./export.sh]`, with `env` and `timeout`: see [programs](../../docs/pipeline-file.md#programs) |
| `stream` | | load everything as one stream with this name |
| `partitions` | `true` | folders like `country=IN` are a column `country`, see above |
| `sheet` | first visible sheet | which sheet of each workbook is the table |
| `header` | `true` | the first row holds the column names |
| `columns` | `column1`, `column2`, ... | names for sheets without a header |
| `skip_rows` | `0` | rows to leave out at the top of the sheet, above the header |
| `formulas` | `cached` | `cached`: the value Excel last calculated; `text`: the formula itself |
| `error_cells` | `reject` | what a cell like `#DIV/0!` becomes: a bad row, `null`, or its `text` |
| `types` | | column types, see below |
| `infer_types` | `true` | work out the types that are not set; if `false` they are text |
| `sample_rows` | `10000` | rows of each stream looked at for that; `0` for all |
| `key` | | the columns that identify a row, needed to merge into a destination |

`types` and `key` apply to all streams, or are given for each:

```yaml
types: { price: "decimal(12,2)", code: text }
types: { orders: { price: "decimal(12,2)" }, items: { code: text } }
key: { orders: id, items: [order_id, line] }
```

### The table in a sheet

The table goes from the first row and column of the sheet with something in them to the last.
So a table that starts at `C3` is found there, and blank rows inside it are rows of nulls.
Blank rows and columns after the last value are not part of it, whatever formatting or size
the sheet declares there. `skip_rows` counts from the top of the table, above the header, for
titles and the like.

A sheet cannot say by its cells that a table ends in blank rows. When Elver writes rows or,
without a header, columns that are all null at an edge, it records the area of its table in a
hidden name, `_elver_table`, and reads it back from there. If the table is edited in another
program, the name is only ever used to add blank rows and columns, never to leave values out.

- The header row names the columns. An empty header cell is `column1`, `column2`, and so on.
  A number, date or true/false header cell is its plain text, so a year is a column called
  `2024`. Two columns with the same name are an error that says how to name them yourself.
  The table is as wide as the header or the widest row with something in it, whichever is
  wider; a row wider than the header gets `columnN` names for the rest.
- With `header: false`, every row is data. `columns` names them; a row with something in a
  cell past the last named column is a bad row.
- An empty sheet has no columns and is passed over in a folder, as an empty CSV file is. A
  sheet with only a header has columns and no rows.
- A missing or blank cell is null. Empty text is a cell that holds `""`, and is not null.
- Merged cells hold their value in the top-left cell only; the rest are null. Nothing is
  filled in, because the file does not say the value belongs to those rows.
- Hidden rows and columns are read like any others.
- Text like `_x0041_` in `.xlsx` is the character with that code, as Excel reads it.
- A password-protected workbook is refused with a message saying so. Remove the password
  and load that.

### Formulas and errors

A formula cell loads as the value Excel last calculated and saved with it. A formula that
was never calculated — written by a program that does not calculate, and saved with no
result — is a bad row that says to open and save the file in Excel or LibreOffice, or to set
`formulas: text`, which loads the formula itself as text, like `=SUM(A1:A2)`. A formula whose
saved result is 0 cannot be told from one that calculated to 0, and loads as 0.

An error cell like `#DIV/0!` or `#N/A` is a bad row by default, so it is counted, reported
with its file, row and column, and saved with `errors: true`. `error_cells: null` loads it
as null and `error_cells: text` as its text, for sheets where errors are expected.

### Dates, times and durations

A date or time cell is a serial number with a format that says so. Both date systems are
read: 1900 (serial 1 is 1900-01-01) and 1904 (serial 0 is 1904-01-01), as the workbook
declares. The 1900 system counts a 29 February 1900 that never was; a cell holding it is a
bad row, because no date can say it. A cell before the first date Excel holds, which Excel
shows as `####`, is a bad row too.

What a cell is comes from its format and value: a whole serial is a `date`, a serial below 1
is a `time`, anything else a `timestamp` without a zone, because Excel has no zones. A
duration format like `[h]:mm:ss` is a `time` from 00:00 to 24:00. A column with a longer or
negative duration is `text`, like `49:30:00`. A number with no date or time format is a
number, even if it is meant as a time. In `.ods` files dates, times and durations are read
from the values OpenDocument stores.

A serial is a double, which is good to about a microsecond for dates of today. A whole
millisecond that is as near as that, or as near as the digits the file was written with, is
read as that millisecond. LibreOffice writes only 15 digits, of numbers too: `1/3` saved by
it is `0.333333333333333`.

In `.xls` and `.xlsb` files of the 1904 system, a cell with serial 0 is read as the time
`00:00:00`: the reader cannot tell it from 1904-01-01.

### Types

`text`, `bool`, `smallint`, `int`, `bigint`, `real`, `double`, `decimal(12,2)`, `numeric`
(any number of digits), `date`, `time`, `timestamp`, `timestamptz`, `uuid`, `json`, `binary`
(`\x00ff`).

Without a type set, the first 10,000 rows of a stream decide, spread over its files with at
least 100 of each, from what the cells are:

- true/false cells: `bool`
- numbers that are all whole and fit: `bigint`; other numbers: `double`. Numbers with text
  `NaN`, `Infinity` or `-Infinity` beside them: `double`
- dates: `date`; dates and timestamps together: `timestamp`; times and durations: `time`
- text: as in CSV, only if a value of that type says exactly the same as the text, so `007`,
  `1E5`, versions like `1.10` and `01/02/2024` stay text
- a column that mixes kinds, like numbers and words: `text`, with numbers as their plain
  text (`42`, `1.5`)

Set `decimal` for amounts of money: a number cell is a double, and `19.99` in a
`decimal(12,2)` column loads exactly, while a computed `21.989000000000002` is a bad row
rather than being rounded to `21.99`.

With a type set, cells are converted to it: text is read as in CSV, a whole number cell fits
`int` or `bigint` only if it is whole and in range, a number fits `decimal` only if its
digits fit, a date fits `timestamp` at midnight, and a serial number fits `date`, `time` or
`timestamp` as the serial it is. A timestamp with a zone takes a date or time cell as UTC,
since the cell has no zone of its own.

**A later value that does not fit is never rounded, cut or turned into null.** Its row is
rejected, with file, row and column in the message, but not the value. The load fails when
there are more than `max_rejected` such rows, 0 by default. Then set the type, or
`sample_rows: 0`. With `errors: true`, bad rows are saved as a JSON object of their cells,
and `saved` reads them back.

### Size and speed

A workbook is one piece of work however many lanes there are, so several smaller workbooks
are faster than one large one. Its bytes are held in memory, with the texts that its cells
share; the sheet is read row by row, twice: once to find the table and guess types, and once
for the rows. So memory does not grow with the number of rows of an `.xlsx` or `.ods` file.

These limits keep a small file from filling memory. A file that passes one is refused:

- a workbook of more than 1 GB, after `.gz` or `.zst` is unpacked
- shared texts, styles and the like that unpack to more than 2 GB
- a text of more than 16 MB, or a row with more than 64 MB of text
- an `.xls` with more than 32 million cells, as that format is read all at once
- a table of more than 100 million cells of which less than 1 in 100 holds something: a value
  far from the rest

With `formulas: text`, the formulas of an `.xlsx` or `.xlsb` sheet are held in memory too.

### What changed since the last run

`read: resume` loads files that were not loaded before. It remembers each file by name, size
and time of change, and the column types. Files may be deleted after a load. A file that was
loaded and then changed is an error, since its rows would be loaded twice: write new rows to
new files.

`read: { cursor: updated_at }` reads all files and keeps the rows after the last value.

If a file changes while it is read, the load fails and nothing is committed. Programs that
write files should write them under another name and rename them when they are complete.

## Writing

```yaml
to: { excel: { path: out } }
```

| `path` | Result |
| --- | --- |
| `out` (a folder) | a folder for each stream: `out/orders/orders-000001.xlsx`, one more file for each load |
| `out/{stream}.xlsx` | one file for each stream |
| `out/orders.xlsx` | one file, for one stream |
| `out/orders.ods` | one OpenDocument file, for one stream |

`.xlsx` is written unless `format: ods` is set or the path ends in `.ods`; for a folder,
`format: ods` makes the files in it `.ods`. A `format` that disagrees with the ending of a
single file is refused. The older Excel formats are not written: they cannot hold what a
load may contain — `.xls` stops at 65,536 rows and 256 columns. A path ending in `.gz` or
`.zst` is refused, as a workbook is already compressed.

| Setting | Default | |
| --- | --- | --- |
| `path` | this or `run` | a folder or a file; may hold `{stream}`, `{schema}`, `{table}`. Or `-` for [standard output](#standard-input-and-output) |
| `run` | | a program that gets the rows, like `[./load.sh]`, with `env` and `timeout`: see [programs](../../docs/pipeline-file.md#programs) |
| `format` | from the path, else `xlsx` | `xlsx` or `ods` |
| `sheet` | `Sheet1` | name of the sheet to write |
| `header` | `true` | write the column names first |
| `partition_by` | | columns that get folders, see below |
| `max_file_rows`, `max_file_size` | | when to begin a new file, see below |

The sheet name must be one a sheet allows: at most 31 characters, none of `[ ] : * ? / \`, no
spaces at either end, not `History`. One that is not is refused with the reason, rather than
changed. With a header, the first row is frozen so it stays in sight in `.xlsx`; in `.ods`
it is not frozen.

The files can be read back to exactly the same values with the same `types` and settings.
Values are written as the format holds them — numbers, true/false, decimals as numbers with
their places shown, dates, times and timestamps as serials with formats in `.xlsx` and as
ISO dates and durations in `.ods` — except what a cell cannot hold exactly, which is written
as the text that reads back to it:

- a `bigint` too large for a double, a `decimal` or `numeric` whose digits a double would
  change, `NaN` and the infinities, in either format: a number cell is a double in both
- in `.xlsx`, a date before 1900 or after 9999, and a timestamp whose microsecond a serial
  cannot hold; in `.ods` those are date and time cells, from year 0000 to 9999, and only a
  date or timestamp outside those years is text
- a `timestamptz` as its UTC wall time, since a sheet has no zones; read back with
  `types: { at: timestamptz }` to get the same value
- `binary` as `\x` hex, `uuid` dashed, `json` as its text

Without `types`, those read back as text, which is what they look like in the sheet. Empty
text is a cell that holds `""` in either format, and is not null. Text with control
characters other than tab and the line endings is written to `.xlsx` as Excel spells it, and
refused for `.ods`, whose XML has no spelling for it.

A sheet holds 1,048,576 rows (the header is one of them), 16,384 columns, and 32,767
characters in a cell, in either format: OpenDocument itself allows more, but Excel and
LibreOffice both stop there. A folder target begins a new workbook at the row limit by itself, as
with `max_file_rows`. A single file that would pass it, a stream wider than a sheet, or a
value longer than a cell is refused with the reason, never cut. `max_file_size` is about
right, as a workbook is measured from its cells before it is compressed. Lanes write one
after another, so rows need not be in the order of the source.

- `write: append` adds a file, and needs a folder. With the settings below, it can be several.
- `write: replace` replaces the file, or everything in the stream's folder. It refuses if someone
  else's files are in there. A folder can only be replaced, or get several files at once, on a
  file system that can swap two folders in one step (ext4, XFS, Btrfs and APFS can). On others, use
  `out/{stream}.xlsx`.

A load becomes visible in one step, when it is complete. A program that is reading a folder
at the moment it is replaced may find the old files gone, and should start again.

### Folders and several files

These settings are the same for all file connectors.

```yaml
to:
  excel:
    path: "out/{schema}/{table}"
    partition_by: [country, month(day)]
    max_file_size: 256MB
```

writes `out/public/orders/country=IN/day_month=2026-01/public.orders-000001.xlsx` and so on.

**`path`** may hold `{stream}` (`public.orders`), `{schema}` (`public`) and `{table}` (`orders`).
Without any, a folder gets one more for each stream.

**`partition_by`** is a column or a list of them:

| | Folder | Columns |
| --- | --- | --- |
| `country` | `country=IN` | anything but `real`, `double`, `json` and `binary` |
| `year(day)` | `day_year=2026` | `date`, `timestamp`, `timestamptz` (in UTC) |
| `month(day)` | `day_month=2026-01` | the same |
| `day(at)` | `at_day=2026-01-31` | the same |
| `hour(at)` | `at_hour=2026-01-31 10` | `timestamp`, `timestamptz` (in UTC) |

- A column like `country` is in the folder name and not in the files. With `month(day)`, `day` stays
  in the files.
- Null is `__HIVE_DEFAULT_PARTITION__`, and characters that mean something in a path are written like
  `%2F`. DuckDB, Spark and others read such folders.
- Choose columns with few values: each has at least one file for each load. With more than
  32, rows are collected in memory first, up to 256 MB, so that folders get few files and not many
  small ones.
- Most Macs take `country=IN` and `country=in` for the same folder. A load with both is refused there.
- To add rows with another `partition_by`, use `write: replace` or another path.

**`max_file_rows`** is exact. **`max_file_size`** is about right, as rows are measured once they are
written: `500KB`, `256MB`, `1GB`. Whichever is reached first begins a new file. All files of a load
appear in one step.

### The hidden folder

What a load needs to know about the last one is in `.elver` beside the target, such as
`out/.elver/orders`. Do not delete it while a load runs. To start over, delete both that and the
data. If the target itself is deleted, the next load starts over on its own.

Rows are compressed as they come, and the compressed workbook is held in memory until it is
complete. A load divided over several workbooks holds one workbook at a time. The files are
about a sixth larger than Excel would make them, which saves more than half of the time.

### What files cannot do

- **merge and deletes**: files have no keys, so a row cannot be found and changed.
- **commit streams together**: every stream has its own files, and a file system changes one name at
  a time.
- **append to a single file**: rows would be visible before the load is complete.

When a load adds a column, older files do not have it. Read by name, it is null for their rows. With
`header: false` the new column comes last.

## Standard input and output

`path: "-"` reads a workbook that comes in on standard input, or writes one to standard output:

```sh
cat orders.xlsx | elver run load.yaml   # from: { excel: { path: "-" } }, streams: [stdin]
elver run export.yaml | cat > orders.xlsx   # to: { excel: { path: "-" } }
```

The stream is called `stdin`, or as `stream` says. All settings about what a file holds work as
usual, but only one sheet can be read. What to know about both is described under
[standard input and output](../../docs/pipeline-file.md#standard-input-and-output). Mainly: nothing is
written before the load is complete, and a program that dies while it sends the file looks as if
it had finished.

## In object stores and on the web

`path` may also be `s3://bucket/folder`, `gs://bucket/folder` or `az://container/folder`, to read and to
write, with everything described here. RustFS and MinIO use `s3://` too and are ready to use; the rest is beta. A file at an `https://` address can
be read.

```yaml
from: { excel: { path: "https://example.com/orders.xlsx" } }
to:   { excel: { path: s3://acme-lake/orders } }
storage:
  s3://acme-lake: { region: eu-central-1 }
```

Keys, servers and what is different there are described under
[`storage`](../../docs/pipeline-file.md#storage-files-in-object-stores-and-on-the-web). Mainly: the files of
a load do not appear in one step for other programs if there are several. In a folder, a workbook that
replaces the only one there gets a new name, as a load there may fill more than one.

## Development

```sh
cargo test --locked
python3 ../../tools/cloud_service.py start rustfs   # prints what to set, for tests/cloud.rs
```

`.xlsx` and `.ods` are read by the connector itself, so that memory depends neither on how
far apart cells are nor on what a zip unpacks to; `.xls`, `.xlsb` and the formulas of
`.xlsx` are read with [calamine](https://github.com/tafia/calamine) (MIT). Writing is done
here, because the writing libraries drop empty text cells, and empty text is not null. The
tests write with `rust_xlsxwriter` and read with calamine, so the connector never grades
itself. There is no writer for `.xlsb` among them, so reading it is not tested with a file.
