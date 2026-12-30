# elver-connector-csv

Reads and writes CSV files: plain, gzip or zstd.

```yaml
from: { csv: { path: orders.csv } }
to:   { duckdb: { path: warehouse.db } }
streams: [orders]
```

## Reading

### Which files, which streams

| `path` | Streams |
| --- | --- |
| `data/orders.csv` | `orders` |
| `data` (a folder) | each file is a stream with its name; each subfolder is one stream of all files in it, at any depth |
| `data/orders-*.csv`, `data/**/*.csv` | each match is a stream with its name; a matching folder is one stream |

Set `stream: orders` to load everything `path` finds as one stream of that name.

Folders are searched for `.csv`, `.tsv` and `.txt`, also followed by `.gz` or `.zst`. Names starting
with a dot are ignored. Two files that would give the same stream name are an error. In the pipeline
file, a stream name containing a dot needs double quotes: `'"report.2024"'`.

Files of one stream may differ in their columns. Columns are matched by name, and one that a file
lacks is null for its rows.

Folders like `country=IN` do not make streams of their own. Their files belong to the folder above, and
`country` is a column. Its type is worked out like any other, and `partitions: false` turns this off.
With `read: { cursor: day }` and folders like `day=2026-01-31`, `day` is the cursor.

### Settings

| Setting | Default | |
| --- | --- | --- |
| `path` | this or `run` | a file, a folder or a pattern, or `-` for [standard input](#standard-input-and-output) |
| `run` | | a program whose output is read, like `[./export.sh]`, with `env` and `timeout`: see [programs](../../docs/pipeline-file.md#programs) |
| `stream` | | load everything as one stream with this name |
| `partitions` | `true` | folders like `country=IN` are a column `country`, see above |
| `delimiter` | `,` (tab for `.tsv`) | one character; `\t` is a tab |
| `quote` | `"` | one character; empty if quotes have no meaning |
| `header` | `true` | the first row holds the column names |
| `columns` | `column1`, `column2`, ... | names for files without a header |
| `skip_rows` | `0` | lines to leave out at the top of each file |
| `null` | empty | what stands for null: a text or a list, like `["", "NULL"]` |
| `quoted_null` | `false` | treat it as null inside quotes too |
| `short_rows` | `reject` | rows that end too early: `reject` makes them bad rows, `null` fills the rest with null |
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

Files must be UTF-8. A byte order mark is skipped. Lines end in LF or CRLF, and a quoted field may
contain delimiters, line breaks and doubled quotes. An empty field is null; an empty field in quotes
(`""`) is empty text.

### Types

`text`, `bool`, `smallint`, `int`, `bigint`, `real`, `double`, `decimal(12,2)`, `numeric` (any number
of digits), `date`, `time`, `timestamp`, `timestamptz`, `uuid`, `json`, `binary` (`\x00ff`).

Without a type set, the first 10,000 rows of a stream decide, spread over its files with at least
100 of each. Only `bool` (`true`, `false`), `bigint`, `double`, `date` (`2024-01-31`), `timestamp` and
`timestamptz` are inferred, and only if a value of that type says exactly the same as the text. All
else is text: leading zeros (`007`), numbers with more digits than fit, codes like `1E5`, versions
like `1.10`, dates like `01/02/2024`, and columns that mix kinds. Set `decimal` for amounts of money.

**A later value that does not fit is never rounded, cut or turned into null.** Its row is rejected,
with file, line and column in the message, but not the value. The load fails when there are more
than `max_rejected` such rows, 0 by default. Then set the type, or `sample_rows: 0`. With
`errors: true`, bad rows are saved exactly as they are in the file, together with its header.

Text after a closing quote makes a bad row as well. It may take several lines, up to where the row
would end by the rules of CSV, and the message names all of them.

A quote that is never closed always fails the load, as everything after it would be lost.

### Speed

A large plain file is read in several parts at a time, cut only where a row certainly begins. A
compressed file is read from start to end, so several smaller ones are faster than a large one.

### What changed since the last run

`read: resume` loads files that were not loaded before. It remembers each file by name, size and
time of change, and the column types. Files may be deleted after a load. A file that was loaded and
then changed is an error, since its rows would be loaded twice: write new rows to new files.

`read: { cursor: updated_at }` reads all files and keeps the rows after the last value.

If a file changes while it is read, the load fails and nothing is committed. Programs that write
files should write them under another name and rename them when they are complete.

## Writing

```yaml
to: { csv: { path: out } }
```

| `path` | Result |
| --- | --- |
| `out` (a folder) | a folder for each stream: `out/orders/orders-000001.csv`, one more file for each load |
| `out/{stream}.csv` | one file for each stream |
| `out/orders.csv` | one file, for one stream |

| Setting | Default | |
| --- | --- | --- |
| `path` | this or `run` | a folder or a file; may hold `{stream}`, `{schema}`, `{table}`. Or `-` for [standard output](#standard-input-and-output) |
| `run` | | a program that gets the rows, like `[./load.sh]`, with `env` and `timeout`: see [programs](../../docs/pipeline-file.md#programs) |
| `partition_by` | | columns that get folders, see below |
| `max_file_rows`, `max_file_size` | | when to begin a new file, see below |
| `delimiter` | `,` (tab for `.tsv`) | one character; `\t` is a tab |
| `quote` | `"` | one character |
| `header` | `true` | write the column names first |
| `null` | empty | what to write for null |
| `compression` | from the file name | `none`, `gzip` or `zstd` |

The files can be read back to exactly the same values with the same `types` and settings.

- `write: append` adds a file, and needs a folder. With the settings below, it can be several.
- `write: replace` replaces the file, or everything in the stream's folder. It refuses if someone
  else's files are in there. A folder can only be replaced, or get several files at once, on a
  file system that can swap two folders in one step (ext4, XFS, Btrfs and APFS can). On others, use `out/{stream}.csv`.

A load becomes visible in one step, when it is complete. A program that is reading a folder at the
moment it is replaced may find the old files gone, and should start again.

### Folders and several files

These settings are the same for all file connectors.

```yaml
to:
  csv:
    path: "out/{schema}/{table}"
    partition_by: [country, month(day)]
    max_file_size: 256MB
```

writes `out/public/orders/country=IN/day_month=2026-01/public.orders-000001.csv` and so on.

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

### What files cannot do

- **merge and deletes**: files have no keys, so a row cannot be found and changed.
- **commit streams together**: every stream has its own files, and a file system changes one name at
  a time.
- **append to a single file**: rows would be visible before the load is complete.

When a load adds a column, older files do not have it. Read by name, it is null for their rows. With
`header: false` the new column comes last.

## Standard input and output

`path: "-"` reads what comes in on standard input, or writes to standard output:

```sh
cat orders.csv | elver run load.yaml   # from: { csv: { path: "-" } }, streams: [stdin]
elver run export.yaml | gzip > orders.csv.gz   # to: { csv: { path: "-" } }
```

The stream is called `stdin`, or as `stream` says. All settings about what a file holds work as
usual, and gzip and zstd are recognised. The delimiter is a comma unless you set it, and
`compression` says how to compress the output. What to know about both is described under
[standard input and output](../../docs/pipeline-file.md#standard-input-and-output). Mainly: nothing is
written before the load is complete, and a program that dies while it sends rows looks as if
it had finished.

## In object stores and on the web

`path` may also be `s3://bucket/folder`, `gs://bucket/folder` or `az://container/folder`, to read and to
write, with everything described here. RustFS and MinIO use
`s3://` too and are ready to use; the rest is beta. A file at an `https://` address can
be read. A published Google Sheet works too.

```yaml
from: { csv: { path: "https://example.com/orders.csv" } }
to:   { csv: { path: s3://acme-lake/orders } }
storage:
  s3://acme-lake: { region: eu-central-1 }
```

Keys, servers and what is different there are described under
[`storage`](../../docs/pipeline-file.md#storage-files-in-object-stores-and-on-the-web). Mainly: the files of
a load do not appear in one step for other programs if there are several.

## Development

```sh
cargo test --locked
python3 ../../tools/cloud_service.py start rustfs   # prints what to set, for tests/cloud.rs
```

`tests/speed.rs` measures how long a large file takes to read.
