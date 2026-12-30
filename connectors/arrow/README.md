# elver-connector-arrow

Reads and writes Arrow IPC files: the format other programs write with pyarrow, Polars and
DuckDB, also called Feather V2. Any source can write them, and any destination can load them.

```yaml
from: { postgres: { url: "${PG_URL}" } }
to:   { arrow: { path: lake } }
streams: [orders]
```

There are two forms of Arrow IPC. The **file** form has a footer that says where each batch is,
so it can be read in parts. The **stream** form has no footer and is what programs send each
other. Both are read, whichever a file turns out to be; `format` chooses which is written.

## Reading

### Which files, which streams

| `path` | Streams |
| --- | --- |
| `data/orders.arrow` | `orders` |
| `data` (a folder) | each file is a stream with its name; each subfolder is one stream of all files in it, at any depth |
| `data/orders-*.arrow`, `data/**/*.arrow` | each match is a stream with its name; a matching folder is one stream |

Set `stream: orders` to load everything `path` finds as one stream of that name.

Folders are searched for `.arrow`, `.ipc` and `.feather`. Names starting with a dot are ignored.
The ending does not decide the form: a stream in a `.arrow` file and a file with a footer in a
`.ipc` file are both read, and the two forms may be mixed in one stream.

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
| `key` | | the columns that identify a row, needed to merge into a destination |
| `nanoseconds` | `error` | times finer than a microsecond: `error` refuses the row, `cut` drops the last digits, `text` loads all times of such columns as text |

`key` applies to all streams, or is given for each: `key: { orders: id, items: [order_id, line] }`.

### Types

The files say which types they have, so nothing is guessed and there is no `types` setting.

| Arrow | Loaded as |
| --- | --- |
| boolean | `bool` |
| whole numbers up to 64 bits | `smallint`, `int` or `bigint`, whichever holds all of them; unsigned 64 bits: `decimal(20,0)` |
| half, float, double | `real`, `real`, `double` |
| decimal | `decimal` up to 38 digits, `numeric` above |
| string, large string, string view | `text` |
| JSON, UUID | `json`, `uuid` |
| other bytes, large and fixed-size | `binary` |
| date, time | `date`, `time` |
| timestamp | `timestamptz` if it has a time zone, or else `timestamp`; the instant is kept, shown in UTC |
| dictionary-encoded, run-end encoded | the type of its values |
| list, struct, map | `json` |
| interval, duration, null | `text` |

- Files of a stream may have different columns, in any order. A column that a file lacks is null for
  its rows. If types differ, the wider one is used; if neither holds all values, the load fails.
- A type that is none of these, such as a union, refuses the file and names the column.
- A date in milliseconds that has a time of day rejects its row.
- `NaN` and infinity inside a list, struct or map reject the row, as JSON has no such numbers.
- A value that the loaded type cannot hold, such as a time finer than a microsecond or a
  timestamp too far from 1970, rejects its row rather than being changed quietly.
- Metadata on the schema and its columns is read where it says what a column is, as with JSON and
  UUID above, and otherwise left alone. It is not carried into files that are written.
- A stream whose schema changes part-way through is refused: split it where it changes. A
  dictionary that is replaced part-way is applied to the batches after it, as it should be.
- A file compressed as a whole, `.arrow.gz` or `.arrow.zst`, is refused. Arrow compresses the
  batches inside the file instead, and every form of that is read.

### Speed

Batches are read at the same time, in both forms. Only the columns that the pipeline loads are
decoded. A batch is not divided between lanes, as it is encoded as one, so files of many batches
parallelise better than one file with a single batch: `batch_rows` on writing controls that.

### What changed since the last run

`read: resume` loads files that were not loaded before. It remembers each file by name, size and
time of change. Files may be deleted after a load. A file that was loaded and then changed is an
error, since its rows would be loaded twice: write new rows to new files.

`read: { cursor: updated_at }` keeps the rows after the last value. A file says nothing about the
values in its batches, so the highest value is found by reading that one column.

If a file changes while it is read, the load fails and nothing is committed.

## Writing

| `path` | Result |
| --- | --- |
| `lake` (a folder) | a folder for each stream: `lake/orders/orders-000001.arrow`, one more file for each load |
| `lake/{stream}.arrow` | one file for each stream |
| `lake/orders.arrow` | one file, for one stream |

| Setting | Default | |
| --- | --- | --- |
| `path` | this or `run` | a folder or a file; may hold `{stream}`, `{schema}`, `{table}`. Or `-` for [standard output](#standard-input-and-output) |
| `run` | | a program that gets the rows, like `[./load.sh]`, with `env` and `timeout`: see [programs](../../docs/pipeline-file.md#programs) |
| `format` | `file` | `file` has a footer and can be read in parts; `stream` is what programs send each other, and its files in a folder end in `.ipc` |
| `compression` | `lz4` | `lz4`, `zstd` or `none`, for the batches inside the file |
| `batch_rows` | `65536` | most rows in one batch |
| `partition_by` | | columns that get folders, see below |
| `max_file_rows`, `max_file_size` | | when to begin a new file, see below |

Types are written as Arrow has them, with `json` and `uuid` marked as such. `numeric` has no fixed
number of digits, so it is written as text; Elver reads it back as `numeric`. Columns are not
dictionary-encoded.

- `write: append` adds a file, and needs a folder. With the settings below, it can be several.
- `write: replace` replaces the file, or everything in the stream's folder. It refuses if someone
  else's files are in there. A folder can only be replaced, or get several files at once, on a
  file system that can swap two folders in one step (ext4, XFS, Btrfs and APFS can). On others, use
  `lake/{stream}.arrow`.

A load becomes visible in one step, when it is complete. A program that is reading a folder at the
moment it is replaced may find the old files gone, and should start again.

### Folders and several files

These settings are the same for all file connectors.

```yaml
to:
  arrow:
    path: "lake/{schema}/{table}"
    partition_by: [country, month(day)]
    max_file_size: 256MB
```

writes `lake/public/orders/country=IN/day_month=2026-01/public.orders-000001.arrow` and so on.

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
`lake/.elver/orders`. Do not delete it while a load runs. To start over, delete both that and the
data. If the target itself is deleted, the next load starts over on its own.

### What files cannot do

- **merge and deletes**: files have no keys, so a row cannot be found and changed.
- **commit streams together**: every stream has its own files, and a file system changes one name at
  a time.
- **append to a single file**: rows would be visible before the load is complete.

When a load adds a column, older files do not have it. Elver reads such files together; other
programs may need to be told.

## Standard input and output

`path: "-"` reads what comes in on standard input, or writes to standard output:

```sh
cat orders.arrow | elver run load.yaml   # from: { arrow: { path: "-" } }, streams: [stdin]
elver run export.yaml | cat > orders.arrow   # to: { arrow: { path: "-" } }
```

The stream is called `stdin`, or as `stream` says. All settings about what a file holds work as
usual. What to know about both is described under
[standard input and output](../../docs/pipeline-file.md#standard-input-and-output). Mainly: nothing is
written before the load is complete, and a program that dies while it sends rows looks as if
it had finished.

## In object stores and on the web

`path` may also be `s3://bucket/folder`, `gs://bucket/folder` or `az://container/folder`, to read and to
write, with everything described here. RustFS and MinIO use `s3://` too and are ready to use; the rest is beta. A file at an `https://` address can
be read. A large one needs a server that gives parts of it, as batches are read where they sit.

```yaml
from: { arrow: { path: "https://example.com/orders.arrow" } }
to:   { arrow: { path: s3://acme-lake/orders } }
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
