# elver-connector-avro

Reads and writes Avro object container files (`.avro`). Any source can write them, and any
destination can load them. The schema travels in the header of every file.

```yaml
from: { postgres: { url: "${PG_URL}" } }
to:   { avro: { path: lake } }
streams: [orders]
```

## Reading

### Which files, which streams

| `path` | Streams |
| --- | --- |
| `data/orders.avro` | `orders` |
| `data` (a folder) | each file is a stream with its name; each subfolder is one stream of all files in it, at any depth |
| `data/orders-*.avro`, `data/**/*.avro` | each match is a stream with its name; a matching folder is one stream |

Set `stream: orders` to load everything `path` finds as one stream of that name.

Folders are searched for `.avro`, and for `.avro.gz` and `.avro.zst`. Names starting with a dot
are ignored. A file compressed as a whole with gzip or zstd is read by its content, whatever its
name. It is decompressed as it is read, but twice, and by one lane: prefer the compression inside
the file for large ones.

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

The schema in the file says which types the fields have, so nothing is guessed and there is no
`types` setting. The top level of the schema must be a record; its fields are the columns. A field
whose type is a union of `null` and one other type may be null; any other field may not, unless a
file of the stream lacks it.

| Avro | Loaded as |
| --- | --- |
| `boolean` | `bool` |
| `int`, `long` | `int`, `bigint` |
| `float`, `double` | `real`, `double` |
| `bytes`, `fixed` | `binary` |
| `string`, `enum` | `text` |
| `decimal` on `bytes` or `fixed` | `decimal` up to 38 digits, `numeric` above; a scale above the precision is not a decimal Avro allows, so such a field is `binary` |
| `big-decimal` | `numeric` |
| `date` | `date` |
| `time-millis`, `time-micros` | `time` |
| `timestamp-millis`, `timestamp-micros` | `timestamptz` |
| `local-timestamp-millis`, `local-timestamp-micros` | `timestamp` |
| `timestamp-nanos`, `local-timestamp-nanos` | as above, see `nanoseconds` |
| `uuid` | `uuid` |
| `duration` | `text`, like `P14M3DT3723.004S` |
| `null` | `text`, always null |
| a union of several types | `json`, holding the value it holds |
| `record`, `array`, `map` | `json` |

Inside `json`, records and maps are objects, arrays are lists, `bytes` and `fixed` are `\x` and hex, decimals are numbers, and dates, times, timestamps, uuids, enums and durations are text.
Recursive records are fine; a value nested deeper than 512 levels refuses the row, as does `NaN`
or infinity inside a nested value, which JSON has no numbers for.

- Files of a stream may have different columns, in any order: schemas may evolve. A column that a
  file lacks is null for its rows. If types differ, the wider one is used (`int` and `long` make
  `bigint`, a wider `decimal` holds a narrower one, `numeric` holds whole numbers and decimals);
  if neither holds all values, the load fails and says which file disagrees. Field defaults in a
  newer schema are not used: a column a file lacks is null, not the default.
- A value that does not fit its column refuses the row, with the row kept as JSON: a decimal with
  more digits than its schema allows, a time of day outside the day, a time finer than a
  microsecond with `nanoseconds: error`.
- A corrupt file fails the load and is never partly read: bad magic, a truncated block, a sync
  marker that does not match, a schema that cannot be parsed, a codec that is not known. So does
  a block of more than 256 MB, compressed or not.

Blocks may be compressed with deflate, snappy, zstandard or xz, or not at all. bzip2 is refused.

### Speed

Blocks are read and written by several lanes at the same time. Avro is a row format, so all of a
block is read and decompressed even if the pipeline loads only some columns; the others are
stepped over.

### What changed since the last run

`read: resume` loads files that were not loaded before. It remembers each file by name, size and
time of change. Files may be deleted after a load. A file that was loaded and then changed is an
error, since its rows would be loaded twice: write new rows to new files.

`read: { cursor: updated_at }` keeps the rows after the last value. Avro files keep no statistics,
so the cursor column is scanned to find its highest value, and every block is read; rows outside
the window are left out as they are read.

If a file changes while it is read, the load fails and nothing is committed.

## Writing

| `path` | Result |
| --- | --- |
| `lake` (a folder) | a folder for each stream: `lake/orders/orders-000001.avro`, one more file for each load |
| `lake/{stream}.avro` | one file for each stream |
| `lake/orders.avro` | one file, for one stream |

| Setting | Default | |
| --- | --- | --- |
| `path` | this or `run` | a folder or a file; may hold `{stream}`, `{schema}`, `{table}`. It cannot end in `.gz` or `.zst`: Avro compresses inside the file. Or `-` for [standard output](#standard-input-and-output) |
| `run` | | a program that gets the rows, like `[./load.sh]`, with `env` and `timeout`: see [programs](../../docs/pipeline-file.md#programs) |
| `partition_by` | | columns that get folders, see below |
| `max_file_rows`, `max_file_size` | | when to begin a new file, see below |
| `compression` | `snappy` | `snappy`, `zstd`, `deflate`, `xz` or `none`, for the blocks inside the file |
| `block_rows` | `100000` | most rows in one block; one also ends at 16 MB |

Every Avro library reads `deflate` and `none`, and most read `snappy`. `zstd` makes smaller files, but
DuckDB and Polars do not read them. A row larger than 256 MB is refused.

The schema written into a file is a record called `elver.row`, with one field per column. A column
that may be null is a union of `null` and its type, with `null` as the default; a column that may
not is just its type, with no default. Key columns are written like any others: Avro has no keys.

| Loaded as | Written as |
| --- | --- |
| `bool` | `boolean` |
| `smallint`, `int` | `int`; `smallint` is marked `elver.type: smallint`, as Avro has no smaller whole number |
| `bigint` | `long` |
| `real`, `double` | `float`, `double` |
| `decimal(p, s)` | `bytes` with `decimal(p, s)` |
| `numeric` | `string`, marked `elver.type: numeric` |
| `text` | `string` |
| `json` | `string`, marked `elver.type: json` |
| `binary` | `bytes` |
| `date` | `int` with `date` |
| `time` | `long` with `time-micros` |
| `timestamptz` | `long` with `timestamp-micros` |
| `timestamp` | `long` with `local-timestamp-micros` |
| `uuid` | `string` with `uuid` |

`numeric` has no fixed number of digits and `json` is text already, so both are written as
strings; other programs read them as strings, and Elver reads them back as `numeric` and `json`
from the mark. `smallint` is likewise an `int` with a mark, and Elver reads it back as `smallint`. A value that is not a number, or not JSON, fails the load rather than being
written.

Avro field names may only hold letters, digits and `_`, and may not begin with a digit. A column
name that does not fit is escaped — `order id` becomes `order_x20_id`, with a number at the end if a
column is called that already — and the original travels beside it as `elver.name`; Elver reads the original back, and other programs see the escaped name.

- `write: append` adds a file, and needs a folder. With the settings below, it can be several.
- `write: replace` replaces the file, or everything in the stream's folder. It refuses if someone
  else's files are in there. A folder can only be replaced, or get several files at once, on a
  file system that can swap two folders in one step (ext4, XFS, Btrfs and APFS can). On others, use
  `lake/{stream}.avro`.

A load becomes visible in one step, when it is complete. A program that is reading a folder at the
moment it is replaced may find the old files gone, and should start again.

### Folders and several files

These settings are the same for all file connectors.

```yaml
to:
  avro:
    path: "lake/{schema}/{table}"
    partition_by: [country, month(day)]
    max_file_size: 256MB
```

writes `lake/public/orders/country=IN/day_month=2026-01/public.orders-000001.avro` and so on.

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

Each lane keeps the block it is writing in memory until it is complete. Lower `block_rows` to
use less.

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
cat orders.avro | elver run load.yaml   # from: { avro: { path: "-" } }, streams: [stdin]
elver run export.yaml | cat > orders.avro   # to: { avro: { path: "-" } }
```

The stream is called `stdin`, or as `stream` says. All settings about what a file holds work as
usual. What to know about both is described under
[standard input and output](../../docs/pipeline-file.md#standard-input-and-output). Mainly: nothing is
written before the load is complete, and a program that dies while it sends rows looks as if
it had finished.

## In object stores and on the web

`path` may also be `s3://bucket/folder`, `gs://bucket/folder` or `az://container/folder`, to read and to
write, with everything described here. RustFS and MinIO use
`s3://` too and are ready to use; the rest is beta. A file at an `https://` address can
be read.

```yaml
from: { avro: { path: "https://example.com/orders.avro" } }
to:   { avro: { path: s3://acme-lake/orders } }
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
