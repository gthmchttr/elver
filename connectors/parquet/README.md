# elver-connector-parquet

Reads and writes Parquet files. Any source can write them, and any destination can load them.

```yaml
from: { postgres: { url: "${PG_URL}" } }
to:   { parquet: { path: lake } }
streams: [orders]
```

## Reading

### Which files, which streams

| `path` | Streams |
| --- | --- |
| `data/orders.parquet` | `orders` |
| `data` (a folder) | each file is a stream with its name; each subfolder is one stream of all files in it, at any depth |
| `data/orders-*.parquet`, `data/**/*.parquet` | each match is a stream with its name; a matching folder is one stream |

Set `stream: orders` to load everything `path` finds as one stream of that name.

Folders are searched for `.parquet`, `.parq` and `.pq`. Names starting with a dot are ignored. Values
that only stand in folder names, like `year=2024/`, are not loaded.

### Settings

| Setting | Default | |
| --- | --- | --- |
| `path` | required | a file, a folder or a pattern |
| `stream` | | load everything as one stream with this name |
| `key` | | the columns that identify a row, needed to merge into a destination |
| `nanoseconds` | `error` | times finer than a microsecond: `error` refuses the row, `cut` drops the last digits, `text` loads all times of such columns as text |

`key` applies to all streams, or is given for each: `key: { orders: id, items: [order_id, line] }`.

### Types

The files say which types they have, so nothing is guessed and there is no `types` setting.

| Parquet | Loaded as |
| --- | --- |
| boolean | `bool` |
| whole numbers up to 64 bits | `smallint`, `int` or `bigint`, whichever holds all of them; unsigned 64 bits: `decimal(20,0)` |
| half, float, double | `real`, `real`, `double` |
| decimal | `decimal` up to 38 digits, `numeric` above |
| string, enum | `text` |
| JSON, UUID | `json`, `uuid` |
| other bytes | `binary` |
| date, time | `date`, `time` |
| timestamp | `timestamptz` if it is in UTC, or else `timestamp` |
| list, struct, map | `json` |
| interval | `text` |

- Files of a stream may have different columns, in any order. A column that a file lacks is null for
  its rows. If types differ, the wider one is used; if neither holds all values, the load fails.
- Files with times in the old `INT96` type are read to the microsecond, and finer digits are cut.
- `NaN` and infinity inside a list, struct or map reject the row, as JSON has no such numbers.

All usual compressions are read: snappy, zstd, gzip, brotli and lz4. Encrypted files are not.
If a file has checksums, they are checked.

### Speed

Row groups are read at the same time, and a large one is divided between lanes. Only the columns that
the pipeline loads are read.

### What changed since the last run

`read: resume` loads files that were not loaded before. It remembers each file by name, size and
time of change. Files may be deleted after a load. A file that was loaded and then changed is an
error, since its rows would be loaded twice: write new rows to new files.

`read: { cursor: updated_at }` keeps the rows after the last value. Row groups whose statistics show
that they have none are not read.

If a file changes while it is read, the load fails and nothing is committed.

## Writing

| `path` | Result |
| --- | --- |
| `lake` (a folder) | a folder for each stream: `lake/orders/orders-000001.parquet`, one more file for each load |
| `lake/{stream}.parquet` | one file for each stream |
| `lake/orders.parquet` | one file, for one stream |

| Setting | Default | |
| --- | --- | --- |
| `path` | required | a folder or a file |
| `compression` | `zstd` | `zstd`, `snappy`, `gzip`, `lz4` or `none`, for the columns inside the file |
| `row_group_rows` | `500000` | most rows in one row group; one also ends at 128 MB |

Types are written as Parquet has them, with `json` and `uuid` marked as such. `numeric` has no fixed
number of digits, so it is written as text; Elver reads it back as `numeric`.

- `write: append` adds a file, and needs a folder.
- `write: replace` replaces the file, or everything in the stream's folder. It refuses if someone
  else's files are in there. A folder can only be replaced on a file system that can swap two
  folders in one step (ext4, XFS, Btrfs and APFS can). On others, use `lake/{stream}.parquet`.

A load becomes visible in one step, when it is complete. A program that is reading a folder at the
moment it is replaced may find the old files gone, and should start again.

What a load needs to know about the last one is in `.elver` beside the target, such as
`lake/.elver/orders`. Do not delete it while a load runs. To start over, delete both that and the
data. If the target itself is deleted, the next load starts over on its own.

Each lane keeps the row group it is writing in memory until it is complete. Lower `row_group_rows` to
use less.

### What files cannot do

- **merge and deletes**: files have no keys, so a row cannot be found and changed.
- **commit streams together**: every stream has its own files, and a file system changes one name at
  a time.
- **append to a single file**: rows would be visible before the load is complete.

When a load adds a column, older files do not have it. Elver and DuckDB (with `union_by_name`) read
such files together; other programs may need to be told.

## Development

```sh
cargo test --locked
```
