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

Folders are searched for `.parquet`, `.parq` and `.pq`. Names starting with a dot are ignored.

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

`read: { cursor: updated_at }` keeps the rows after the last value. Row groups are not read if
their statistics or folder names show that they have none.

If a file changes while it is read, the load fails and nothing is committed.

## Writing

| `path` | Result |
| --- | --- |
| `lake` (a folder) | a folder for each stream: `lake/orders/orders-000001.parquet`, one more file for each load |
| `lake/{stream}.parquet` | one file for each stream |
| `lake/orders.parquet` | one file, for one stream |

| Setting | Default | |
| --- | --- | --- |
| `path` | this or `run` | a folder or a file; may hold `{stream}`, `{schema}`, `{table}`. Or `-` for [standard output](#standard-input-and-output) |
| `run` | | a program that gets the rows, like `[./load.sh]`, with `env` and `timeout`: see [programs](../../docs/pipeline-file.md#programs) |
| `partition_by` | | columns that get folders, see below |
| `max_file_rows`, `max_file_size` | | when to begin a new file, see below |
| `compression` | `zstd` | `zstd`, `snappy`, `gzip`, `lz4` or `none`, for the columns inside the file |
| `row_group_rows` | `500000` | most rows in one row group; one also ends at 128 MB |
| `geometry` | | the binary column that holds WKB geometries, see below |
| `crs` | | the coordinate system of `geometry`, as PROJJSON |

Types are written as Parquet has them, with `json` and `uuid` marked as such. `numeric` has no fixed
number of digits, so it is written as text; Elver reads it back as `numeric`.

- `write: append` adds a file, and needs a folder. With the settings below, it can be several.
- `write: replace` replaces the file, or everything in the stream's folder. It refuses if someone
  else's files are in there. A folder can only be replaced, or get several files at once, on a
  file system that can swap two folders in one step (ext4, XFS, Btrfs and APFS can). On others, use `lake/{stream}.parquet`.

A load becomes visible in one step, when it is complete. A program that is reading a folder at the
moment it is replaced may find the old files gone, and should start again.

### Geometries (GeoParquet)

A `binary` column of WKB geometries can say so, and the files are then
[GeoParquet](https://geoparquet.org) 1.1, which GeoPandas, DuckDB spatial and others read:

```yaml
to:
  parquet:
    path: places
    geometry: geometry
```

- The metadata names the column, the kinds of geometry in the file (`Point`, `Polygon Z`, …)
  and the box around them. Each file of a load says what is in that file.
- Every value must be a whole WKB geometry, or the load fails. Nulls are fine, and empty
  geometries have no place in the box.
- Without `crs`, coordinates are longitude and latitude (OGC:CRS84), as GeoParquet means by
  saying nothing. For another system, give its whole definition as PROJJSON, because other programs
  refuse a part of it. JSON can go into the pipeline file as it is. To print it with Python:

  ```sh
  python3 -c "import pyproj; print(pyproj.CRS('EPSG:27700').to_json())"
  ```

  It is written as given and never worked out from the coordinates.
- Values are ISO WKB, as `ST_AsBinary` gives in PostGIS. EWKB, which may name a coordinate system of
  its own, is refused.
- The metadata has no names for geometries with measures (M). If a file has any, it says that its
  types are not known.
- Reading loads geometries as they are stored: WKB as `binary`, the other encodings as `json`. What
  the file says about them, such as its coordinate system, is not passed on. To write GeoParquet
  again, set `geometry` on the destination, and `crs` if it is not longitude and latitude.

### Folders and several files

These settings are the same for all file connectors.

```yaml
to:
  parquet:
    path: "lake/{schema}/{table}"
    partition_by: [country, month(day)]
    max_file_size: 256MB
```

writes `lake/public/orders/country=IN/day_month=2026-01/public.orders-000001.parquet` and so on.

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

Each lane keeps the row group it is writing in memory until it is complete. Lower `row_group_rows` to
use less.

### What files cannot do

- **merge and deletes**: files have no keys, so a row cannot be found and changed.
- **commit streams together**: every stream has its own files, and a file system changes one name at
  a time.
- **append to a single file**: rows would be visible before the load is complete.

When a load adds a column, older files do not have it. Elver and DuckDB (with `union_by_name`) read
such files together; other programs may need to be told.

## Standard input and output

`path: "-"` reads what comes in on standard input, or writes to standard output:

```sh
cat orders.parquet | elver run load.yaml   # from: { parquet: { path: "-" } }, streams: [stdin]
elver run export.yaml | cat > orders.parquet   # to: { parquet: { path: "-" } }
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
from: { parquet: { path: "https://example.com/orders.parquet" } }
to:   { parquet: { path: s3://acme-lake/orders } }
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
