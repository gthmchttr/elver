# elver-connector-json

Reads and writes JSON files: an object on each line (NDJSON, JSON Lines), an array of objects, or
GeoJSON features; plain, gzip or zstd.

```yaml
from: { json: { path: orders.ndjson } }
to:   { duckdb: { path: warehouse.db } }
streams: [orders]
```

## Reading

### Which files, which streams

| `path` | Streams |
| --- | --- |
| `data/orders.json` | `orders` |
| `data` (a folder) | each file is a stream with its name; each subfolder is one stream of all files in it, at any depth |
| `data/orders-*.json`, `data/**/*.json` | each match is a stream with its name; a matching folder is one stream |

Set `stream: orders` to load everything `path` finds as one stream of that name.

Folders are searched for `.ndjson`, `.jsonl`, `.json` and `.geojson`, also followed by `.gz` or `.zst`. Names
starting with a dot are ignored. Two files that would give the same stream name are an error. In the
pipeline file, a stream name containing a dot needs double quotes: `'"report.2024"'`.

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
| `format` | `auto` | `json` records (`lines` or `array` to insist), or `geojson` features; `auto` reads `.geojson` files as GeoJSON |
| `records` | | the keys that lead to the list of records, like `data.items` |
| `geometry` | `geometry` | for GeoJSON, the column the geometry goes in |
| `types` | | column types, see below |
| `sample_rows` | `10000` | rows of each stream looked at for that; `0` for all |
| `key` | | the columns that identify a row, needed to merge into a destination |

`types` and `key` apply to all streams, or are given for each:

```yaml
types: { price: "decimal(12,2)", code: text }
types: { orders: { price: "decimal(12,2)" }, items: { code: text } }
key: { orders: id, items: [order_id, line] }
```

### Records and columns

A file that starts with `[` is a list of records. Any other has one record on each line. An answer of
an API often has the list inside an object: for `{"data": {"items": [...]}}` set
`records: data.items`. Such a file may also hold several of these objects, one after another.

Each key of a record is a column. Objects and lists inside a record become one `json` column, with
their text unchanged. Files must be UTF-8. A byte order mark is skipped.

- **A missing key** is null, the same as `"key": null`. Only a column that you set to `json` tells
  them apart: there `null` is the JSON value `null`, and a missing key is null.
- **A key that is not among the first rows** has no column, so its row is rejected rather than loaded
  without it. Set its type in `types`, or `sample_rows: 0`. If the pipeline chooses the columns, other
  keys are ignored.
- **A key that is there twice** in one record rejects the row.

### Types

`text`, `bool`, `smallint`, `int`, `bigint`, `real`, `double`, `decimal(12,2)`, `numeric` (any number
of digits), `date`, `time`, `timestamp`, `timestamptz`, `uuid`, `json`, `binary` (`\x00ff`).

Without a type set, the first 10,000 rows of a stream decide, spread over its files with at least
100 of each:

| Values | Type |
| --- | --- |
| `true`, `false` | `bool` |
| whole numbers that fit 64 bits | `bigint` |
| other numbers | `double` if it holds each of them exactly as written, or else `numeric` |
| text | `date`, `timestamp` or `timestamptz` if all values are, or else `text`; never a number |
| objects, lists, different kinds, only null | `json` |

`"NaN"`, `"Infinity"` and `"-Infinity"` among numbers are numbers, as JSON has no other way to write
them.

**A later value that does not fit is never rounded, cut or turned into null.** That includes `1.0` or
`"1"` in a `bigint` column. Its row is rejected, with file, line and column in the message, but not
the value. The load fails when there are more than `max_rejected` such rows, 0 by default. Then set
the type, or `sample_rows: 0`. With `errors: true`, bad rows are saved exactly as they are in the
file.

A type that you set takes every value that it can hold: `7.0` and `"7"` are 7 in a `bigint` column,
and anything is text in a `text` column. A `double` that you set is rounded to the nearest one.

A line that is not valid JSON is a rejected row. In a list, it fails the load, as nothing after it can
be understood. So does a list that is cut short.

### GeoJSON

A `.geojson` file, or `format: geojson` on any file, is read as GeoJSON (RFC 7946). Each feature
is a row: its `properties` are the columns, as above, its `geometry` goes in a `json` column called
`geometry` (the `geometry` setting names another), and its `id`, where features have one, in a
column called `id`. A property called `geometry` or `id` would collide with those, so such a row
is rejected; rename the geometry column, or the property.

```yaml
from: { json: { path: places.geojson } }
# rows: name, geometry
#       "a",  {"type":"Point","coordinates":[1.5,-2]}
```

The geometry is the JSON object as written, not WKB: coordinates keep every digit, and foreign
members of the geometry survive. Its shape is checked — the type, how `coordinates` nest, that a
position is at least two numbers — but ring closure, winding order and longitude/latitude ranges
are not, as much real data breaks them. A feature whose geometry is not a geometry, whose
properties are not an object or null, or whose id is not text or a number is a rejected row, saved
whole with `errors: true`. Missing `geometry` or `properties` members are null and no properties;
foreign members of a feature are left out. So is a `crs`, which older files have: coordinates are
loaded as written, whatever system they are in.

A file may also hold one `Feature`, or one bare geometry (one row, only the geometry column), and
several such documents may follow each other. A FeatureCollection is read feature by feature, so
it need not fit in memory; one feature must, as a record must. `records` cannot be set with
GeoJSON, and `format: json` reads a `.geojson` file as plain records.

### Speed

A large plain file with a record on each line is read in several parts at a time. A list or a
compressed file is read from start to end, so several smaller ones are faster than a large one. A list
does not have to fit in memory, but each record must, and can have up to 128 MB.

### What changed since the last run

`read: resume` loads files that were not loaded before. It remembers each file by name, size and
time of change, and the column types. Files may be deleted after a load. A file that was loaded and
then changed is an error, since its rows would be loaded twice: write new rows to new files.

`read: { cursor: updated_at }` reads all files and keeps the rows after the last value.

If a file changes while it is read, the load fails and nothing is committed. Programs that write
files should write them under another name and rename them when they are complete.

## Writing

```yaml
to: { json: { path: out } }
```

| `path` | Result |
| --- | --- |
| `out` (a folder) | a folder for each stream: `out/orders/orders-000001.ndjson`, one more file for each load |
| `out/{stream}.json` | one file for each stream |
| `out/orders.json` | one file, for one stream |

| Setting | Default | |
| --- | --- | --- |
| `path` | this or `run` | a folder or a file; may hold `{stream}`, `{schema}`, `{table}`. Or `-` for [standard output](#standard-input-and-output) |
| `run` | | a program that gets the rows, like `[./load.sh]`, with `env` and `timeout`: see [programs](../../docs/pipeline-file.md#programs) |
| `partition_by` | | columns that get folders, see below |
| `max_file_rows`, `max_file_size` | | when to begin a new file, see below |
| `format` | `lines` | `lines`: an object on each line; `array`: one array of objects; `geojson`: a FeatureCollection |
| `geometry` | `geometry` | for GeoJSON, the column the geometry comes from |
| `compression` | from the file name | `none`, `gzip` or `zstd` |

How values are written:

| Type | JSON |
| --- | --- |
| null | `null`; in a `json` column the key is left out, as `null` is a value there |
| whole numbers, `decimal`, `numeric` | a number with all its digits; some programs round those with more than 15 |
| `real`, `double` | a number, or `"NaN"`, `"Infinity"`, `"-Infinity"` |
| `date`, `time` | `"2024-01-31"`, `"10:30:00"` |
| `timestamp`, `timestamptz` | `"2024-01-31T10:30:00"`, `"2024-01-31T10:30:00Z"` |
| `binary` | `"\\x00ff"` |
| `uuid` | text |
| `json` | the value itself, with line breaks between its parts turned into spaces |

The files can be read back to exactly the same values with the same `types`.

With `format: geojson`, each row is a feature of a FeatureCollection, in `.geojson` files. The
`geometry` column (the `geometry` setting names another) holds the geometry object as `json` or
text and is checked before it is written; null is a feature without a geometry, and so is every row
of a table without a column `geometry`. A column called `id` becomes the feature id and must be text or a number; every other
column is a property. Reading such a file back gives the same rows. It always has a geometry column,
and a `json` geometry of `null` is read as no geometry. Rejected rows are saved as `lines`.

- `write: append` adds a file, and needs a folder. With the settings below, it can be several.
- `write: replace` replaces the file, or everything in the stream's folder. It refuses if someone
  else's files are in there. A folder can only be replaced, or get several files at once, on a
  file system that can swap two folders in one step (ext4, XFS, Btrfs and APFS can). On others, use `out/{stream}.json`.

A load becomes visible in one step, when it is complete. A program that is reading a folder at the
moment it is replaced may find the old files gone, and should start again.

### Folders and several files

These settings are the same for all file connectors.

```yaml
to:
  json:
    path: "out/{schema}/{table}"
    partition_by: [country, month(day)]
    max_file_size: 256MB
```

writes `out/public/orders/country=IN/day_month=2026-01/public.orders-000001.ndjson` and so on.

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

When a load adds a column, older files do not have it. It is null for their rows.

## Standard input and output

`path: "-"` reads what comes in on standard input, or writes to standard output:

```sh
cat orders.jsonl | elver run load.yaml   # from: { json: { path: "-" } }, streams: [stdin]
elver run export.yaml | gzip > orders.jsonl.gz   # to: { json: { path: "-" } }
```

The stream is called `stdin`, or as `stream` says. All settings about what a file holds work as
usual, and gzip and zstd are recognised. `compression` says how to compress the output. What to know about both is described under
[standard input and output](../../docs/pipeline-file.md#standard-input-and-output). Mainly: nothing is
written before the load is complete, and a program that dies while it sends rows looks as if
it had finished.

## In object stores and on the web

`path` may also be `s3://bucket/folder`, `gs://bucket/folder` or `az://container/folder`, to read and to
write, with everything described here. RustFS and MinIO use
`s3://` too and are ready to use; the rest is beta. A file at an `https://` address can
be read. The answer of an API works too, if it is a single page.

```yaml
from: { json: { path: "https://example.com/orders.ndjson" } }
to:   { json: { path: s3://acme-lake/orders } }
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

`tests/speed.rs` measures how long a large file takes to read and to copy.
