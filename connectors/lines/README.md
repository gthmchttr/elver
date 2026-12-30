# elver-connector-lines

Reads and writes files with one row on each line: fixed-width files and logfmt; plain, gzip or
zstd.

```yaml
from:
  lines:
    path: ledger.fwf
    columns: [id: 8, _: 1, name: 20, total: 12]
to: { parquet: { path: out } }
streams: [ledger]
```

```yaml
from: { lines: { path: "logs/app-*.log", format: logfmt, stream: app } }
to:   { duckdb: { path: warehouse.db } }
streams: [app]
```

## Format

`format` is `fixed` or `logfmt`. Without it, the name in `path` must end in `.fwf` or `.logfmt`,
also followed by `.gz` or `.zst`. A folder, or a pattern like `logs/*`, needs `format`, unless it
ends so: endings like `.log` and `.txt` do not say what is in a file. All streams of one side have
the same format.

| `format` | Folders are searched for |
| --- | --- |
| `fixed` | `.fwf`, `.txt`, `.dat` |
| `logfmt` | `.logfmt`, `.log`, `.txt` |

Each may be followed by `.gz` or `.zst`. Files must be UTF-8. A byte order mark is skipped. Lines
end in LF or CRLF, and the last one needs no end. A line can have up to 128 MB.

## Fixed-width files

```
id      name                total
00000001 Ann                       12.50
00000002 Zoë                        3.00
```

```yaml
from:
  lines:
    path: ledger.fwf
    header: true
    columns: [id: 8, _: 1, name: 20, total: 12]
```

**`columns`** lists the names and their widths, in the order they have on the line. `_: 1` leaves a
gap of one character, which is not loaded and may hold anything. **Widths are characters**, not
bytes: `Zoë` is three wide. A character is a Unicode code point, so an accent written as a
character of its own counts, and a wide character like `中` counts once.

- Spaces and tabs around a value are left out. `trim: false` keeps those of text columns; numbers
  and dates are read without them all the same.
- A value that is one of `null` is null. That is the empty text by default: a blank column.
- A line that ends where a column ends, or in a gap, has null in the columns after that.
- A line that **ends inside a column** is a bad row, as it may have been cut off.
  `short_rows: keep` takes what is there.
- **Text after the last column** makes a bad row. `long_rows: ignore` leaves it out. More gaps at
  the end of `columns` also allow that much.
- A line that is not UTF-8 is a bad row.
- Empty lines are skipped. A line of blanks is a row.
- With `header: true` the first line is left out. Its words are not compared with `columns`.

## logfmt

```
time=2026-01-31T10:30:00Z level=info msg="order \"A-7\" paid" total=12.50 retry
```

```yaml
from: { lines: { path: app.logfmt } }
```

Each key is a column. Pairs are separated by spaces or tabs.

- `key=value`: a value without quotes ends at the next space or tab, and may hold `=` and `"`.
- `key="..."`: a quoted value has the escapes of JSON: `\"`, `\\`, `\/`, `\n`, `\r`, `\t`, `\b`,
  `\f` and `\u00e9`.
- `key` without `=` is `true`.
- `"a key"=value`: a key with spaces or other such characters is quoted, with the same escapes. Not
  every program that reads logfmt knows this.
- **Null** is a key that is not there, and a value without quotes that is one of `null`: by default
  `key=`. `key=""` is the empty text.
- **A key that is not among the first rows** has no column, so its row is rejected rather than
  loaded without it. Set its type in `types`, or `sample_rows: 0`. If the pipeline chooses the
  columns, other keys are ignored.
- **A key that is there twice** rejects the row. With `duplicate_keys: last` the last one counts.
- Empty lines, and lines of blanks only, are skipped.

A column that is null in all the first rows, and whose key is never written there, is only known if
`types` names it.

## Reading

| `path` | Streams |
| --- | --- |
| `data/orders.fwf` | `orders` |
| `data` (a folder) | each file is a stream with its name; each subfolder is one stream of all files in it, at any depth |
| `data/orders-*.fwf`, `data/**/*.log` | each match is a stream with its name; a matching folder is one stream |

Set `stream: orders` to load everything `path` finds as one stream of that name. Names starting
with a dot are ignored. Two files that would give the same stream name are an error.

Folders like `country=IN` do not make streams of their own. Their files belong to the folder above,
and `country` is a column. `partitions: false` turns this off.

| Setting | Default | |
| --- | --- | --- |
| `path` | this or `run` | a file, a folder or a pattern, or `-` for standard input |
| `run` | | a program whose output is read, like `[./export.sh]`, with `env` and `timeout`: see [programs](../../docs/pipeline-file.md#programs) |
| `format` | from the name | `fixed` or `logfmt` |
| `columns` | required for `fixed` | the names and widths in characters |
| `header` | `false` | for `fixed`: leave out the first line |
| `skip_rows` | `0` | lines to leave out at the top of each file, before a header |
| `trim` | `true` | for `fixed`: leave out spaces and tabs around text |
| `null` | `""` | what stands for null: a text, or a list like `["", "-"]` |
| `short_rows` | `reject` | for `fixed`: `keep` takes a line that ends inside a column |
| `long_rows` | `reject` | for `fixed`: `ignore` leaves out text after the last column |
| `duplicate_keys` | `reject` | for `logfmt`: `last` takes the last of a key that is there twice |
| `stream` | | load everything as one stream with this name |
| `partitions` | `true` | folders like `country=IN` are a column `country` |
| `types` | | column types, see below |
| `infer_types` | `true` | work out the types that are not set; if `false` they are text |
| `sample_rows` | `10000` | rows of each stream looked at for that; `0` for all |
| `key` | | the columns that identify a row, needed to merge into a destination |

### Types

As for [CSV](../csv/README.md#types): `text`, `bool`, `smallint`, `int`, `bigint`, `real`,
`double`, `decimal(12,2)`, `numeric`, `date`, `time`, `timestamp`, `timestamptz`, `uuid`, `json`,
`binary`. Without a type set, the first 10,000 rows of a stream decide, and never so that a value
says something else: `007` stays text.

```yaml
types: { total: "decimal(12,2)", code: text }
types: { orders: { total: "decimal(12,2)" }, items: { code: text } }
```

**A later value that does not fit is never rounded, cut or turned into null.** Its row is rejected,
with file, line and column in the message, but not the value. The load fails when there are more
than `max_rejected` such rows, 0 by default. With `errors: true`, bad rows are saved as they are.

`read: resume`, `read: { cursor: updated_at }` and reading large files in several parts work as for
the other file connectors. A compressed file is read from start to end.

## Writing

```yaml
to: { lines: { path: out, format: logfmt } }
to: { lines: { path: out, format: fixed, columns: [id: 8, _: 1, name: 20], header: true } }
```

| Setting | Default | |
| --- | --- | --- |
| `path` | this or `run` | a folder or a file; may hold `{stream}`, `{schema}`, `{table}`. Or `-` for standard output |
| `run` | | a program that gets the rows, like `[./load.sh]`, with `env` and `timeout`: see [programs](../../docs/pipeline-file.md#programs) |
| `format` | from the name | `fixed` or `logfmt` |
| `columns` | from the types | for `fixed`: the names and widths, and gaps |
| `header` | `false` | for `fixed`: write the column names first |
| `null` | `""` | for `fixed`: what to write for null; by default blanks |
| `partition_by` | | columns that get folders |
| `max_file_rows`, `max_file_size` | | when to begin a new file |
| `compression` | from the file name | `none`, `gzip` or `zstd` |

New files in a folder end in `.fwf` or `.logfmt`.

**Nothing is written that would read back as something else.** A value that cannot be written fails
the load.

### Fixed-width

Numbers are aligned to the right, everything else to the left. With `columns`, they must name
exactly the columns that are written, in any order. Without, the widths come from the types, one
after another without gaps: `bool` 5, `smallint` 6, `int` 11, `bigint` 20, `real` 17, `double` 25,
`decimal` as its digits need, `date` 14, `time` 15, `timestamp` 29, `timestamptz` 30, `uuid` 36,
and wider if `header` is set and the name is longer. `text`, `json`, `binary` and `numeric` have no
widest value, so such a table needs `columns`.

The load fails for:

- a value wider than its column; it is never cut,
- a value that begins or ends with a space or tab, or holds a line break,
- a value that is the same as `null`, such as the empty text when null is blanks,
- a text in the first column that begins with a byte order mark.

A row whose values are all null is a line of blanks, which is read as a row.

### logfmt

A value is quoted if it is empty or holds a space, a control character, `"` or `=`. Null leaves the
key out. A row with nothing but null is written as its first key with `=`.

Bad rows of either format are saved as logfmt files.

### Folders, several files and what cannot be done

`path`, `partition_by`, `max_file_rows`, `max_file_size`, `write: append` and `write: replace`, the
hidden folder `.elver`, standard input and output, object stores and `https://` addresses work
[as for JSON](../json/README.md#folders-and-several-files). Files cannot merge or delete rows.

## Development

```sh
cargo test --locked
python3 ../../tools/cloud_service.py start rustfs   # prints what to set, for tests/cloud.rs
```

`tests/speed.rs` measures how long a large file takes to read and to copy.
