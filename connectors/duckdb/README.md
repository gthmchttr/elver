# elver-connector-duckdb

Reads from and writes to DuckDB 2.x database files.

```yaml
duckdb: { path: warehouse.db }
```

## Settings

The same for source and sink, except for `where`.

| Setting | Required | Default | What it is |
|---|---|---|---|
| `path` | yes | | The database file. A sink creates it if it does not exist. |
| `memory_limit` | no | 80% of the machine's memory | Most memory DuckDB may use, such as `4GB`. Larger work spills to disk next to the file. |
| `threads` | no | one per core | Threads DuckDB uses. |
| `where` | no | all rows | Only the source: read only rows for which this condition is true, such as `status = 'paid'`. It must give a boolean: `active <> 0`, not `active`. |
| `infinite_dates`, `infinite_timestamps` | no | `reject` | Only the source: see [Infinity](#infinity). |

A stream is a table or view. Without a schema, `main` is meant. A sink creates missing schemas and tables.

## One process per file

DuckDB lets one process write a file, or several read it. While Elver loads into a file, close other programs that have it open; while Elver reads it, nothing else can change it. A file that is busy is retried. For the same reason one file cannot be both source and destination of a run.

## Source

- The file is opened read-only, so every table and partition of a run shows the same data. A view over files outside the database reads those files as they are at that moment.
- Tables are read in parallel by row id ranges. Views, and tables with their own `rowid` column, are read as one partition.
- Cursor columns may be integers, decimals, dates, timestamps or text. A date or timestamp cursor that holds `infinity` is refused.
- There is no resume: DuckDB keeps no change log. Use a cursor column.

### Types

| DuckDB | Read as |
|---|---|
| `BOOLEAN`, `SMALLINT`, `INTEGER`, `BIGINT`, `FLOAT`, `DOUBLE` (with NaN and infinity) | the same |
| `TINYINT`, `UTINYINT` / `USMALLINT` / `UINTEGER` | 16-bit / 32-bit / 64-bit integer |
| `UBIGINT` | decimal(20,0) |
| `HUGEINT`, `UHUGEINT`, `BIGNUM` | exact decimal text |
| `DECIMAL`, `BLOB`, `UUID`, `JSON`, `DATE`, `TIME` | the same |
| `VARCHAR`, `ENUM` | text |
| `TIMESTAMP`, `TIMESTAMP_S`, `TIMESTAMP_MS` | timestamp, microseconds |
| `TIMESTAMP WITH TIME ZONE` | timestamp in UTC |
| `TIMESTAMP_NS`, nanosecond `TIMESTAMPTZ` and `TIME`, `TIME WITH TIME ZONE`, `INTERVAL`, `BIT` | text, exactly as DuckDB writes it |
| lists, arrays, structs, maps, unions | JSON text. DuckDB rounds decimals to about 17 digits in values of the type `JSON` inside them; `elver plan` names such columns |
| `GEOMETRY`, `VARIANT` and other types | refused; leave the column out or convert it in a view |

`infinity` dates and timestamps, and NaN or infinity inside JSON or nested values, exist in no other system. Such a row is a bad row: it fails the run unless you allow rejected rows. An infinite date inside a nested value, or in a `TIMESTAMP_NS`, is carried as the text `"infinity"`.

### Infinity

`infinite_dates` and `infinite_timestamps` say what the source does with `infinity` and `-infinity`: `reject` (default) makes the row a bad row, `"null"` reads an empty value. Keeping infinity is not supported. Set them for the source, for a stream, or for columns:

```yaml
infinite_dates: { valid_to: "null", created: reject, "*": reject }
```

`"*"` is for the columns not named (default `reject`). A named column must be a date or timestamp column, matching the setting, of the stream, or for the whole source of some table. A `NOT NULL` column cannot be empty: naming it with `"null"` is an error, and a `"null"` for the source, a stream or `"*"` leaves it at `reject`.

## Sink

Append, replace, merge with deletes, schema changes, loads in chunks and several tables in one commit are all supported. Rows are staged in parallel and then applied, with state and receipts, in one transaction. Receipts are kept in `_etl_commits` in each target's schema.

- Row order in a table is not preserved.
- Tables created by Elver have no primary key or index, because DuckDB cannot widen a column that has one.
- Keys, indexes, defaults, comments and your own types on an existing table are kept, as are your own extra columns.
- Views keep working after a replace.
- DuckDB cannot delete rows that a foreign key points to, so such a table cannot be replaced. Use merge.
- A column of type `TIMESTAMP_S` or `TIMESTAMP_MS` is refused as a target, as it would cut off fractions of a second.
- Exact decimal text is stored as `VARCHAR` with the column comment `elver:numeric`, which lets it be read back as numbers.
- Decimals with a negative scale, or more decimals than digits, are stored in the smallest DuckDB decimal that holds them.

## Building

```sh
cargo build --release --locked
cargo test --locked
```

DuckDB itself is not compiled. The build downloads the official static library from DuckDB's GitHub releases, checks its SHA-256 and links it into the program, so no DuckDB needs to be installed. It works on Linux and macOS, x86-64 and ARM64, and needs `curl`, `tar` and a C compiler. The download is kept in `$CARGO_HOME/elver-duckdb/`; to build offline, put the archive there yourself.
