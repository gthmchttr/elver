# elver-connector-sqlite

Reads from and writes to SQLite database files. SQLite 3.55 is built in.

```yaml
sqlite: { path: app.db }
```

## Settings

| Setting | For | Required | Default | What it is |
|---|---|---|---|---|
| `path` | both | yes | | The database file. A sink creates it if it does not exist. `:memory:` and `file:` URIs are refused. |
| `busy_timeout` | both | no | 10 | Seconds to wait for another program that holds the database. After that the run fails and is retried. |
| `types` | source | no | | Types for columns whose declaration does not say what they hold, such as `{"at": "unix_millis"}`, or `{"events.at": "unix_millis"}` for the column of one table. |
| `where` | source | no | all rows | Read only rows for which this condition is true, such as `status = 'paid'`. As in SQLite, any number but 0 is true. A name in double quotes must be a column. |

A stream is a table or view. SQLite has no schemas: give the name alone (`main.name` also works). As a destination it calls `sales.orders` of another database `sales_orders`, and a table of that database's default schema just `orders`.

The journal mode of your file is never changed.

## Source

- Every partition and table of a run shows the same moment. Without a write-ahead log, other programs cannot commit until the read is over. In WAL mode they carry on, and the log cannot be truncated until the read is over.
- Tables are read in parallel by row id ranges. Views, `WITHOUT ROWID` tables, and tables whose own columns hide `rowid`, `_rowid_` and `oid` are read as one partition.
- Generated columns are read like any other.
- There is no resume: SQLite keeps no change log. Use a cursor column.

### Types

SQLite's types belong to values, not columns, so the declared type of a column decides what it is read as, and every value is checked against it.

| Declared type | Read as | Stored values accepted |
|---|---|---|
| `BOOLEAN` | boolean | 0 and 1 |
| `SMALLINT`, `INT2`, `TINYINT` | 16-bit integer | integers in range |
| `INT4`, `MEDIUMINT` | 32-bit integer | integers in range |
| `INTEGER`, `BIGINT` and other names with `INT` | 64-bit integer | integers |
| `REAL`, `DOUBLE`, `FLOAT` | 64-bit float | reals, and integers a float holds exactly |
| `FLOAT4` | 32-bit float | numbers a 32-bit float holds exactly |
| `DECIMAL(p,s)`, `NUMERIC(p,s)`, `DECIMAL_TEXT(p,s)`, p up to 38 | decimal(p,s) | integers, reals and text with at most `s` decimals |
| `DECIMAL`, `NUMERIC`, larger precision, `NUMERIC_TEXT` | exact decimal text | numbers and numeric text |
| `TEXT`, `VARCHAR`, `CHAR`, `CLOB` | text | text that is valid UTF-8 |
| `BLOB` | bytes | blobs |
| `DATE` | date | `YYYY-MM-DD` |
| `TIME` | time | `HH:MM[:SS[.ffffff]]` |
| `DATETIME`, `TIMESTAMP` | timestamp | ISO 8601 text without a zone |
| `TIMESTAMPTZ` | timestamp in UTC | ISO 8601 text; without a zone it is taken as UTC |
| `UUID`, `GUID`, `UUID_TEXT` | UUID | 36-character text or 16 bytes |
| `JSON`, `JSONB`, `JSON_TEXT` | JSON | JSON text or SQLite's binary JSON |

A value that does not fit is a bad row. It fails the run unless you allow rejected rows, and is never converted or cut.

A column with no declared type, `ANY`, or a name not listed (such as `STRING` or `INTERVAL`) takes its type from all the values it holds: integers, reals, or bytes if it holds nothing else; decimal text for reals mixed with integers too large for a float; otherwise text. This scans the column when the read is planned, over only the rows a `where` leaves. An undeclared column of a table with no rows is refused, since its type is not known; give it one with `types`.

A real is the number SQLite stored. `DECIMAL(10,2)` accepts the real 0.1, but not the result of `0.1 + 0.2`, and a long number that SQLite itself turned into a real has already lost digits. A `REAL` column holding large integers holds them only as closely as a float does.

Dates kept as numbers are not guessed. Say what they are with `types`:

`text`, `bool`, `smallint`, `int` (32 bits), `bigint`, `real` (32 bits), `double`, `decimal(12,2)`, `numeric`, `date`, `time`, `timestamp`, `timestamptz`, `uuid`, `json`, `binary`, and for times stored as numbers `unix_seconds`, `unix_millis`, `unix_micros`, `julian_day`.

The last four are read as timestamps in UTC. A Julian day is rounded to milliseconds, which is what SQLite's own functions keep.

### Cursors

Integer, decimal, date, timestamp and text columns. Text follows the column's collation; decimals and timestamps compare by value, however they are written. A cursor column that holds a value of another kind is refused.

A cursor counts as unique only if it is an integer, date, text or numeric decimal column that is the row id or has a unique index of its own, over all rows and with the column's collation. Timestamps and decimals stored as text never do, since one value can be written in two ways.

## Sink

Append, replace, merge with deletes, schema changes, loads in chunks and several tables in one commit are all supported. Receipts are kept in `_etl_commits`.

SQLite lets one connection write at a time, so a load uses one lane and one transaction. Data, state and receipts commit together and survive a power cut. Other programs cannot write during the load, and without a write-ahead log they cannot read while a large load is being written either. A second Elver run into the same file waits its turn (`<file>-elver-lock` marks this; it is left behind and is harmless). A file can be both source and destination.

Row order is not preserved. Staged rows leave free pages in the file, which SQLite reuses; run `VACUUM` to give them back.

### How values are stored

| Elver type | Declared as | Stored as |
|---|---|---|
| boolean, integers | `BOOLEAN`, `SMALLINT`, `INT4`, `INTEGER` | integer |
| floats | `FLOAT4`, `DOUBLE` | real |
| decimal | `DECIMAL_TEXT(p,s)` | text with exactly `s` decimals |
| exact decimal text | `NUMERIC_TEXT` | text |
| date, time, timestamp | `DATE`, `TIME`, `DATETIME`, `TIMESTAMPTZ` | ISO 8601 text; UTC ends in `+00:00` |
| UUID | `UUID_TEXT` | lowercase text |
| JSON, text, bytes | `JSON_TEXT`, `TEXT`, `BLOB` | the same |

Decimals are text because SQLite has no decimal type and would keep only about 15 digits as a number. SQL compares and sorts them as text: write `CAST(price AS REAL) > 10`.

What SQLite cannot hold is refused: NaN (it would become null), and dates outside the years 0000 to 9999. SQLite does not keep the sign of a negative zero in a `REAL` column.

### Your tables

- Indexes, constraints, defaults, collations, your own types and your own extra columns are kept.
- A column whose declared type would change incoming values (a `DECIMAL` or `NUMERIC` column and a number with more than 15 digits, a `STRING` column and the text `0123`) refuses them. Declare it `TEXT`.
- Nothing is skipped or replaced silently: `ON CONFLICT IGNORE` and `REPLACE` clauses are overridden with an error, and a trigger that drops appended or replaced rows, or keeps rows a replace must delete, fails the load. In a merge, a trigger with `RAISE(IGNORE)` has its say.
- A generated column cannot be loaded; leave it out of the load and the table computes it.
- Triggers fire as for any insert, update and delete. A replace deletes all rows and inserts the new ones, so delete and insert triggers both fire.
- Foreign keys are never cascaded. A load that would leave more rows pointing to nothing than before is refused.
- Views keep working after a replace.
- To widen a column the table is rebuilt from its own `CREATE TABLE` statement, keeping row ids, indexes and triggers.
- A merge matches keys as they are stored. If a date, timestamp, UUID or decimal key column holds values written another way than above, the merge is refused. So is one whose keys differ only in a way the column's collation ignores. These checks read the whole table.
- Tables created by a replace have no primary key; tables created by a merge have one.

## Building

```sh
cargo build --release --locked
cargo test --locked
```

SQLite is compiled from source, so a C compiler is needed.
