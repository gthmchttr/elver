# elver-connector-clickhouse

Reads from and writes to ClickHouse over its HTTP interface: port 8123, or 8443 with TLS, not the native port 9000. Tested with ClickHouse 26.8 and 26.12.

```yaml
clickhouse: { url: "https://loader@clickhouse.example.com/shop?sslmode=verify-full", password: "${CLICKHOUSE_PASSWORD}" }
```

ClickHouse keeps no change log for a table, so `read: resume` is refused: read with a cursor or in full. It has no transactions either, so each target commits on its own.

## Settings

For source and sink. A separate setting wins over the same part of `url`.

| Setting | Default | What it is |
|---|---|---|
| `url` | | `clickhouse://user:password@host:8123/database?sslmode=verify-full`, or `http://` / `https://`, which also say whether TLS is wanted. Several hosts are tried in order. `secure=1` in the URL asks for TLS, as other ClickHouse clients write it. |
| `host`, `port` | `localhost`, `8123` | Name or address of the HTTP interface. Where TLS is a must, by `https://` or `sslmode`, the port is `8443` by default. |
| `user`, `password` | `default`, none | Passwords are never shown in errors or logs. |
| `database` | `default` | The database streams live in, unless a stream names its own. A source without it reads every database except ClickHouse's own. |
| `sslmode` | `prefer` | `disable`, `prefer`, `require`, `verify-ca` or `verify-full`. Only `verify-full` is safe on a network you do not trust. With `prefer`, a port that speaks plain HTTP is used as it is. |
| `sslrootcert` | those of the system | PEM file of the authority to trust. With it, `require` checks the certificate too. |
| `sslcert`, `sslkey` | | PEM files of a client certificate. |
| `connect_timeout` | 10 | Seconds to wait for one server, from 1 to 3600. |
| `timeout` | no limit | Seconds one query may run before ClickHouse stops it. |

Only the source:

| Setting | Default | What it is |
|---|---|---|
| `where` | all rows | Read only rows for which this condition is true, such as `status = 'paid'`, in ClickHouse SQL. Times are read in UTC. |

Only the sink:

| Setting | Default | What it is |
|---|---|---|
| `engine` | `MergeTree` | Engine of tables that Elver creates, or `ReplacingMergeTree`, which in the end keeps only the last row for each sorting key. It then needs a key or `order_by`. |
| `order_by` | the load's key | Columns a new table is sorted by, as a list. Without a key or this setting, a new table has no order. |
| `lock_timeout` | 300 | Seconds to wait for another run to release a target, from 1 to 86400. |

A stream is a table or view. Settings of the server or the user, such as limits that cut results short, make no difference.

## Source

- A table of the MergeTree family is read as the parts it had when the run opened. Parts never change, so all partitions and streams show one moment, and rows that are written later are not read. If ClickHouse merges such a part away while it is read, the read fails and the runner tries again. A table that merges all the time can need several tries.
- Large tables are read in parallel, by parts and by ranges of rows in a part.
- `ReplacingMergeTree`, `CollapsingMergeTree`, `SummingMergeTree` and the other engines that combine rows are read with `FINAL`, so that you get what counts and not what is left to merge. This is one query for each table, which sees one moment. A view or a `Distributed` table on top of such a table is read as it answers, without `FINAL`.
- Views and tables of other engines are read with one query, as they are at that moment.
- Only the sorting key of a `ReplacingMergeTree` is reported as a key. ClickHouse allows equal rows in all others, so name the `key` in the pipeline file if you want to merge.
- An answer counts only if it is complete. One that was cut off is an error.
- Cursor columns may be whole numbers, decimals, dates, timestamps or text.
- Text that is not valid UTF-8, JSON that does not parse, and times finer than a microsecond are bad rows.

A user who may only read needs `readonly = 2`, because Elver sets its own query settings, which `readonly = 1` forbids. It also needs `GRANT SELECT ON system.parts`.

A user who writes needs `SELECT, INSERT, CREATE TABLE, DROP TABLE, ALTER TABLE` on the database, and `SELECT` on `system.parts` and `system.processes`.

### Types read

| ClickHouse | Read as |
|---|---|
| `Bool` | boolean |
| `Int8`, `UInt8`, `Int16` | 16-bit integer |
| `UInt16`, `Int32` | 32-bit integer |
| `UInt32`, `Int64` | 64-bit integer |
| `UInt64` | `decimal(20,0)` |
| `Int128`, `Int256`, `UInt128`, `UInt256` | exact decimal text |
| `Float32`, `BFloat16` | 32-bit float |
| `Float64` | 64-bit float |
| `Decimal` up to 38 digits | the same |
| wider `Decimal` | exact decimal text |
| `String`, `Enum`, `IPv4`, `IPv6` | text |
| `FixedString` | binary, padding kept |
| `Date`, `Date32` | date |
| `DateTime`, `DateTime64` without a zone | timestamp without a zone |
| `DateTime('zone')`, `DateTime64(p, 'zone')` | timestamp in UTC |
| `Time`, `Time64` | time |
| `UUID` | UUID |
| `Array`, `Map`, `Tuple`, `Nested`, `JSON`, `Dynamic`, `Variant`, geo types | JSON |
| `Nullable(T)`, `LowCardinality(T)` | as `T`, nullable or not |
| `AggregateFunction`, `SimpleAggregateFunction` | refused: read them through a view that applies `finalizeAggregation` or a `-Merge` function |

A `String` column whose comment is `elver:binary`, `elver:json` or
`elver:numeric` reads as binary, JSON or exact decimal text. That is how the
sink stores those types, because ClickHouse's own `JSON` type holds only
objects and a plain `String` reads as text.

## Sink

Rows are staged in tables named `_elver_stage_…` next to the target, and counted. Then the receipt is written to `_etl_commits` as `prepared`, with a plan of what is left to do:

- **Append** moves the partitions of the staging table into the target. Each partition is one step, so a reader can see some partitions of a load before the others.
- **Replace** gives the staging table the name of the target, in one step. A replace in chunks collects them first, and changes the target with the last one.
- **Merge** builds the whole new table, from the rows that the load does not touch and the newest one for each key of the load, and exchanges it with the target in one step. It needs time and space for a copy of the table. If the target had several rows for a key of the load, one is left. Columns that only the target has keep their values.

If a load dies in between, the next one that locks the target finishes the plan before it does anything else, also if it is another pipeline. What was already done shows in the staging table and in a mark in the comment of the target. If someone deletes a staging table that is still needed, Elver stops and says so: it never takes a missing table for a finished load.

The target keeps everything it has: engine, keys, partitions, indexes, projections, codecs, TTL, constraints, settings and comments. New columns, wider types and nulls are added with `ALTER`. To widen a column of a key, the table is built anew.

The lock is a lease in `_elver_locks`, renewed every second. It ends five seconds after its holder died, whose queries are then stopped. For that, the user needs `SELECT` on `system.processes`.

### What is refused

- Targets that are views, `Distributed`, `Replicated…`, `Shared…` or not of the MergeTree family, and databases with another engine than `Atomic`. ClickHouse Cloud has only `Shared…` tables, so it cannot be a target.
- Merge into `SummingMergeTree`, `CollapsingMergeTree` and other engines where one key has many rows that count together. Append works.
- Loading into columns of the types `Array`, `Map`, `Tuple`, `JSON` and other nested ones, and into columns that ClickHouse computes. A target may have them if the load does not.
- Values that a column cannot hold exactly, such as -1 for `UInt32`, or half a second for `DateTime`.
- Changing the type of a column of a key in a way that ClickHouse does not take.

### Limits

- Materialized views on a target do not see rows that Elver loads, because they never go through an `INSERT` into it.
- Do not write to a table by other means while Elver merges into it or replaces it. Merge notices rows that were added until shortly before it publishes, and starts again. Rows written in that last moment are lost.
- If the server itself dies while it moves a partition, both tables can have the same part. The next load sees that and drops the copy, unless the server has merged that part and forgotten it, which it does about eight minutes after the merge. So run the pipeline again soon after a crash of the server.
- `TTL` rules and `ReplacingMergeTree` can drop rows while they are staged. For such tables, the count that the server gives for each insert is checked.

### Types written

| Elver | Written as |
|---|---|
| boolean | `Bool` |
| 16/32/64-bit integer | `Int16` / `Int32` / `Int64` |
| 32/64-bit float | `Float32` / `Float64` |
| `decimal(p,s)` | `Decimal(p, s)` |
| exact decimal text | `String` with the comment `elver:numeric` |
| text | `String` |
| binary | `String` with the comment `elver:binary` |
| date | `Date32` |
| time | `Time64(6)` |
| timestamp without a zone | `DateTime64(6)`, read and written in UTC |
| timestamp in UTC | `DateTime64(6, 'UTC')` |
| UUID | `UUID` |
| JSON | `String` with the comment `elver:json` |

Nullable columns become `Nullable(…)`. Dates and timestamps outside
1900-01-01 to 2299-12-31, which is what `Date32` and `DateTime64` hold, are refused.

A new table is sorted by the key of the load or by `order_by`.

## Building and testing

```sh
cargo build --release --locked
ELVER_TEST_CLICKHOUSE=clickhouse://default:secret@127.0.0.1:8123 cargo test --locked
```

The tests need a server that may be used for anything, and its administrator, who must be allowed to create users. Each test makes its own database and removes it.
