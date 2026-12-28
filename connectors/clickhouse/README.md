# elver-connector-clickhouse

Reads from and writes to ClickHouse over its HTTP interface (port 8123, or 8443 with
TLS — not the native port 9000). Rows travel as Arrow IPC, so types are exact.
Tested against ClickHouse 25.8 and 26.8 in CI. It needs 25.6 or newer, for
the `Time64` type; older servers are not tested.

It cannot follow changes: `read: resume` is refused, because ClickHouse keeps no
change log for a table. Read with a cursor, or in full. It also cannot commit
several tables in one step — ClickHouse has no transactions — so each target
commits on its own, with its own receipt.

```yaml
from: { clickhouse: { url: "https://loader@clickhouse.example.com:8443/shop?sslmode=verify-full", password: "${CLICKHOUSE_PASSWORD}" } }
to: { clickhouse: { url: "clickhouse://loader@db.internal/warehouse" } }
```

## Settings

For source and sink. A separate setting wins over the same part of `url`.

| Setting | Default | What it is |
|---|---|---|
| `url` | | `clickhouse://user:password@host:8123/database?sslmode=verify-full`, or `http://` / `https://`, which also say whether TLS is wanted. Several hosts are tried in order. `secure=1` in the URL asks for TLS, as other ClickHouse clients write it. |
| `host`, `port` | `localhost`, `8123` | Name or address of the HTTP interface. |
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
| `engine` | `MergeTree` | Engine of tables Elver creates. `ReplacingMergeTree` also drops duplicate sorting keys when parts merge, eventually — merge loads do not rely on it. |
| `order_by` | the load's key | Columns a new table is sorted by, as a list. Without a key or this setting, a new table has no order. |
| `lock_timeout` | 300 | Seconds to wait for another run to release a target, from 1 to 86400. |

A stream is a table or view. The sorting key of a table is reported as its key,
but ClickHouse does not make it unique, so cursor reads never assume it is.

## Source

- A MergeTree table is read as the set of parts it had when the read opened.
  Parts are immutable, so naming them is a snapshot: rows written afterwards are
  not read, and every partition and stream of a run shows one moment. If a merge,
  mutation or delete removes one of those parts while reading, the read fails and
  the runner tries again, rather than mixing two views. A busy table that merges
  constantly can therefore need a retry; that is the honest price of having no
  transactions.
- Large tables are read in parallel, split by part and by row offset within a
  part. Views and tables of other engines are read in one query each, as they are
  at that moment.
- Cursor columns may be whole numbers, decimals, dates, timestamps or text.
  Bounds are the highest value and whether nulls exist; uniqueness is never
  claimed.
- Text that is not valid UTF-8, JSON that does not parse, and timestamps or
  times finer than a microsecond are bad rows: rejected with the reason, never
  silently altered.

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

Append, replace, merge with deletes, schema changes and loads in chunks are
supported. Several tables in one commit are not, as said above. Receipts are
kept in `_etl_commits` in the database of each target, and the lock in
`_elver_locks` beside it.

ClickHouse has no transactions and no row locks, so a commit is built from
steps that are each atomic on their own:

- Rows stage in a table named `_elver_stage_…` that nobody else reads.
- Append moves the staging table's parts into the target (`MOVE PARTITION`):
  readers see the old rows or the new ones, never some of them.
- Replace builds the new table beside the target and exchanges the two
  (`EXCHANGE TABLES`). A chunked replace collects its chunks first and becomes
  visible only at the last one.
- Merge also builds the whole new table — the target's rows the load does not
  touch, plus the newest row per key, keeping columns only the target has —
  and exchanges it. That costs a copy of the table, and in return merge is
  exact and atomic, where ClickHouse mutations (`ALTER … UPDATE/DELETE`) are
  asynchronous and heavyweight, and `ReplacingMergeTree` deduplication is only
  eventual. On a very large table, prefer append with a cursor, or replace.
- Before the step that publishes, a `prepared` receipt is written; after it, a
  `committed` one. If the process dies between them, the next lock can tell
  whether the step happened — the staging table is empty, or the target carries
  the commit's token in its comment — and finishes the receipt instead of
  loading the rows twice. A prepared commit that did not happen is marked
  aborted before its staging is cleared.
- The lock is a lease: a row in `_elver_locks`, refreshed every second and dead
  after four, so it never outlives the process. The earliest live claim wins
  and others wait up to `lock_timeout`. A process paused longer than the lease
  can lose it; commits still check their staged counts and receipts before
  applying, but two writers paused and resumed in the wrong order can both
  apply. That is the honest limit of locking without transactions.
- Schema changes are applied by rebuilding the target beside itself and
  exchanging, so widening a sorting-key column works too, which `ALTER`
  refuses. Adding a column, widening and allowing nulls are supported; a
  change that would lose data is refused by the runner before anything moves.
- Only MergeTree-family tables can be targets. Views, `Distributed` and
  `Replicated…` tables are refused with the reason: their parts cannot be
  moved and exchanged atomically from here. Write to a plain MergeTree table
  on one shard instead.
- Insert deduplication tokens are not used: on a plain MergeTree table they do
  not deduplicate, as testing showed. Exactly-once comes from staging, atomic
  publication and receipts, as above.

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
1900-01-01 to 2299-12-31, which is what `Date32` and `DateTime64` hold, are
refused rather than clamped.

A new table is `MergeTree` (or the `engine` setting), sorted by the load's key
or the `order_by` setting. Replacing or merging into an existing table keeps
its engine, sorting key and partitioning. Replacing a table that does not
exist yet, or appending to one, creates it.

## Tests

```sh
ELVER_TEST_CLICKHOUSE=clickhouse://default:secret@127.0.0.1:8123 cargo test --locked
```

The server must be one tests may do anything to, as its administrator: each
test creates and drops its own database. CI runs the suite against the
`clickhouse/clickhouse-server` image versions named in `connectors/index.toml`.
