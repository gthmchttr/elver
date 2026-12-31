# elver-connector-postgres

Reads from and writes to PostgreSQL 15 to 19, and reads changes from its write-ahead log.

```yaml
postgres: { url: "postgres://loader@db.example.com/shop?sslmode=verify-full", password: "${PGPASSWORD}" }
```

## Settings

For source and sink. A separate setting wins over the same part of `url`.

| Setting | Default | What it is |
|---|---|---|
| `url` | | `postgres://user:password@host:5432/database?sslmode=verify-full`. Several hosts are tried in order; `target_session_attrs` chooses among them. |
| `host`, `port` | `localhost`, `5432` | Name, address, or the directory of a Unix socket. |
| `user`, `password` | `postgres`, none | Passwords are never shown in errors or logs. |
| `database` | the user's name | |
| `sslmode` | `prefer` | `disable`, `prefer`, `require`, `verify-ca` or `verify-full`. Only `verify-full` is safe on a network you do not trust. |
| `sslrootcert` | those of the system | PEM file of the authority to trust. With it, `require` checks the certificate too. |
| `sslcert`, `sslkey` | | PEM files of a client certificate. |
| `connect_timeout` | 10 | Seconds to wait for one server, from 1 to 3600. |

Only the source:

| Setting | Default | What it is |
|---|---|---|
| `where` | all rows | Read only rows for which this condition is true, such as `status = 'paid'`. Functions, types and tables outside of `pg_catalog` need their schema: `public.mood`. Times without a zone are in UTC. |
| `infinite_dates`, `infinite_timestamps` | `reject` | See [Infinity](#infinity). |

Only the source, and only for reading changes:

| Setting | Default | What it is |
|---|---|---|
| `publication` | Elver makes one | A publication of your own. |
| `keep_dropped_partitions` | false | Rows of a partition that was dropped or detached stay in the destination. By default that is an error. |

Only the sink:

| Setting | Default | What it is |
|---|---|---|
| `json_type` | `json` | Type of new JSON columns. `jsonb` is faster to search, but drops spaces and duplicate keys. |
| `lock_timeout` | 300 | Seconds a statement may wait until others release the target, from 1 to 86400. |

A stream is a table or view. Without a schema, `public` is meant, whatever the `search_path`. Server settings such as time zone, date style and `search_path` make no difference.

## Source

- All streams and partitions of a run show one moment, also while others write.
- Tables are read in parallel by block ranges, partitioned tables across their partitions. Views and foreign tables are read as one partition.
- The server applies `where`, in the same parallel lanes and the same read-only transaction. Every lane looks at its whole block range.
- While a table is read, it can be written to, but not emptied, dropped or altered.
- Cursor columns may be integers, decimals, dates, timestamps, text or UUIDs. A column counts as unique only if the server guarantees it: a unique index that is partial, deferrable or on an expression does not.
- If row security would hide rows from the user, reading fails.

### Types

| Postgres | Read as |
|---|---|
| `boolean`, `smallint`, `integer`, `bigint`, `real`, `double precision` (with NaN and infinity) | the same |
| `numeric(p,s)` up to 38 digits | decimal |
| other `numeric` (with NaN and infinity), `money` | exact decimal text |
| `text`, `varchar`, `char`, `name`, enums | text |
| `bytea`, `uuid`, `date`, `time`, `timestamp` | the same |
| `timestamptz` | timestamp in UTC |
| `json`, `jsonb` | JSON |
| `oid` | 64-bit integer |
| arrays, composites | JSON, with infinity and NaN inside them as the texts `"infinity"` and `"NaN"` |
| domains | their base type |
| `interval`, `timetz`, ranges, bit strings, network, geometric, search, XML and all other types | text, exactly as Postgres writes it |

Infinite dates and timestamps, years that Elver cannot hold, NaN in a `numeric(p,s)`, the time `24:00:00`, and arrays whose indexes do not start at one have no counterpart. Such a row is a bad row: it fails the run unless you allow rejected rows.

### Infinity

`infinite_dates` and `infinite_timestamps` say what the source does with `infinity` and `-infinity`: `reject` (default) makes the row a bad row, `"null"` reads an empty value. Keeping infinity is not supported. Set them for the source, for a stream, or for columns:

```yaml
infinite_dates: { valid_to: "null", created: reject, "*": reject }
```

`"*"` is for the columns not named (default `reject`). A named column must be a date or timestamp column, matching the setting, of the stream, or for the whole source of some table. A `NOT NULL` column cannot be empty: naming it with `"null"` is an error, and a `"null"` for the source, a stream or `"*"` leaves it at `reject`. Cursor columns that hold infinity are refused either way. Infinity in arrays, composites, ranges and `interval` stays text such as `"infinity"`.

## Reading changes

`where` is refused here, as a row that an update moves out of it would stay in the destination. So is a publication that has a row filter of its own.

With `resume`, the first run copies the tables, and each later run reads what was inserted, updated and deleted since. Transactions stay whole and in order.

The server needs:

- `wal_level = logical`, which takes a restart. Managed services have a setting for it.
- A user with the `REPLICATION` attribute (`rds_replication` on Amazon RDS) and `SELECT` on the tables.
- A free place in `max_replication_slots` and in `max_wal_senders`. The first run needs two slots for a moment.
- A primary key on each table, or another replica identity that identifies rows. `REPLICA IDENTITY FULL` works too, if the table has a key.

**Use `together: true` for several tables.** Otherwise each stream has a slot of its own, and the server reads its log once for each.

### Slots and publications

A replication slot makes the server keep its log until Elver has read it. **A slot that nobody reads fills the server's disk.** Set `max_slot_wal_keep_size` on the server as a safety net: a slot that falls behind further is then given up, and Elver tells you to copy the table again.

| What | Name | Created | Removed |
|---|---|---|---|
| Publication | `elver_<tables>`, a hash of the tables | by the first run, if you name none | by you |
| Slot during the first copy | `elver_<tables>_<random>_tmp` | by the first run | by the server, when the connection ends |
| Slot until the first commit | `elver_<tables>_<random>_new` | when the copy is complete | at the first commit, or by the next first run if its run died |
| Slot | `elver_<tables>_<random>` | at the first commit | by you, or by Elver when its position is lost |

The slot moves forward only after the destination has committed. When you stop using a pipeline, or start it from the beginning, remove what it left:

```sql
SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn))
FROM pg_replication_slots WHERE starts_with(slot_name, 'elver_');

SELECT pg_drop_replication_slot('elver_...');
DROP PUBLICATION elver_...;
```

To make the publication yourself, for example because the user of Elver does not own the tables:

```sql
CREATE PUBLICATION for_elver FOR TABLE orders, customers;
```

It must publish inserts, updates, deletes and truncates, without row filters or column lists.

### When the tables must be copied again

Some changes leave no trace in the log. Elver notices them, reports the position as lost and says why:

- `TRUNCATE`.
- A new column with a default, or one that is generated. Add it without a default instead.
- A renamed column, another key, or a type change that converts values.
- A table that was dropped, renamed, or taken out of the publication for a while.
- A partition that was attached with rows in it, or dropped (see `keep_dropped_partitions`).
- A slot that is gone, or whose log is gone, and a server restored from a backup.

New nullable columns, dropped columns and new partitions are followed.

### Details

- Large values that an update did not change are not in the log. Elver takes them from the table. If a row changed several times between two runs, earlier versions that lack such a value are left out; the last one is always complete. `REPLICA IDENTITY FULL` keeps every version.
- A change of the key arrives as a delete and an insert.
- Generated columns are not in the log before version 18, and virtual ones never are. Leave them out with a list of columns.
- Changes are kept in `TMPDIR` while a run reads them. Use `max_rows` to bound that; one transaction is never split.
- Rows inserted under a savepoint into a table that is attached as a partition in the same transaction are not noticed.
- From version 16 on, a standby works too. Make the publication on the primary and name it, and turn on `hot_standby_feedback`. Reading goes on after the standby takes over.
- The first run waits for transactions that are open when it starts.
- Unlogged and foreign tables, and parents of plain inheritance, cannot be followed.

## Sink

Append, replace, merge with deletes, schema changes, loads in chunks and several tables in one commit are all supported. Rows are staged in parallel with binary `COPY` and then applied, with state and receipts, in one transaction. Receipts are kept in `_etl_commits` in each target's schema.

- One load at a time writes a target. The lock is an advisory lock in the database, so it also holds between machines and ends with the process.
- A replace keeps indexes, constraints, grants, triggers, comments, policies and views. Readers wait while a table with any of these is refilled.
- A replace is refused if a foreign key would delete or change rows of other tables. Use merge.
- A value that does not fit your own column exactly is an error, never rounded or cut.
- Tables created by Elver have no key or index. Merges into large tables are faster with an index on the key.
- An append that fails half-way leaves dead rows for autovacuum to clean up.
- Columns that Postgres fills in (defaults, identity) may be left out of a load.
- A connection pooler must be in session mode.

## Building and testing

```sh
cargo build --release --locked
ELVER_TEST_POSTGRES=postgres://postgres@127.0.0.1:5432 cargo test --locked
```

The build needs a C compiler, for the cryptography library. The tests need a server of any supported version and a superuser; each test makes its own database and removes it. One test crashes a server; it only runs if `ELVER_TEST_POSTGRES_CRASH` names another server, without a password, that may be crashed. The server needs `wal_level=logical`, `max_connections=300`, `max_wal_senders=60` and `max_replication_slots=60`. `ELVER_KILL_ROUNDS` sets how often the pipeline of the change tests is killed.
