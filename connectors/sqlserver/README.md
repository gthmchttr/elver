# elver-connector-sqlserver

Reads from and writes to Microsoft SQL Server, and reads its changes with Change Tracking. Tested with SQL Server 2019, 2022 and 2025 on Linux; it refuses servers older than 2017. Azure SQL speaks the same protocol, but nothing was tested there.

```yaml
sqlserver: { url: "sqlserver://loader@db.example.com/shop?sslmode=verify-full", password: "${MSSQL_PASSWORD}" }
```

## Settings

For source and sink. A separate setting wins over the same part of `url`.

| Setting | Default | What it is |
|---|---|---|
| `url` | | `sqlserver://user:password@host:1433/database?sslmode=verify-full`, or `mssql://`. Several hosts are tried in order. |
| `host`, `port` | `localhost`, `1433` | Name or address. |
| `instance` | | Name of the instance, if the server has several. Its SQL Server Browser says which port it has, on UDP port 1434. |
| `user`, `password` | `sa`, none | A login of SQL Server. Windows logins are not supported. Passwords are never shown in errors or logs. |
| `access_token` | | A token of Microsoft Entra ID, instead of user and password. |
| `database` | | Default: the one that the server opens for this user. |
| `sslmode` | `prefer` | `disable`, `prefer`, `require`, `verify-ca` or `verify-full`. Only `verify-full` is safe on a network you do not trust. |
| `sslrootcert` | those of the system | PEM file of the authority to trust. With it, `require` checks the certificate too. |
| `sslcert`, `sslkey` | | PEM files of a client certificate. |
| `connect_timeout` | 10 | Seconds to wait for one server, from 1 to 3600. |

The login is always encrypted: with `disable`, only the login is, and a server that cannot do that is refused. The certificate that SQL Server makes for itself passes with `prefer` and `require`, but not with the others.

Only the source:

| Setting | Default | What it is |
|---|---|---|
| `where` | all rows | Read only rows for which this condition is true, such as `status = 'paid'`. Double quotes are for names. |
| `types` | | Read columns as other types: `{ level: int, created: timestamptz, spent: text }`. Any column can be read as `text`, a whole number as a wider one, text as `json`, and a `datetime2` that is in UTC as `timestamptz`. |
| `consistency` | `snapshot` | How all rows are from one moment, see below: `snapshot`, `lock` or `none`. |
| `read_only` | false | Ask an availability group for a copy that may only be read. |

Only the sink:

| Setting | Default | What it is |
|---|---|---|
| `lock_timeout` | 300 | Seconds to wait until others release the target, from 1 to 86400. |

A stream is a table or view; without a schema, it is in `dbo`.

## Source

All streams and partitions of a run show one moment, also while others write. The database must allow that:

```sql
ALTER DATABASE shop SET ALLOW_SNAPSHOT_ISOLATION ON;
```

Without it, a load stops and says so. There are two other ways, for whoever cannot change the database:

- `consistency: lock` keeps others from writing to the tables until they are read.
- `consistency: none` does not care. Rows may be missing or be there twice.

Details:

- To start several connections at the same moment, Elver keeps others from writing to the tables for some milliseconds. If a long transaction is in the way, it says so and reads everything over one connection.
- Large tables are read in parallel, by ranges of the first column of an index. Views and heaps are read as one partition.
- While a table is read, it can be written to. If it is altered or emptied meanwhile, the load fails and can be tried again.
- Cursor columns may be whole numbers, decimals, dates, times with a date, or text, which is compared by its code points whatever its collation is.
- Columns with a mask are refused unless the user may see the values (`GRANT UNMASK`), and so are columns of Always Encrypted.

### Types

| SQL Server | Read as |
|---|---|
| `bit` | boolean |
| `tinyint`, `smallint`, `int`, `bigint` | 16, 16, 32 and 64 bits |
| `decimal`, `numeric` | the same |
| `money`, `smallmoney` | `decimal(19,4)`, `decimal(10,4)` |
| `real`, `float`, `date` | the same |
| `time` | the same, in microseconds |
| `datetime2`, `datetime`, `smalldatetime` | timestamp without a zone; `datetime` with the milliseconds that the server shows |
| `datetimeoffset` | timestamp in UTC |
| `char`, `varchar`, `nchar`, `nvarchar`, `text`, `ntext`, `xml` | text; as JSON if a check of the column says `ISJSON` |
| `json` | JSON |
| `binary`, `varbinary`, `image`, `rowversion` | binary |
| `uniqueidentifier` | UUID |
| `geometry`, `geography` | binary, as WKB; the reference system is not part of it |
| `hierarchyid`, `sql_variant`, `vector` and all other types | text |

**The seventh digit after the second is cut** where a `time`, `datetime2` or `datetimeoffset` has one, as Elver counts in microseconds. `elver plan` names those columns. Read them as `text` to keep it.

Text that is not valid UTF-16, such as half a pair, is a bad row.

## Reading changes

With `read: resume`, the first run copies the tables, and each later run reads which rows were inserted, updated and deleted since. This uses Change Tracking, which all editions have:

```sql
ALTER DATABASE shop SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 7 DAYS, AUTO_CLEANUP = ON);
ALTER TABLE dbo.orders ENABLE CHANGE_TRACKING;
GRANT VIEW CHANGE TRACKING ON dbo.orders TO loader;
```

`elver check` and `elver plan` say which of these are missing before anything is loaded.

- **Each table needs a primary key.** Views and tables in memory cannot be tracked.
- **The server only remembers which rows changed,** not every value they had. Several changes of a row between two loads arrive as one, with the row as it is now. For the same reason, a history (`write: append`) lacks what was in between.
- **A history begins with the first copy.** Each row has `_elver_deleted` and `_elver_seq`, and the one with the highest `_elver_seq` is the newest of its key. A deleted row has only its key. So the target must be a new table, or one that was a history from the start.
- If `columns` are chosen, the primary key must be among them.
- **Load more often than the server forgets.** After `CHANGE_RETENTION`, the position is lost and everything must be read again.
- `where` is refused here, as a row that an update moves out of it would stay in the destination.
- Use `together: true` for tables that belong together. Then each commit holds whole transactions.
- `consistency: none` is refused; `lock` works.

### When the tables must be copied again

Some changes leave no trace in what the server remembers. Elver notices them, reports the position as lost and says why:

- `TRUNCATE TABLE`, and a table that was dropped, renamed or made again, or whose tracking was off for a while.
- A column that was added and has values in rows that did not change, was renamed, or got a type that may have changed its values. Wider types are followed, such as `int` to `bigint` or a longer `varchar`.
- A database that was restored from a backup, or another one in its place.
- Changes that the server has forgotten.

New columns that are empty, dropped columns and indexes are followed. A commit that the server had not written to the disk yet (`DELAYED_DURABILITY`) is written before Elver counts it as read.

## Sink

Append, replace, merge with deletes, schema changes, loads in chunks and several tables in one commit are all supported. Rows, state and receipt become visible in one transaction. Receipts are kept in `_etl_commits` in the schema of the target.

- One load at a time writes a target. The lock is one of `sp_getapplock`, so it also holds between machines and ends with the connection.
- Rows are staged in tables whose names begin with `_elver_stage_`, next to the target. A dead run leaves them there, and the next one removes them. Texts go through `tempdb` first, as that costs the server less.
- **A replace gives the table all its new rows in one step** if nothing would be lost: no indexes, keys, triggers, defaults, checks, grants, descriptions, compression or change tracking, and the same columns. Otherwise the table is emptied and filled in the same transaction, which is slower. To swap, the server waits for everybody who reads the table, and keeps new readers waiting for a moment. A reader sees all old rows or all new ones.
- With `READ_COMMITTED_SNAPSHOT`, others can read the old rows until the commit. Without it, they wait.
- A replace is refused if a foreign key would delete or change rows of other tables. Use merge.
- A value that does not fit your own column exactly is an error, never rounded, cut or replaced by a question mark.
- Columns that the server fills in (`IDENTITY`, defaults) may be left out of a load, or be part of it. Computed columns, `rowversion`, `geometry`, `geography` and encrypted columns cannot be written.
- A commit waits for the disk also where the database has `DELAYED_DURABILITY = FORCED`.
- If a column has to change its type and your index, default or check is on it, the server refuses, and nothing is loaded.
- There is no NaN and no infinity, and years are from 1 to 9999.

**The server takes some keys for the same that are not:** it ignores spaces at the end and, by the collation of the column, case and accents. A merge fails if two rows of a load, or one of the load and one of the target, are such a pair, instead of letting chance decide.

### New tables

| Elver | Column |
|---|---|
| boolean | `bit` |
| 16, 32 and 64 bits | `smallint`, `int`, `bigint` |
| decimal | `decimal(p,s)` |
| exact decimal text | `varchar(max)` |
| 32 and 64-bit floats | `real`, `float` |
| text, JSON | `nvarchar(max)`; `nvarchar(n)` in a key |
| binary | `varbinary(max)`; `varbinary(n)` in a key |
| date, time | `date`, `time(7)` |
| timestamp, timestamp in UTC | `datetime2(6)`, `datetimeoffset(7)` |
| UUID | `uniqueidentifier` |

- Columns with JSON and exact decimal text get the extended property `elver_type`, so that they are read as that again.
- An index takes 1700 bytes. So a text in a key may have at most 850 characters, and fewer if the key has several columns. Texts in a key have the collation `Latin1_General_100_BIN2`, which tells all apart but those that differ in spaces at the end.

### Rights

```sql
GRANT CREATE TABLE TO loader;
GRANT SELECT, INSERT, UPDATE, DELETE, ALTER ON SCHEMA::dbo TO loader;
```

These are enough for every way of writing. With `CONTROL` on the table and `GRANT SELECT ON sys.sql_expression_dependencies TO loader` as well, `replace` can give a table all its new rows in one step if nothing else belongs to it, which is faster than emptying and filling it.

## Not supported

Windows logins (Kerberos, NTLM), TDS 8.0 (`Encrypt=Strict`), and Change Data Capture, which needs a job on the server and more rights than Change Tracking.

## Building and testing

```sh
cargo build --release --locked
ELVER_TEST_SQLSERVER='sqlserver://sa:Secret!123@127.0.0.1:1433' cargo test --locked
```

The build needs a C compiler, for the cryptography library. The tests need a server and its administrator; each test makes its own database and removes it. [connectors/index.toml](../index.toml) says how CI starts one.

`ELVER_KILL_ROUNDS` sets how often each way to load, and the reading of changes, is hit by a kill. With `ELVER_KILL_SERVER`, the name of a Docker container, it is the server that is killed. `ELVER_DAMAGE_ROUNDS` sets how many answers of the server are damaged.
