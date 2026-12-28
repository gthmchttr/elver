# elver-connector-mysql

Reads from and writes to MySQL and MariaDB, and reads their changes from the binary log. Tested with MySQL 8.4 and 9.7, and MariaDB 10.11, 11.4, 11.8 and 12.3; it refuses servers older than MySQL 8.0 and MariaDB 10.11.

```yaml
mysql: { url: "mysql://loader@db.example.com/shop?sslmode=verify-full", password: "${MYSQL_PASSWORD}" }
```

## Settings

For source and sink. A separate setting wins over the same part of `url`.

| Setting | Default | What it is |
|---|---|---|
| `url` | | `mysql://user:password@host:3306/database?sslmode=verify-full`, or `mariadb://`. Several hosts are tried in order. |
| `host`, `port` | `localhost`, `3306` | Name, address, or the path of a Unix socket. `localhost` means TCP. |
| `user`, `password` | `root`, none | Passwords are never shown in errors or logs. |
| `database` | | What other systems call the schema. A source without it reads all databases of the server, except its own. |
| `sslmode` | `prefer` | `disable`, `prefer`, `require`, `verify-ca` or `verify-full`. Only `verify-full` is safe on a network you do not trust. |
| `sslrootcert` | those of the system | PEM file of the authority to trust. With it, `require` checks the certificate too. |
| `sslcert`, `sslkey` | | PEM files of a client certificate. |
| `connect_timeout` | 10 | Seconds to wait for one server, from 1 to 3600. |
| `allow_public_key_retrieval` | false | Without TLS, encrypt the password with a key that the server names. See [Logging in](#logging-in). |

Only the source:

| Setting | Default | What it is |
|---|---|---|
| `where` | all rows | Read only rows for which this condition is true, such as `status = 'paid'`. Double quotes are for names, a backslash is a character like any other, and times are in UTC. |
| `types` | | Read columns as other types: `{ level: smallint, created: timestamptz, spent: text }`. Any column can be read as `text`, a whole number as a wider one, a `TINYINT` as `bool`, and a `DATETIME` that is in UTC as `timestamptz`. |
| `zero_dates` | `reject` | What `0000-00-00` and other dates without a month or day are: a bad row, or null with `as_null`. |

Only the sink:

| Setting | Default | What it is |
|---|---|---|
| `bulk` | `auto` | `load_data` is the fastest way and needs `local_infile = ON` on the server. `insert` always works. `auto` takes what the server allows, and says so if that is `insert`. |
| `json_type` | `json` | Type of new JSON columns. In MySQL, `json` sorts keys, drops repeated ones and rounds long numbers; `longtext` keeps every byte. |
| `lock_timeout` | 300 | Seconds to wait until others release the target, from 1 to 86400. |

A stream is a table or view. The settings of the server, such as its SQL mode and time zone, make no difference.

### Logging in

Users may have `caching_sha2_password`, `mysql_native_password`, `ed25519` or `parsec`. `mysql_clear_password`, which PAM and cloud providers use, sends the password as it is, so it needs `sslmode: verify-ca` or `verify-full`, or a socket.

With `caching_sha2_password`, the server wants the whole password from a user that it has not seen since it started. Elver sends it only through TLS or a socket. On a network where nobody can change traffic, `allow_public_key_retrieval: true` is the way without TLS.

## Source

- All streams and partitions of a run show one moment, also while others write. For that, Elver locks the tables for a moment when it starts, which needs the privilege `LOCK TABLES`. Without it, or if a long transaction is in the way, it says so and reads everything over one connection.
- Large tables are read in parallel, by ranges of the first column of their primary key if that is a number or text. Views, and tables without such a key, are read as one partition.
- While a table is read, it can be written to, but not altered, emptied or dropped.
- Tables of an engine without snapshots, such as MyISAM, stay locked against writers while they are read.
- Cursor columns may be whole numbers, decimals, dates, times with a date, or text, which is compared by its bytes.

### Types

| MySQL and MariaDB | Read as |
|---|---|
| `tinyint(1)`, `bit(1)` | boolean; other values of a `tinyint(1)` than 0 and 1 are bad rows, see `types` |
| whole numbers | the smallest of 16, 32 and 64 bits that holds all of them; `bigint unsigned` as `decimal(20,0)` |
| `decimal` up to 38 digits | the same |
| wider `decimal` | exact decimal text |
| `float`, `double`, `date`, `json` | the same |
| `year` | 16-bit integer |
| `time` | the same; negative ones and those from 24 hours on are bad rows, see `types` |
| `datetime` | timestamp without a zone, or in UTC if the comment of the column is `UTC` |
| `timestamp` | timestamp in UTC |
| `char`, `varchar`, `text`, `enum`, `set` | text |
| `uuid`, and `char(36)` with the comment `UUID` | UUID |
| `binary`, `varbinary`, `blob`, `bit(n)` | binary |
| geometries | binary, as WKB with the longitude first |
| `vector`, `inet6` and all other types | text |

## Reading changes

With `read: resume`, the first run copies the tables, and each later run reads what was inserted, updated and deleted since, from the binary log. Transactions stay whole and in order. `elver check` and `elver plan` say what is missing before anything is loaded, and how long the server keeps its log.

The server needs:

- **The binary log, with whole rows:** `log_bin`, `binlog_format = ROW` and `binlog_row_image = FULL`. MySQL has all of that unless somebody changed it. MariaDB writes no log by default, and needs `log_bin` and `binlog_format = ROW` in its settings and a restart. Managed services have settings for it, and some need backups to be on.
- **A user** that may read it:

  ```sql
  GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'elver'@'%';
  GRANT SELECT, LOCK TABLES ON shop.* TO 'elver'@'%';
  ```

- **A key on each table:** a primary key, or a unique index on columns that are `NOT NULL`.

`where` is refused here, as a row that an update moves out of it would stay in the destination.

**The server does not know who still needs its log**, and deletes it after `binlog_expire_logs_seconds`. If more time than that passes between two runs, everything must be read again. Set it to several days.

**Use `together: true` for several tables.** Otherwise the server reads its log once for each.

### When the tables must be copied again

Some changes leave no trace in the log. Elver notices them, reports the position as lost and says why:

- `TRUNCATE`, also of a partition, and a table that was dropped, renamed or made again.
- A new column with a default, or one that is generated. Add it without a default instead.
- A renamed column, another key, or a type change that may convert values. Wider types are followed, such as `INT` to `BIGINT` or a longer `VARCHAR`.
- A session that wrote something else to the log than whole rows (`binlog_format`, `binlog_row_image`), or changed columns without writing it there (`sql_log_bin = 0`).
- A log that is gone, was reset, or lost its end, and a server restored from a backup.

New nullable columns, dropped and moved columns, indexes and partitions are followed, wherever in the log they are.

**Rows that an administrator changes with `sql_log_bin = 0` are missed**, as the log does not know of them.

### Another server takes over

A place in the log is good for one server only. Elver goes on with another one, such as a replica that was promoted, if the servers have global transaction ids: `gtid_mode = ON` in MySQL, and always in MariaDB. The other server must write what it gets into its own log (`log_replica_updates`, which MariaDB calls `log_slave_updates` and has off by default). If it lacks transactions that were read already, the run fails and can be tried again.

### Details

- The first run locks the tables against writers for a moment, and waits for transactions that are open when it starts. It cannot do without the lock.
- A change of the key arrives as a delete and an insert.
- Changes are kept in `TMPDIR` while a run reads them. Use `max_rows` to bound that; one transaction is never split.
- Transactions prepared with `XA PREPARE` count from the moment they are committed. MySQL 8.0 may forget one when it dies, and then every run reads the log from there again. If you use them, `GRANT XA_RECOVER_ADMIN` lets Elver see that they are gone.
- Values that only the server can print are sent back to it in queries, such as floats read as `text`, `vector`, and text in other character sets than `utf8mb4`, `latin1` and `ascii`.
- Statements are logged in place of rows for tables of MariaDB that are versioned by transaction numbers. Those are refused, and as such a statement could change any table, one in the log loses the position of all.
- Not followed: views, tables whose rows a foreign key deletes or updates (`ON DELETE CASCADE`, `SET NULL`; MySQL logs that from 9.6 on, and then they are followed), and a MariaDB server that keeps its log in InnoDB (`binlog_storage_engine`).
- Kills at random moments, of Elver and of the server, are part of the tests.

## Sink

Append, replace, merge with deletes, schema changes, loads in chunks and several tables in one commit are all supported. Receipts are kept in `_etl_commits` in the database of the target.

These servers end a transaction whenever a table is made or changed. So a load does all of that first, and commits in one of two ways:

- **In one transaction**, with the state and the receipt.
- **By one `RENAME TABLE`**, for a new table and a replace. New tables get their rows under another name, and all of them take their places at once. A mark in the comment of the table, `Loaded by Elver ...`, proves that it happened. The receipt waits in `_etl_pending` until then. If Elver or the server stops in between, the next run finds out what was committed.

Details:

- One load at a time writes a target. The lock is a named one (`GET_LOCK`), so it also holds between machines and ends with the connection. It is lost behind a proxy that hands each transaction to another connection.
- A replace keeps indexes, column defaults, comments of columns, grants and views. If the table has triggers, foreign keys, partitions, versioning, named checks or a comment of yours, it is emptied and filled within the transaction instead. That is slower for large tables.
- A replace is refused if a foreign key would delete or change rows of other tables. Use merge.
- A value that does not fit your own column exactly is an error, never rounded or cut.
- Targets need the engine InnoDB, which can take back what it has not committed.
- Dates and times start with the year 1000. There is no NaN and no infinity.
- An append to a table that was there goes straight into it in one transaction. A loader that dies half-way leaves nothing to clean up, but the server takes a while to undo its rows.

### New tables

| Elver | Column |
|---|---|
| boolean | `TINYINT(1)` |
| 16, 32 and 64 bits | `SMALLINT`, `INT`, `BIGINT` |
| decimal | `DECIMAL(p,s)`; MySQL has at most 30 digits after the point |
| exact decimal text | `DECIMAL(65,30)`; a longer value is refused |
| 32 and 64-bit floats | `FLOAT`, `DOUBLE` |
| text, binary | `LONGTEXT`, `LONGBLOB`; `VARCHAR` and `VARBINARY` in a key |
| time, timestamp | `TIME(6)`, `DATETIME(6)` |
| timestamp in UTC | `DATETIME(6)` with the comment `UTC`, as `TIMESTAMP` ends in 2038 |
| UUID | `UUID` in MariaDB; `CHAR(36)` with the comment `UUID` in MySQL |
| JSON | `JSON`, or `LONGTEXT` with `json_type` |

- Texts are `utf8mb4` and differ if any of their bytes do: `a`, `A` and `á` are three keys.
- An index takes 3072 bytes, so a text in a key may have at most 768 characters, and fewer if the key has several.
- A table without a key gets the hidden column `_elver_row`, which numbers the rows. `SELECT *` does not show it. InnoDB needs one to load in parallel, and servers need one to replicate quickly. MariaDB numbers the rows of one connection at a time, so new tables without a key load faster there with `innodb_autoinc_lock_mode = 2`.

## Building and testing

```sh
cargo build --release --locked
ELVER_TEST_MYSQL=mysql://root:secret@127.0.0.1:3306 cargo test --locked
```

The build needs a C compiler, for the cryptography library. The tests need a server of any supported version, or MariaDB in `ELVER_TEST_MARIADB`, and its administrator; each test makes its own database and removes it. The server needs the arguments that [connectors/index.toml](../index.toml) has for it. With `ELVER_TEST_REPLICA`, the URL of a replica of it, the change from one to the other is tested too.

`ELVER_KILL_ROUNDS` sets how often each way to load, and the reading of changes, is hit by a kill. With `ELVER_KILL_SERVER`, the name of a Docker container, it is the server that is killed.
