# Elver design

## Goal
Move tables from a source to a destination very fast, without ever leaving the destination or the sync state wrong. CSV, JSON, lines (fixed-width and logfmt), Parquet, Delta, Iceberg, Arrow, Avro, Excel, Postgres, MySQL (also for MariaDB), SQL Server, ClickHouse, SQLite, DuckDB and Kafka each have a connector that is both source and sink.

**Out of scope for v1:** scheduling (but `run --follow` goes on by itself), DAGs, a UI, transforms, Windows.

## Who it is for
People **use** Elver; connectors will mostly be **built by AI**. So:

1. **Using it must be easy.** When a choice trades connector effort against user effort, the connector does the work.
2. **Building a connector may be hard,** but the interface gives full control and the testkit is the judge.
3. **One connector per system,** both source and sink, in one program.
4. **Every connector supports everything** its system allows. Whatever is missing is declared as a limit with a reason, which users see: `cannot merge: files have no keys`. "Not implemented yet" is not a reason.

## Using it
```yaml
# orders.yaml
from: { postgres: { url: ${PG_URL} } }
to:   { duckdb: { path: warehouse.db } }
streams: [public.orders, public.customers]
```
- That file is enough. Elver picks the sync mode from what both sides support and the table's key, and `elver plan` says what it chose and why. Every choice can be overridden, per stream.
- `elver init` writes a commented file with every setting of the two connectors. `elver check`, `plan`, `preview` (a few rows, nothing written), `run` and `status` do what they say. See [cli.md](cli.md) and [pipeline-file.md](pipeline-file.md).
- Connectors are found next to `elver`, in the directory `ELVER_CONNECTORS` names, or in `PATH`.
- Settings are checked before anything runs, all problems at once, with suggestions for typos. Secrets come from the environment and never appear in messages.
- Every error says what failed, whether the destination changed, and what to do next.

## Shape
The runner (`elver`) starts one source and one sink program. It controls both over stdin/stdout and holds state. Data goes directly from source to sink over Unix sockets, as Arrow IPC streams.

| Decision | Why | Rejected |
|---|---|---|
| Connectors are separate programs | Independent builds, releases and dependency versions; a crash is contained | One binary (couples everything); shared libraries (unsafe ABI, a crash kills the runner) |
| Arrow IPC over sockets | ~17M rows/s per lane on TPC-H rows, against ~2.7M for DuckDB writes on 4 lanes | JSON or row formats |
| Sockets with a small memory-bounded queue | Without it, one lane was ~27% slower: source and sink took turns waiting | Shared memory: same load time, needs `unsafe` and crash cleanup |
| One full-control SDK | Covering every scenario at full speed matters more than an easy start | A second, simplified connector API |
| Plain threads in the SDK | Most connector work blocks | Async traits |
| One repository, no shared connector workspace | One place to change the protocol, no shared builds | A repository per connector, for now |

Rules that keep one repository workable: every connector has its own lockfile, version and release; CI builds, tests and measures only what changed; users get connectors through a list of releases, so a connector can move out later.

## The rule everything serves
Nothing becomes visible, and no cursor advances, until one atomic commit in the destination covers the data, the state and a receipt.

1. The sink locks the target, and only then is state read.
2. The source fixes one snapshot. Cursor bounds and all partitions come from it.
3. The runner computes the window. Connectors never do.
4. Lanes run in parallel into staging.
5. The sink commits, refusing if row counts disagree or any lane failed.
6. The runner records the result in its own database.

- **Crash is not end-of-data.** Each lane ends with an explicit trailer holding the row count.
- **Unknown commit.** If the sink dies while committing, retake the lock and look up the receipt. Never retry blindly.
- **At most once.** Some targets keep no receipt, such as standard output or a program, where nobody can ask what arrived. The sink says so when it locks the target (`TargetStatus.at_most_once`), and everything before the commit is as usual, retries included. But the commit is tried once: if its outcome is unknown, no lookup and no second attempt follow, the run ends with `destination_changed: unknown`, and `elver status` keeps the commit as `unknown`. The runner refuses what needs a receipt: resuming, chunks and saving bad rows. It tells the sink that it knows this rule (`at_most_once` in `LockTarget`), and the SDK refuses to lock such a target for an older runner, which would try again.
- **Orphans.** No connector outlives its runner. The runner kills whatever does not stop when asked. If the runner itself is killed, connectors notice that their input has closed and stop; one that is stuck ends itself after five seconds.
- **Retries.** Only passing failures and lost connectors are retried, with fresh processes: up to five times in a row, waiting one second at first and twice as long each time. A commit in between starts the count again.
- **Following.** `run --follow` repeats bounded reads, so it needs nothing of the protocol. Each round plans anew and takes the lock, the position and the view anew. In between, both connectors get `Configure` again, which makes the SDK let go of all of these. What a round failed at, if it may pass, is left to the next round, with growing waits for each stream. How a commit ended is always read from the target. Two things that a run would commit wait for up to five minutes, as every commit may be a file or a version: a position that moved without rows, which the runner remembers meanwhile, and the newest rows of a merge, which it reads again.
- **Who is to blame.** A failure on one side breaks the lane for the other, which reports it as `lane_broken`. The runner looks for the error behind it.

## State
The destination holds the truth: how far each stream is loaded is stored in the same commit as the rows. Databases keep it in a small table, `_etl_commits`, files in a hidden directory next to them, and Kafka in a topic next to each topic.

Where changing a table ends the transaction, one rename of all new tables is the commit, and it cannot write receipts. They wait in `_etl_pending` with a random token that is also on the new tables. Whoever locks the target next compares the two and either keeps the receipts or removes them. Changing that mark by hand between a crash and the next run makes a finished load look as if it had not happened.

A local SQLite database records runs, commits and errors. It cannot commit together with the destination, so it only serves for `elver status` and as a hint; losing it never makes a load wrong. One exception costs time: an unfinished large replace then starts again.

- **One run per pipeline.** A second one is refused. The system lets go of the lock if a run is killed, which also tells `status` that it is not running any more.
- **Bounded.** The last 200 runs of each pipeline are kept. A round of `--follow` counts as a run only if it loaded something. The newest commit of every target and commits without a known outcome are never dropped.
- **A pipeline is its name.** The destination keeps a separate position for each pipeline name. A renamed pipeline is not guessed at: if the local database knows another name that loaded the same stream into the target, and the destination confirms it, `plan` says to set `name: <old name>`, and appending is refused. If the local database is lost as well, the rename cannot be noticed, and an append starts from the beginning.

## Guarantees
A rerun after a crash neither duplicates nor loses rows in the selected window.

| Sink | Replace | Append | Merge |
|---|---|---|---|
| Postgres, DuckDB, SQLite, MySQL, SQL Server, ClickHouse | yes | yes | yes |
| Delta | yes | yes | yes |
| Iceberg | yes | yes | yes |
| Kafka | refused | yes | yes, into compacted topics |
| CSV/JSON/lines/Parquet/Arrow/Avro/Excel directory | yes | yes, as new files | refused |
| CSV/JSON/lines/Parquet/Arrow/Avro/Excel single file | yes | refused | refused |
| The same to standard output or a program | at most once | refused | refused |

**Files.** What is not about a format is in `core/files`: finding files, folders for values, types, staging, splitting and commits. A connector for a format adds how to read and to write one file. A load that adds one file commits by renaming it. One that adds several stages a folder with links to the old files too, which then swaps places with the target, so readers see all new files or none.

**Standard input and output.** A connector's own are for the protocol. So the runner sends it the open file itself (`Request::Stdio`), over a socket that only it can reach, and only if a `path` is `-`. The runner copies standard input to an unnamed temporary file first, once for all attempts, unless it is a file already. The copy costs disk space and some time, and in return everything about files works as usual. For output, `core/files` stages one file and copies it at the commit. It never seeks, truncates or syncs, because the file may belong to others too. A failure before the first byte changed nothing; after it, the outcome is unknown.

**Programs.** The setting `run` of the file connectors is in `core/files` too, and for a format it looks like standard input or output. The connector runs the program, so that its kill ends both. For a source, the runner sends an unnamed file in the same way and keeps it for all attempts. The connector fills it once, and the mode of the file says how far that is, so a new process neither runs the program again nor takes half of the output for all of it. For a sink, the staged file itself is the program's standard input, so that no death of Elver can look like the end of the rows. The program leads its own process group. A second process of the connector, in another group, waits for the first to say that the program is over; if the first dies instead, it ends the group.

**Avro.** `core/avro` turns values of Avro into columns, for the files and for messages of Kafka.

**Tables made of Parquet files.** `core/lake` has what they share beside `core/files`: the files and the lock beside a table, reading Parquet by parts, finding the last row of each key of a load and the rows of a table it replaces, and statistics. The log or the catalog of the table decides what is true. A Delta commit creates the file of the next version, which only one program can. An Iceberg commit is one request to the catalog, which carries it out only if the table still has the snapshot that it was made for. Either holds the files, the deleted rows and the receipt. Before each attempt the connector reads the table again: if the receipt is there, an earlier attempt succeeded, and if another program was faster, whatever depends on the rows of the table is worked out again. The lock only saves work, since other programs do not know it.

**Known gap:** a row that commits late with an older cursor value can be missed. Merge re-reads a lookback (default 5 minutes). Only a full refresh closes the gap completely.

**Append with a non-unique cursor** holds back rows tied on the newest value until a newer value appears.

## Load profiles
- `small`: one commit per table; starts again on failure.
- `large`: atomic chunks; continue after the last finished one. Needs a cursor, a key of one column whose values can be divided, or a source that resumes. Replace still appears all at once, at the end. Its chunks are read one after another, so a large replace mixes several points in time.
- `auto`: `large` for a cursor from about 10 GB and for every source that resumes; one commit for a full read, which is then one moment in time.

## Data rules
- A bad row fails the run. Skipping and saving bad rows is opt-in, with limits.
- Lossy conversions need explicit permission. Postgres `numeric` without precision becomes exact text.
- Nested JSON and Postgres arrays travel as JSON text in v1.
- Merge always deduplicates in core. DuckDB silently keeps the *first* duplicate in a batch; Postgres raises an error.

## Connector notes
- **CSV:** many files and globs, gzip and zstd. Resume keeps the list of files already loaded.
- **CSV:** own tokenizer, because `""` and an empty field must differ. Parallel splitting by quote parity, verified at each boundary.
- **Lines:** fixed-width files and logfmt, a row on each line, so a plain file is split anywhere. Widths are counted in characters. No map or text is made for the keys of a line: the key is looked for where it was in the line before.
- **Parquet:** a connector of its own, so every source can write it without having it built in, and it can be read as well. Writing in a second process costs at most about 0.2 s for each GB in memory. Each lane encodes whole row groups; joining chunks copies them. Reading skips row groups by their statistics.
- **Delta:** on `delta_kernel`, pinned to one version, for the log, its features and deletion vectors; files are read and written by the connector itself. Append adds files, and replace also removes all others. Merge finds rows by key: it skips files by the statistics in the log and row groups by those in the file, reads only the key of the rest, and marks old rows as deleted. The chunks of a replace wait beside the table for the last one. Resuming reads the commits since a version: added files, or the Change Data Feed. What the library cannot do right for a table is refused.
- **Iceberg:** through REST catalogs only, as there every commit is a compare-and-swap. The metadata, manifests and requests are the connector's own small part of the specification, because the `iceberg` crate needs another major version of Arrow and Parquet and cannot replace or merge. The receipt is a table property, as snapshots expire. A merge marks old rows in files of positions. A read applies positions, deletion vectors and equality deletes. Resuming reads the files that later snapshots have added. Credentials that the catalog hands out are renewed before they end.
- **Arrow IPC:** both forms, read in parallel batch by batch. Each lane encodes and compresses its batches, and joining chunks copies them.
- **Avro:** read in parallel block by block; a row format without statistics. Each lane makes whole blocks, and joining parts copies them.
- **Excel:** reads `.xlsx`, `.xlsm`, `.xlsb`, `.xls` and `.ods`, one sheet of each workbook as the table; writes `.xlsx` and `.ods`. `.xlsx` and `.ods` are read and written by the connector itself, row by row, with limits on what a zip may unpack to; calamine reads the binary formats. A workbook is one piece of work. What a cell cannot hold exactly is written as the text that reads back to it.
- **Postgres (15–19, direct connection):** binary `COPY`. Append is one direct `COPY` in the committing transaction. Replace loads a logged table and swaps it by rename, unless views, grants or foreign keys depend on the target (a rename leaves views reading the old table); then truncate and insert. Merge uses unlogged staging, whose count is checked inside the commit because it is emptied by a server crash.
- **Postgres change capture:** logical replication with `pgoutput`; the slot advances on acknowledge. Needs `wal_level=logical`.
- **MySQL and MariaDB:** `LOAD DATA LOCAL`, or many rows in one `INSERT` where the server does not allow it. DDL ends a transaction there, so tables are made and changed before it. Append and merge commit in one transaction; a new table and a replace commit with one `RENAME TABLE`, and a mark in the comment of the table says so. The connector speaks the protocol itself: the available client decodes each value on its own, and brings a second TLS.
- **MySQL and MariaDB change capture:** the binary log, read as a replica would. The server keeps no slot for a reader, so the position proves itself: the time of the log file and the checksum of the last event must be the same. Rows are decoded with the columns they had when they were written; what the log leaves open is a lost position. Needs `binlog_format=ROW`.
- **SQL Server:** bulk load into staging tables, then one transaction for tables, rows and receipts, as DDL can be rolled back there. Values go through a temporary table with limited columns, because that costs the server less than loading `(max)` columns. Merge is `DELETE`, `UPDATE` and `INSERT`, not `MERGE`. The library `tiberius` runs without its runtime and its encryption: both sides agree on TLS inside the protocol's own packets, which `wire.rs` does with core's TLS, so that `sslmode` means the same as everywhere.
- **SQL Server change capture:** Change Tracking, which knows the keys that changed, joined to the table in one snapshot. The position holds what the table looked like, because the server does not log `TRUNCATE`, new columns with values or a restored backup. It needs no job, unlike Change Data Capture.
- **ClickHouse:** no transactions, but moving a partition and exchanging two tables are one step each. A load is staged, then its receipt is written as `prepared` with a plan of such steps, and whoever takes the lock next finishes the plan. Append moves partitions; replace and merge build a table and exchange it. What was done shows in the staging table and in a mark in the comment of the table, never in the absence of something. The lock is a lease, and whoever takes it over first stops the queries of the last holder. The connector speaks HTTP itself, and rows travel as Arrow.
- **Kafka as a source:** on `librdkafka`, through `rdkafka`, both pinned. The end of each partition is fixed when the read opens, at the last stable offset, and the offsets are the position, together with the ids of the cluster and the topic. A partition is over when the position of its reader is at the end: the last offsets are often the ends of transactions, or rows that compaction took away, so a read that waits for a row there would hang. The order of changes is that of the offsets; it holds as long as a key stays in one partition, so new partitions are a lost position there.
- **Kafka as a sink:** a chunk is one transaction over all lanes, with its receipt in the topic `_elver_<topic>`. The transactional id belongs to the pipeline and the topic. Taking it over ends the transaction of a dead run and shuts out a live one, so there is no lock beside it. Only then are the receipts read, so that a commit which was on its way counts or never will. A commit without an answer is settled in the same way.
- **SQLite:** one writer, one transaction.
- **SQLite and DuckDB** keep no change log, so resuming is a declared limit there; use a cursor.
- **DuckDB (2.x):** parallel appends to staging, then one transaction. One process may hold a file, so it cannot be both source and sink in a run; Elver says so.

## Object stores
`core/cloud` has S3, Google Cloud Storage, Azure and web addresses, on `object_store`. The connectors for CSV, JSON, lines, Parquet, Arrow, Avro and Excel use it through `core/files`, and Delta and Iceberg through `core/lake`. A connector that declares `storage` gets the `storage` section of the pipeline file before its own settings, and its secrets never leave the SDK in a message.

- **One conditional write decides.** Object stores cannot rename. A load uploads its files completely but does not finish them, so nobody sees them. One write of a small state object, at `.elver/<name>/state` next to the target, only if nobody else has changed it, commits the load with its receipt. Then the uploads are finished. Whoever finds a committed load whose uploads are not finished, finishes them first.
- **A load of several files is not visible in one step.** A program that lists the folder sees them appear one after another, usually within seconds, or after a crash when the next load runs. Nothing is lost or loaded twice.
- **The lock is a lease** in the same object, renewed while the load runs. Whoever takes over watches it with its own clock, so clocks need not agree. A holder that lost it cannot commit any more, since its condition fails.
- **One file for one other keeps the old name,** so replacing it is one step for everybody.
- **Readers can ask too.** When Elver reads a folder that a load is just finishing, the state object says which files count, so it sees all of that load or nothing.
- **Files on disk do not go through any of this.** They are opened, read and renamed as before, and a listing of a bucket becomes a tree in memory, so that patterns and folders mean the same in both.
- **Uploads can expire,** as stores delete unfinished ones after some days. If that happens to a load that was committed, its receipt is taken back and it runs again.
- **Conditions are only trusted on plain writes.** Some stores silently ignore them when an upload is finished or an object is deleted, so nothing depends on them there. Before the first load, a store that ignores them on plain writes as well is refused.
- **No threads for local files.** Two threads for the network start with the first request.
- **`ring` encrypts,** which makes a connector 2.1 MB smaller than `aws-lc-rs` does.

**Tested** on RustFS, MinIO, Azurite, Cloudflare's local R2 and Google's test bench (which lacks some requests, so the tests translate them), also with breaking connections, crashes and competing loads. The file connectors run the whole conformance suite there. RustFS and MinIO are the real servers; nothing has run in a real cloud yet, so the clouds are beta.

## Web APIs
`core/web` reads an API that answers in JSON from a description. A connector such as `frankfurter` is a small program with a description in it, and `rest` takes one from the pipeline file. So a new API needs no code for requests, limits or positions.

- **The position is one value for each part,** such as each place: `{"daily": {"berlin": "2026-12-20"}}`. One value for a whole stream would leave a place that is added later without its history.
- **Only days that are over are loaded,** after a delay, because values of the last days still change. The runner says in `StreamOpen.repeats` whether rows are merged; only then are days read again for corrections.
- **Everything is fetched into a temporary file when a read is opened.** All rows are then from one time, a broken page is known before anything is loaded, and a run that is killed makes the same requests again. It costs disk, and the first row comes late.
- **A login never leaves its server.** A redirect or a next page on another one is an error, and so is a page that comes twice.
- **`Retry-After` is obeyed,** for all requests to that server. A wait of more than five minutes ends the run and says when to try again.
- **They are sources only,** as such APIs take no data.

**Tested** against servers on this machine that answer as the documents of each API say. The real services are asked by tests that only run by hand: Frankfurter, Nager.Date and Open-Meteo's history work. Open-Meteo's forecasts and `rest` are beta.

## Beyond plain tables
- **Change data capture.** A change lane has two extra columns: `_elver_deleted` and `_elver_seq`. The sequence orders changes across lanes, so reading stays parallel. Merge applies changes; append keeps them as a history.
- **Positions.** `Resume` continues from an opaque value only the source understands: a log offset, page token or list of files already loaded. It is stored with the data it follows. The SDK withholds it until every planned partition was read.
- **Acknowledge.** After a commit the source is told what it may release. If a crash prevents that, the next run repeats it from the committed state.
- **Filters.** The setting `where` belongs to SQL sources, whose database applies it. The condition is stored with the position, because it says which rows that position covers; another one makes the position useless, like another cursor column does. Changes are not filtered: an update can move a row out of the filter, which would have to become a delete.
- **Position lost.** If a log was trimmed or a token expired, the source must say so. Skipping silently is the worst outcome.
- **Groups.** Several streams can be read from one consistent view and committed together. If only some targets hold a receipt, that is reported as an error.
- **Bad rows.** Rejecting fails the run unless the user allowed a number; then the count and the first reasons are reported. The source keeps the rejected rows of a commit and sends them through a lane of their own once the others are done. They go to one more target in the same commit. A sink that commits only one target at a time gets a second process, which commits them just before the data, so that a crash can repeat but not lose them.
- **Schema changes.** The runner computes safe ones (add, widen, allow null) and refuses the rest.
- **Commit outcome.** A panic or a wrong receipt during a commit counts as *unknown*, never as failed, because a retry could load the data twice.

**Still not expressible:** changes that omit unchanged columns (Postgres does this for large values unless the table uses `REPLICA IDENTITY FULL`; the source must refuse them), truncation inside a change log (reported as position lost), and nested types other than JSON text.

## Versions
Elver (`core/cli`) and each connector have their own. The crates of `core` stay at 0.1.0, and `core/cloud`, `core/web` and the connectors for web APIs at 0.0.1, because their version is in the lock file of every connector. A connector works with an Elver that speaks the same protocol, whatever their versions are; before protocol 1.0 that means exactly the same. Any change that an older side would misunderstand must raise `PROTOCOL`.

Before 1.0 nothing promises compatibility: change whatever is wrong, with no shims or migrations. The project owner decides every change of version.

## State of the work
| Exists | Next |
|---|---|
| Protocol, SDK with a shared SQL sink, object stores in the file connectors (clouds: beta), conformance suite, runner, `elver` command, connectors for CSV, JSON, lines, Parquet, Delta, Iceberg, Arrow, Avro, Excel, Postgres (with change capture), SQLite and DuckDB, web APIs (beta), release workflow | First release; cloud storage tested in real clouds, and web APIs on the real services |

**Release gate:** 1,000 random crashes per sink with no mismatch; process overhead under 5%.

**Measured** with 6,001,215 rows of TPC-H `lineitem` on 4 cores, medians of 3 runs. Each connector is measured alone: reading into a sink that drops the rows, writing from rows in memory.

| Connector | Read | Rows per second | Write | Rows per second |
|---|---|---|---|---|
| CSV | 0.72 s | 8.3M | 1.27 s | 4.7M |
| DuckDB | 0.62 s | 9.6M | 2.56 s | 2.3M |
| Postgres 18 | 2.02 s | 3.0M | 2.77 s | 2.2M |
| SQLite | 1.28 s | 4.7M | 5.72 s | 1.0M |

All 25 pairs of source and destination return exactly the rows that went in.
