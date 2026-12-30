# Building a connector

Written for AI agents, and useful to people. Read `core/sdk/src/traits.rs` first: it is the contract. `core/testkit/src/bin/elver-connector-ledger.rs` is a small working example of nearly everything.

## Rules
1. **One project per system** in `connectors/<name>/`, with its own `Cargo.lock`, building one program, `elver-connector-<name>`, that is both source and sink. Only where a system cannot be written to at all, as a web API that only gives data, it is a source, and declares `Feature::Sink` as a limit.
2. **Support every `Feature`.** If the system makes one impossible, declare it with `Capabilities::limit` and a reason a user would understand. Being hard, slow or unfinished is not a reason.
3. **Describe every setting** with a type, a default where a sensible one exists, and one line of help. Mark passwords, tokens and URLs containing them `secret()`. Give numbers their limits with `between` or `at_least`, so that wrong ones are refused the same way everywhere. Users can set each of them for single streams, unless it is marked `shared()`: do that only for what belongs to the connection or the whole database. Read shared settings with `config.all()` and all others with `config.each(…)`, which gives the right ones for a stream with `of(stream)`. File connectors get this from `elver-files`.
4. **Say what the system calls its tables.** `default_namespace` is the one meant where none is given, as `public` in Postgres. If the settings name it, as the database in a URL, set `default_in_settings`, and give and take streams in it without a namespace. A sink without namespaces sets `flat`, and gets `sales_orders` for `sales.orders`.
5. **Say what users must know first** in `Capabilities.notice`, such as that it is beta or terms of use. `elver plan` and `elver connectors` show it.
6. **Never write to stdout.** It carries the protocol. Log to stderr, without secrets or row contents.

## What is already there
Look here before writing any of it again. What two connectors need belongs in one of these places.

| For | Use |
|---|---|
| Any connector | `LaneWriter::rows` for typed rows, `convert` for types, `ColumnType::parse` for types that users write, `reject` for bad rows and their content |
| A database in one file | `file` for the setting `path` and `Sink::check` |
| A connector to a database server | `server::System`: the settings `url`, `host`, `user`, `sslmode` and so on, and what they mean. Check certificates as `server::Tls` says; `read` hands over the URL parameters that only your system has. If it speaks its protocol itself, `server::Stream` (feature `net`) is the connection, with hosts, sockets, encryption and cancelling |
| A SQL source | `sql::Where` for the setting `where`, `sql::Cursor` for what can be a cursor, `sql::condition` for the rows of a window, `sql::not_own` to leave out Elver's own tables, `sql::cuts` and `ranges` for partitions by a number, `sql::quote` and `literal` |
| A SQL sink | `sql::SqlTarget`: receipts, staging, merge, chunks, columns that stay nullable. Implement `sql::Dialect`, with `sql::definitions` and `alteration` where its SQL differs, `sql::swap` to replace a table in `append`, `sql::hash` for names that must not change, and `sql::named` or `positional` if parameters are not written `$1` |
| A source of files | `elver_files::open` for finding, resuming, keys and plans, `cursor` for windows. For text also `source::Format`, which does all the rest |
| A source of files that say their types | `elver_files::typed` (feature `typed`): `typed::Format` is the source, with the setting `nanoseconds`. For Arrow data, `send`, `arrow_schema` and `filled` do the rest, both ways |
| A sink of files | `sink::Format`: folders for values, splitting, commits and recovery are done. `settings::Writing` builds the sink |
| Files in a cloud or on the web | Nothing to do with `elver_files`: read through `handle::Handle`, write through `out::Out`. Otherwise `elver_cloud`: `Stores` for the objects at an address, `Target` for commits, `ReadAhead` for reading. Declare it with `Capabilities.storage`, and read the settings with `config.storage()` |
| Standard input and output | Nothing to do with `elver_files`. Otherwise the feature `stdio` of the SDK and `Capabilities.stdio`: `config.stdio()` is the open file if a setting `path` is `STDIO`. There is none from an older elver, so refuse then |
| Any connector for files | `elver_files::capabilities` with the limits all of them have and the settings `run`, `env` and `timeout`. `elver_files::serve` in `main`, so that no program outlives a killed connector |
| A web API | `elver_web`: a description is the whole connector, see [below](#a-new-web-api). For requests alone, `elver_cloud::http` has retries, `Retry-After` and limits |
| JSON | `elver_files::json`: a parser that checks and copies nothing, types from values, and values into columns |
| Testing any connector | `elver_testkit::driver`: start it, read and load step by step (`Loader`), `copy`. `data` for rows, `text` to write and read values as systems do |
| Testing a connector for files | `elver_testkit::files`: implement `Format`, and `FileHarness` is the whole conformance harness and sandbox. Also shared tests, `put`, `visible`, `below`, `content` |
| The same in object stores and on the web | `elver_testkit_cloud`: `buckets`, `everything`, `web`. See `connectors/csv/tests/cloud.rs`, and `stores = true` in `connectors/index.toml` |

What stays in the connector: how to talk to its system, its types, and its fastest way to read and write.

## Source
- `open` fixes one consistent view of all requested streams. Every partition reads from it.
- Partitions are disjoint, cover everything requested, and are safe to read at the same time.
- Return `Ok` from `read` only if every row was sent or rejected. Never skip a row silently. Say where a rejected row is, and add its content if `keeps_rejected()`; messages never contain values.
- A SQL source has the setting `where`: add `Where::setting()`, read it with `config.each(Where::read)`, and put `Where::and` into every statement about the rows: partitions, their ranges and the bounds of the cursor. Call `Where::check` in `open`, before any other use, and in `discover`, which returns `Where::told`; an estimate of all rows is then wrong. Checking must run nothing: see whether the library executes a statement when it prepares several. If reading changes cannot respect it, set `no_resume` and refuse it in `open`.
- A source that reads changes says in `discover`, as `StreamInfo::resume`, what is missing for that on the server or in a table, and what users must keep in mind, such as how long the server keeps its log. `elver check` and `elver plan` show both before anything is loaded.
- A source that must keep changes until its lanes ask for them writes them to an `elver_sdk::spool::Spool`, a temporary file.
- For changes: complete rows only, one sequence per stream, higher means later. A changed key is a delete plus an upsert.
- If a position is no longer available, fail with `PositionLost`. Never continue from the nearest one.
- `acknowledge` may be repeated or late, and may carry an older position.

## Sink
- `lock` is exclusive, is freed when the process dies, and clears staging left by dead runs.
- Nothing staged is visible to readers before `commit`.
- `commit` applies data, state and receipts of all targets in one atomic step, and counts staged rows inside it.
- A sink that cannot find out later whether a commit happened, because it writes to a pipe or starts a program, sets `TargetStatus.at_most_once` when it locks the target, and has no `last_commit`. The runner then never repeats a commit. Everything that can fail should fail before the first effect, because an error other than `CommitUnknown` still promises that nothing changed. In the conformance suite, such a sink is asked for exactly that.
- If the connection drops during `commit`, return `CommitUnknown`. Any other error promises that nothing changed.

- `last_commit` belongs to the pipeline that calls `lock`. Several pipelines may load one target, each with its own position, so store receipts by pipeline and target, and never return another pipeline's.
- A commit without rows still creates the target, with its columns, and still leaves a receipt. An empty table is a result; a missing one is not.

**If changing a table ends the transaction**, as in MySQL, return `Ddl::Separate` from `Dialect::ddl`. `SqlTarget` then changes all tables before the transaction, and commits a replace, or an append to a new table, by renaming tables. Implement for that:
- `publish`: renames all the tables it is given in one statement. This is the commit, so the rule for `CommitUnknown` holds here too.
- `mark` and `marked`: write a token on a table and read it, for example in its comment. It must go with the table when that is renamed. After a crash it tells whether the rename happened.
- `append`, `merge`, `clear` and the writers of a direct append must not change any table, not even a temporary one if that commits.
- `create_table` must accept a key of texts: the table for unconfirmed receipts has one.

## Errors
The class decides what the runner does, so choose it carefully: `Transient` is retried, `BadData`, `Config` and `Schema` are not. Say what failed and what the user can do about it.

`LaneBroken` comes from the SDK: pass errors of `LaneWriter` on as they are, or the runner may blame the wrong side. If a file or database is held by another process and the system says which one, include it as `(PID 123)`. Elver then recognises its own other end and explains that instead of trying again.

## Speed
- Use the system's bulk path (`COPY`, appenders), not row-by-row statements.
- Build Arrow batches of about 8,000–64,000 rows straight from the source format.
- Register `Cancel::on_cancel` for every blocking native call.
- Measure time, CPU and peak memory against the system's own loader.

## Stopping
A connector must not outlive its runner. The SDK cancels as soon as the runner is gone, and ends the process five seconds later if it is still there, whatever it is doing. The next run must cope with that at any moment, as with any crash.

## The conformance suite
`elver-testkit` decides whether a connector is correct. It starts the real program, speaks the real protocol, and tests every `Feature` that is not declared as a limit, including kills in the middle of loads. It needs three things, in `tests/conformance.rs` of the connector (the template has a start; see `connectors/duckdb`, and `connectors/parquet` for files, where `FileHarness` has the first two):

1. **A `Harness`** that starts the program and makes sandboxes: an empty database or directory for each check.
2. **A `Sandbox`** that prepares and changes source tables, reads targets, and creates bad rows and lost positions. Use the system's own library or tools, never the connector's code, or its mistakes stay hidden.
3. **A test** that runs it:

```rust
impl Harness for MySystem {
    fn command(&self) -> Command {
        Command::new(env!("CARGO_BIN_EXE_elver-connector-mysystem"))
    }
    fn sandbox(&self, dir: &Path) -> Result<Box<dyn Sandbox>> { /* ... */ }
}

#[test]
fn conformance() {
    conformance::run(&MySystem, &Options::default()).assert();
}
```

- `reads_as` says how the system presents a type it does not have, and `cannot_hold` which values it cannot store at all. If a situation can never arise, return `Staged::Impossible` with the reason. `differs` names a check that asks for something the system does in another way, with the reason; the connector's own tests then check that way. The report lists all of these, so a reviewer sees every exception.
- A failure prints a seed. Repeat it with `ELVER_CONFORMANCE_SEED=<seed>`; `Options::only` runs single checks.
- `ELVER_CONFORMANCE_ROUNDS` sets how often each crash test kills the connector: 12 by default, 1,000 before a release.
- The suite tests what all systems share. Add your own tests for what only yours has: its types, its odd file formats, its locks.

## A new web API
`core/web` reads an API from a description: requests, limits, the login, pages, days and positions are done there. The same format is in a pipeline file for the connector `rest`, so begin with that.

1. **Describe it with `rest`** in a pipeline file, see [web APIs](pipeline-file.md#web-apis), and load a little.
2. **Make the project:** copy `connectors/nager`. `main.rs` lists the settings and turns them into the description. Give every column its type, from the API's own documents: numbers that must be exact are `numeric`. Fields that are not described are reported to the user, or named in `ignore`.
3. **Decide what is new.** Rows of days: `days`, where `delay` is how long values of a day still change much, and `again` how long they are corrected. An id that only grows: `since`. Otherwise say in `no_resume` why it is read in full.
4. **Write the limits of the API into it,** `limit` and `at_once`, and its terms of use into `notice` and the README.
5. **Test it** against `elver_cloud::testing::serve` with answers in the documented shape, and with one ignored test that asks the real API at most three times. The conformance suite runs on `rest`, for all of them.

If an API does not fit, add to `core/web` what others need too.

## Releasing it
A connector has its own version in `Cargo.toml` and its own releases, and `tools/new-connector.sh` adds it to the choices of the Release button. See [releasing](releasing.md).

## Done means
Every feature not declared as a limit passes the conformance suite, including crashes at every step, the tests run at least 90% of the connector's lines (`python3 tools/coverage.py`), and CI is green.
