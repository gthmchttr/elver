# elver-connector-command

A declared program as the system, in both directions. As a source its stdout is the data; as a
sink the rows are written to its stdin and its exit code is the acknowledgement.

```yaml
from:
  command:
    run: ["./export-orders", "--since", "{position}"]
    format: json
to: { sqlite: { path: app.db } }
streams: [orders]
```

```yaml
from: { postgres: { url: ${PG_URL} } }
to:
  command:
    run: ["./import-orders", "--mode", "{mode}"]
    format: csv
streams: [orders]
```

**A pipeline file with a command in it is code execution.** Whoever can write the pipeline can
run that program as the user running Elver, with that user's files and credentials. Only run
pipelines you trust, and review a command pipeline the way you would review a script. `elver
plan` shows the settings, including the exact `run`, before anything runs.

## stdout and stderr

- **Source:** stdout is data only, parsed in `format`. Stderr is diagnostics: it is drained
  while the program runs (so it cannot fill a pipe and deadlock), never parsed, and its last
  64KiB is shown if the program fails. The program's stdin is closed. A non-zero exit fails the
  read even if the output parsed cleanly, so partial data never silently loads.
- **Sink:** rows go to stdin in `format`. Stdout and stderr are both diagnostics, drained the
  same way and shown on failure; a sink program's stdout is not data. **Exit code 0 after stdin
  closes means the rows were taken.** Anything else — a non-zero exit, death by signal, a
  timeout — is *commit unknown*: the program may have taken some or all of the rows, Elver
  records no receipt for it, and it will not quietly retry. Check what the program did before
  running the load again.

`run` is an argument list and never goes through a shell, so an argument with spaces or shell
characters stays one argument. `shell: true` is the explicit opt-in: the first argument runs
through `sh -c` with the rest as `$0`, `$1`, …. Placeholders are filled in inside one argument
either way; with a shell, prefer the `ELVER_*` environment variables, since a substituted value
becomes part of the shell text.

## Placeholders and environment

In any argument of `run`: `{stream}`, `{position}`, `{lower}`, `{upper}`, `{max_rows}`,
`{mode}` (`append` or `replace`), `{run_id}`, `{chunk}`, `{rows}`. `{{` and `}}` are literal
braces; other braces are left alone, so a shell script can hold JSON. The same values are in
the environment as `ELVER_STREAM`, `ELVER_POSITION`, and so on, plus:

- `ELVER_FORMAT` — `csv`, `json` or `arrow`.
- `ELVER_POSITION_OUT` (source) — a file the program writes its new position to.
- `ELVER_TARGET` (sink) — the target name, namespace included.
- `ELVER_RECEIPT_OUT` (sink) — a file the program may append its `ELVER_TARGET` line to after
  applying the rows (see receipts below).
- `ELVER_CONNECTOR_PID` — this connector's process id, so a program that applies atomically
  can abandon if the connector died first.

`env` adds variables of your own, like `{TOKEN: "${TOKEN}"}`; values are never logged. `cwd`
sets the folder the program runs in. `timeout` is in seconds, 3600 unless set; `0` is no limit
and only when written. A program that outruns it, or a load that is cancelled, is stopped with
SIGTERM to its whole process group, then SIGKILL after a grace period, so grandchildren do not
outlive the load.

## Formats

`format: json` (the default), `csv` or `arrow`, both directions, with the settings the `csv`
and `json` connectors take: `delimiter`, `quote`, `header`, `columns`, `skip_rows`, `null`,
`quoted_null`, `short_rows`, `records`, `json_format` (sink), and `types`, `infer_types`,
`sample_rows`, `key` (source). Numbers are exact: JSON numbers keep their raw token, and a
value that does not fit its column is a bad row with its raw content. A `json` column with no
value has no key; an explicit `null` there is the JSON value null. Arrow is an Arrow IPC
*stream* and keeps every type exactly; its schema must be Elver types (cast anything else
first).

Empty output has no columns, so it fails unless `types` (or `columns` for CSV) says what the
columns are. A CSV header alone, `[]`, and an empty Arrow stream with declared types are all
zero rows.

## Reading

- One stream unless `streams: [orders, customers]` names several, or streams have settings of
  their own in the pipeline file; each stream is one run of the program, told apart by
  `{stream}` / `ELVER_STREAM`. `stream: orders` names the single stream.
- **Opening a read runs each command once and holds its whole output in memory.** Partitions,
  retries and cursor bounds all see the same bytes, and a change made while the read is open is
  for the next read. Snapshot consistency across streams is only as good as the program: the
  commands run one after another at open. Output that does not fit in memory does not fit this
  connector.
- `elver check` never runs the command; it validates the settings and that the program exists
  and is executable. Discover, plan, preview and run do run it, because only its output says
  what the columns are. A command with side effects will have them then.
- **Cursor:** bounds come from scanning the output. A window is filtered in the connector,
  unless `run` uses `{lower}` or `{upper}`, in which case the program is run again with the
  window and may print only those rows. The bounds are the text the program would print.
- **Resume:** the position is given as `{position}` / `ELVER_POSITION` (empty the first time),
  and the program writes the new one to `ELVER_POSITION_OUT`. A program that writes none leaves
  the position where it was, so the same rows are read again. `{max_rows}` / `ELVER_MAX_ROWS`
  bounds a step; a program that prints more is cut and the position does not move, so bounded
  steps need the program to respect it. Changes are rows carrying `_elver_deleted` (true or
  false) and `_elver_seq` (a whole number) beside the data columns, and need a `key`. A program
  that has lost the position prints `ELVER_POSITION_LOST` to stderr and exits non-zero; the
  read fails as position lost rather than quietly starting again. Acknowledging a position
  does nothing: reading consumes nothing.
- Several streams in one resumed read share one position, so their programs must write the same
  one, or they are loaded separately.

## Writing

- Append and replace. Replace runs the command once with all the rows; what replace means is
  the program's affair, told by `{mode}` / `ELVER_MODE`. Rows are staged invisibly first, and
  the command runs once per stream at commit, so nothing is visible before commit as far as
  Elver is concerned — what the program does with rows while reading them is its own affair,
  and a program that should apply atomically should read all of stdin, check `ELVER_ROWS`,
  then apply.
- Merge, deletes, alter, chunks and commit-together are declared limits: a command is given
  rows once and cannot be asked to find and change rows it took earlier, several programs
  cannot commit in one atomic step, and there is no point at which part of a load is committed
  and the rest is not. A change feed can be appended as history, `_elver_deleted` and all.
- Rejected rows go to the command like any others (with the errors stream's settings, if it has
  its own). What it did with them cannot be read back: there is no saved-rows source.
- **Receipts** live in a state file, `.elver-command.json` unless `state` says otherwise,
  beside the working directory: target schemas, receipts by pipeline, and the lock. No row
  contents. A commit is recorded as pending before the command runs; a program that appends
  its `ELVER_TARGET` line to `ELVER_RECEIPT_OUT` after applying lets the next lock confirm the
  receipt even if the connector died in between. Without that, a crash after the program
  applied but before the receipt was kept leaves rows applied with no receipt — the commit
  unknown window above. With `state: none` receipts live only in this process, schemas are not
  remembered, and a rerun may apply the same rows again.

Build and test from this directory:

```sh
cargo test --locked
```
