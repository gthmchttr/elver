# elver-connector-stdio

Reads the user's stdin and writes the user's stdout, as CSV, JSON or Arrow.
One connector for both, because a connector is both source and sink for its
system; `stdin` or `stdout` alone would name only half of it.

```yaml
# import.yaml
from: { stdio: { stream: orders } }
to: { sqlite: { path: app.db } }
streams: [orders]
```
```sh
cat orders.csv | elver run import.yaml
```

```yaml
# export.yaml
from: { sqlite: { path: app.db } }
to: stdio
streams: [orders]
```
```sh
elver run export.yaml > orders.csv
```

Stdin to stdout converts formats:

```yaml
from: { stdio: { format: json, stream: orders } }
to: { stdio: { format: csv } }
streams: [orders]
```
```sh
cat orders.json | elver run convert.yaml > orders.csv
```

## One stream each way

Stdin holds one stream, named by `stream` (`stdin` if not set), and stdout
holds one stream, whatever the target is called. Several streams, committing
several targets together, and saving bad rows into stdout beside the data are
refused; save bad rows to a file or database instead, and they cannot be read
back from stdout either.

## Settings

Source, for stdin:

| Setting | Default | |
|---|---|---|
| `stream` | `stdin` | the name of the one stream stdin holds |
| `format` | `csv` | `csv`, `json` or `arrow` |
| `delimiter` | `,` | between CSV fields; one character, `\t` is a tab |
| `quote` | `"` | around CSV fields; empty if quotes have no meaning |
| `header` | `true` | the first CSV row holds the column names |
| `columns` | `column1`, `column2`, ... | column names, for CSV without a header |
| `skip_rows` | `0` | lines to leave out at the top of stdin |
| `null` | empty | what stands for null in CSV: a text, or a list of them |
| `quoted_null` | `false` | treat it as null inside quotes too |
| `short_rows` | `reject` | rows that end too early: bad rows, or `"null"` for the rest null |
| `records` | | for JSON, the keys that lead to the list of records, like `data.items` |
| `types` | | column types, like `{ price: "decimal(12,2)" }` |
| `infer_types` | `true` | work out the other types; if false they are text |
| `sample_rows` | `10000` | rows looked at for that; `0` for all |
| `key` | | the columns that identify a row |

Sink, for stdout:

| Setting | Default | |
|---|---|---|
| `format` | `csv` | `csv`, `json` or `arrow` |
| `json_format` | `lines` | for JSON: an object on each line, or one `array` of objects |
| `delimiter` | `,` | between CSV fields |
| `quote` | `"` | around CSV fields that need it |
| `header` | `true` | write the column names first |
| `null` | empty | what to write for null in CSV |

Setting names and defaults follow the `csv` and `json` connectors, so a
pipeline can move between a file and a pipe by changing only the connector.

## Formats

**CSV** is UTF-8, a byte order mark is skipped, lines end in LF or CRLF, and a
quoted field may contain delimiters, line breaks and doubled quotes. An empty
field is null; `""` is empty text. Types are worked out from the sample as in
the csv connector, and a later value that does not fit is a bad row, never
rounded, cut or turned into null. A header row with no rows is an empty table;
completely empty stdin has no columns and is refused, unless `header: false`
and `columns` name them.

**JSON** is one object on each line, or one array of objects, or the list at
`records`. Numbers keep every digit: whole numbers that fit are `bigint`,
other numbers are `double` only if a double holds them exactly, and otherwise
exact numeric text. A missing key is null; in a `json` column, `null` is a
value and a missing key is the null. A key that first appears after the sample
is a bad row unless its type is set or `sample_rows: 0`. Empty stdin is
refused unless `types` name the columns of an empty stream. On stdout,
`json_format` chooses lines or one array; numbers are written exactly, and
`NaN` and the infinities are written as the texts `"NaN"`, `"Infinity"` and
`"-Infinity"`, as JSON has no other way to write them.

**Arrow** is an Arrow IPC stream, the format Elver moves data in internally,
so it carries its types with it and loses nothing. It is binary: writing it to
a terminal is refused. Redirect or pipe it.

## What a run does with the streams

The connector's own stdin and stdout carry the protocol, so the runner passes
the user's streams on extra descriptors, only to a connector that declares it
needs them and only in the matching role. Nothing but protocol is ever on the
connector's stdout, and no other connector receives the user's streams.

**Stdin is spooled whole** to a temporary file before the source starts, so
discovery, planning, previews and retries with fresh processes all read the
same bytes. It must end: an endless stream blocks until it does, and a
terminal is refused rather than waited on. `elver check` does not read stdin
at all. `plan`, `preview` and `run` each consume that invocation's stdin, so
pipe it again for the next command. The input is kept on disk while the load
runs and parsed into memory, so a very large input needs disk for the spool
and memory for its rows.

**Stdout is staged whole** in a temporary file and written at commit, so
nothing is visible before commit and a failed lane or a wrong row count
writes nothing. The commit itself copies the staged document to stdout, and
that copy cannot be atomic on a pipe: if the process is killed, the disk
fails, or the reader closes part way, the consumer may already have part of
the document. That is reported as commit-unknown, the runner does not retry
it, and running again writes the whole stream again, so check the output
first. A broken pipe is that failure, not a crash.

Stdout keeps no schema, state or receipt between runs. So:

- `replace` writes the whole table once. If stdout is a redirected file, the
  file is truncated at commit, so it holds only the new document; on a pipe,
  the new document simply follows whatever came before.
- `append` writes the rows once, and only with a full read: stdout cannot
  remember where a load stopped, so a cursor or resume into stdout is
  refused. Running an append again writes the rows again.
- Merge, deletes, altering an existing table and committing in chunks are
  refused, with the reasons `elver connectors stdio` shows.
- A cursor *from* stdin works: pipe the whole input each run, and the
  destination remembers how far it got. Resume does not: stdin has no
  position to continue from.

When stdout is the destination, the run's result, including `--json`, goes to
stderr, so stdout holds only data. Progress already went to stderr. `plan`
and `check` write nothing to stdout as data, so their results stay there.

## Building

```sh
cargo build --release --locked
cargo test --locked
```
