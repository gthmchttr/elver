# The `elver` command

From nothing to a load:

```sh
elver install postgres duckdb   # connectors, from their releases
elver connectors            # what is installed, and what it can do
elver init orders.yaml   # writes a commented file; asks for source and destination without --from and --to
# fill in the settings
elver check orders.yaml     # is the file valid, can both ends be reached?
elver preview orders.yaml   # a few rows; touches no destination
elver plan orders.yaml      # what a run would do, and why
elver run orders.yaml       # load
elver run orders.yaml --follow   # load, and go on with what is new
elver errors orders.yaml orders > fix.csv   # saved bad rows, as they were
elver status orders.yaml    # past runs, and how far each stream is loaded
```

`elver <command> --help` has examples. The file itself is described in
[pipeline-file.md](pipeline-file.md).

## Commands
| Command | Does | Options |
|---|---|---|
| `init [file]` | Writes `pipeline.yaml`, or the file you name. Never overwrites one | `--from`, `--to`: connectors; if left out, installed ones |
| `connectors [name]` | Lists the installed connectors and the ways each can read and write, or one in detail, with its limits and settings | `--json` |
| `install <connector>...` | Installs connectors, or other versions of them | `--dir` |
| `upgrade [connector]...` | Brings Elver and all installed connectors up to date, or only the ones you name | |
| `check <file>` | Reads the file, finds the connectors, reaches both ends, and has the source check every `where` | `--json` |
| `plan <file>` | Says how each stream would be loaded, and why | `--state`, `--json` |
| `preview <file> [stream]` | Shows rows of any source stream; without a name, the file's first one | `-n`, `--rows` (10) |
| `run <file>` | Loads. A stream that fails does not keep the others from loading | `--follow`, `--every` (10s), `--state`, `--json` |
| `status [file]` | One pipeline in detail, or all that ran from this directory | `--state`, `--json` |

## Following
`elver run orders.yaml --follow` stays, and loads what is new in rounds until it is stopped. A round is a run
like any other: it has the same commits and the same guarantees, and if `elver` is killed at any moment, the
next start carries on correctly. Only the two connectors stay between rounds, without a lock or a view of the
data, and are started anew every hour. A new column, or a new table with `streams: all`, is taken up by the next round.

- **`--every 10s`** is the least time from the beginning of one round to that of the next (`s`, `m` or `h`, at
  least `1s`). If a round took longer, or a source has more, the next one begins at once. A stream with much to
  load lets the others have a turn after that time.
- **It also decides how many files or versions the destination gets:** a folder of files gets new ones, and a
  Delta or Iceberg table a new version, with each round that found something. With the default that can be 8,640 a day, so
  for these take `--every 5m` or more.
- **Every stream must be able to go on,** with `read: resume` or a [cursor](pipeline-file.md#streams). A full
  read is refused, and so are standard input and output, programs, and destinations that keep no record.
- **With a cursor and `write: merge`,** the newest rows are read once more after they came, and then every 5
  minutes while there is no newer value. Rows that arrive late, or without a value, may take that long.
- **If only the position has moved,** as when other tables of the server change, it is saved after 5 minutes at
  the latest, or with the next rows. Until then the source keeps its log.
- **Trouble that may pass,** such as a lost connection, a server that restarts or a connector that died, is
  tried again after 1 s, then after twice as long each time, up to 60 s, and without an end. Streams without
  trouble go on meanwhile.
- **Anything else ends it,** such as wrong settings, a lost position, too many bad rows or a change of columns
  that does not fit. The other streams still finish that round. Then `elver` says what is wrong and ends with
  exit code 1, or 2 if it could not plan the round.
- **Limits are for each round,** `max_rejected` too.

Ctrl-C and SIGTERM end it as they end a run, but with exit code 0: a commit in progress is finished or undone.
If a commit gets no answer in time, a warning says so, and the next start reads from the destination how it ended.

## Stopping
Ctrl-C and SIGTERM stop a run in good order, within about two seconds. A second one quits at once, with exit code 130.
No connector is left running, and the next run carries on correctly either way. If `elver` itself is
killed, its connectors stop by themselves within five seconds.

## Pipes
`run` can read standard input and write standard output:
```sh
cat orders.csv | elver run load.yaml           # from: { csv: { path: "-" } }
elver run export.yaml | gzip > orders.csv.gz   # to: { csv: { path: "-" } }
```
[pipeline-file.md](pipeline-file.md#standard-input-and-output) says how, and what happens if a program in the
pipe stops early. `plan` needs a file as input, `check` never reads it, and `preview` uses it up.

A connector for files can also [run a program](pipeline-file.md#programs) in place of a file. `run`, `plan` and
`preview` run the one of a source once, and `check` never does. Only `run` starts the one of a destination.

## Exit codes
| Code | Meaning |
|---|---|
| 0 | Success, or `run --follow` was stopped |
| 1 | Something failed: a load, or reaching a system |
| 2 | Wrong command line, pipeline file or settings, or a missing connector. Nothing was loaded |
| 130 | Cancelled |

## Output
Results go to stdout; progress, warnings, failures and what connectors log go to stderr. On a
terminal, progress is one line that is redrawn, and results are tables with lines and color.
Elsewhere everything is plain text. `NO_COLOR` turns color off, and `TERM=dumb` the lines as well.

If `run` writes the rows themselves to stdout, with
[`path: "-"`](pipeline-file.md#standard-input-and-output), its result goes to stderr too, also with
`--json`.

If a system cannot be reached, a warning says why and when Elver tries again.

After an append by cursor, `run` says if rows with the newest value are not loaded yet, and why
(see [cursors](pipeline-file.md#streams)). A stream without new rows is then `nothing new` instead of
`up to date`, and `status` says it holds everything *before* that value.

`status` shows a run as `running`, `succeeded`, `failed`, `cancelled`, or `interrupted` if it was
killed. With `--follow`, each round that loaded something is a run in that list. The newest entry is
`following`, with the time of the last look and what is in the way, if anything, or `stopped`.

`run --follow` keeps one line on a terminal: the rows so far, when the last ones came, and what it is doing.
Elsewhere it writes a line for each round that loaded something, and none for the others. A warning that would
be the same in every round is repeated once an hour.

`--json` writes one document to stdout and no progress. `connectors`, `check`, `plan` and `run` have a `status`
(`succeeded`, `failed` or `cancelled`). A failure has `what`, `class`, `destination_changed` (`no`,
`yes` or `unknown`), `destination` (how that is known) and `next`. If nothing could be started,
failures are in `problems`; for a mistake in the file these have `file`, `line` and `column`
instead. Failures of single streams are in `streams[].failure`.

With `run --follow`, `--json` writes one line for each round that loaded something, like the document of a run
but with only the streams that had something new. The last line has the `status` `stopped` or `failed`. It has
the `rows` and the number of `rounds`, and what went wrong in `problems`.

Rows that wait are in `streams[].waiting` of `run`, with `column`, `value` and `certain`: `false` if
only the source can tell whether there are any. `plan` has `newest_may_wait`, and `status` has
`up_to`, where `inclusive` tells if rows with that very value are loaded. A run that is `following` has `looked_at`.

Of each stream, `plan` has the condition for its rows as `where`. `where_changed` tells if the last
load had another one, and `last_where` is that one, or null if it read all rows.

`connectors` has a list of `connectors`. Each has `read` and `write` with every mode as `supported`
and, if it is not, `why`, and its `source_settings` and `sink_settings`.

The value of a setting is never shown. Where a connector's message contains one, its name stands
there instead, as in `cannot open <path>`.

## Connectors
A connector is a program named `elver-connector-<name>`. It is looked for next to `elver`, then in
the directory `ELVER_CONNECTORS` names, then in `PATH`. If Homebrew installed `elver`, it is also
looked for where Homebrew links programs. The first one found is used.

## Installing connectors
```sh
elver install postgres duckdb     # the newest versions that work with this elver
elver install postgres@0.1.0      # a certain one, for example to go back
elver upgrade postgres            # only this connector
elver upgrade                     # elver and every installed connector
```
Connectors are installed next to `elver`, or where the one they replace is. Everything is downloaded,
compared with the checksums in the list of releases, and started once. Only then is it put in place, so
a failure changes nothing.

`elver upgrade` takes the newest Elver that **every** installed connector has a version for, and says
which connector holds a newer one back. It never goes to an older version. Connectors you built
yourself, if they are not in the list, are left alone.

Downloads come from GitHub. `HTTPS_PROXY` is respected, and `ELVER_BASE_URL` names a
[mirror](releasing.md#installing).

## Where things are
Relative paths in a pipeline file start at the directory the file is in, wherever you run `elver`.
The history is there too, in `.elver/state.db`; `--state` names another place. It is only a record:
deleting it never makes a load wrong. While a pipeline runs, a second run of it is
refused. It remembers the last 200 runs of each pipeline, and how far each stream is loaded.
