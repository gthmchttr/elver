# The pipeline file

`elver init` writes one to start from, and `elver run` loads it. See [cli.md](cli.md).

A pipeline is one YAML file. This is enough:

```yaml
from: { postgres: { url: ${PG_URL} } }
to:   { duckdb: { path: warehouse.db } }
streams: [public.orders, public.customers]
```

Everything you leave out, Elver decides. Mistakes are reported all at once, with line and column,
and without repeating any value from the file.

## `from` and `to`
One connector each, with its settings. The connector checks them. One without settings can be just
its name: `to: duckdb`.

## `streams`
```yaml
streams:
  - public.orders                 # a name
  - public.customers:             # a name with settings, indented further
      as: crm.people              # the name in the destination (the whole name)
      read: { cursor: updated_at }  # or full (everything), or resume (what changed since last run)
      write: merge                # or append, or replace
      key: [tenant, id]           # one column or a list; replaces the source's key
      columns: [tenant, id, name] # load only these
      max_rejected: 100           # bad rows to allow; also a share like 2%, or all
      errors: true                # save bad rows in customers_errors
      from: { … }                 # settings of the two connectors, for
      to: { … }                   # this stream only
```
To take many streams, write `streams: all` (or `"*"`, **with** the quotes), or `public.*` for one
schema. Settings work there too (`- "*": { write: append }`), except `as`.

**`from` and `to` in a stream** take the connector's own settings, in place of those at the top:
```yaml
from: { csv: { path: exports } }
to: { parquet: { path: lake } }
streams:
  - all
  - orders:
      from: { delimiter: ";" }
      to: { partition_by: country, max_file_size: 256MB }
  - customers:
      from: { path: "crm/2025-*.csv" }  # all files found there are this stream
      to: { path: "crm/{stream}.parquet", compression: snappy }
```
- What a stream does not set stays as it is at the top. `null` returns a setting to its default.
- The most specific entry counts: a stream's name, then `schema.*`, then `all`.
- Bad rows of a stream are saved with its `to` settings.
- Settings of the connection, such as an address or a database file, are the same for all streams.
  `elver connectors <name>` shows which those are.

**`where` in `from`** loads only the rows for which a condition is true:
```yaml
from: { postgres: { url: ${PG_URL} } }
to: { duckdb: { path: warehouse.db } }
streams:
  - public.customers
  - public.orders:
      from: { where: "status = 'paid' AND total > 100" }
```
- It is written in the SQL of the source, which must be a database: `postgres`, `mysql`, `sqlite` or `duckdb`.
  The database itself applies it. A row for which it gives null is left out, as in any SQL.
- At the top it applies to every stream, and each of them needs the columns it names. A stream takes
  its own in place of that, or `where: null` to load all rows.
- `elver check` and `elver plan` have the database check it, and say what is wrong before anything
  moves. `plan` shows it, and also the one of the last load if that was another.
- **If you change it**, rows that were left out so far may lie behind the cursor. So `write: merge`
  reads everything again, and `write: append` refuses until you set the old condition back or drop
  the target. A `replace` needs nothing.
- **A row that stops matching stays in the destination** with `write: merge` or `append`, as it is
  not read any more. Only `replace` removes it. For the same reason, a condition that depends on the
  current time or on other tables needs a full read: a row that starts to match later has a cursor
  value that was passed already.
- It cannot be used for reading changes from Postgres (`read: resume`). Use a cursor, or read in full.
- Do not put secrets in it: `plan` shows it, and it is stored in the destination with the position.

A cursor is a column that only grows, such as an increasing id or the time of the last change. Each
run reads the rows above the highest value loaded so far.
- **Append waits before the newest value.** Unless the source keeps the column unique, more rows with
  that value may still arrive, so all rows with it are loaded once a higher value appears. `run`
  names the value when rows wait. To load them at once, use a cursor whose values are unique, or
  `write: merge` with a key.
- **Rows that arrive late, with a lower value than what is loaded, are missed.** Merge finds them if
  the cursor is a time and they are at most 5 minutes late. If that is not enough, read `full`.
- **Rows without a value** are read again on every run by merge. Append refuses them, as it could
  not tell which are already loaded.

A table's schema can be left out if only one table in the source has that name: `orders` finds
`public.orders`.

**Names in the destination** follow the source, unless you choose one with `as`:

| Source: Postgres | Postgres | DuckDB | SQLite | Files |
|---|---|---|---|---|
| `public.orders` | `public.orders` | `main.orders` | `orders` | `public.orders` |
| `sales.orders` | `sales.orders` | `sales.orders` | `sales_orders` | `sales.orders` |

- **The default schema** of the source becomes the default schema of the destination: `public` in
  Postgres, `main` in DuckDB.
- **MySQL and MariaDB** call a schema a database. The default one is the one in the URL.
- **SQLite has no schemas**, so any other schema becomes the start of the name.
- **Files** keep the full name, which `{stream}`, `{schema}` and `{table}` in a `path` can use.

The first dot splits schema from table. Put double quotes around a part that itself contains a dot:
`public."odd.name"`. If the whole line starts with a double quote, wrap it in single quotes:
`'"odd.schema".orders'`. No two streams may have the same destination name.

## Bad rows
A row that cannot be loaded exactly as it is, such as text in a column of numbers, is a bad row.
Without other settings, one is enough to fail the load, and the destination stays as it was.

| Setting | Meaning |
|---|---|
| `max_rejected: 100` | skip up to 100 bad rows of a stream, and report them |
| `max_rejected: 2%` | up to 2% of the rows |
| `max_rejected: all` | any number, even if no good row is left |
| `errors: true` | save them in `<stream>_errors`; up to 1000 unless `max_rejected` is set |
| `errors: "bad_{stream}"` | the same, under another name |

The limit is for the whole table, also if a load continues after a failure. Reading a whole table
in which every row is bad always fails, so that a mistake cannot empty the destination. Only
`max_rejected: all` allows that.

Each saved row has these columns:

| Column | Content |
|---|---|
| `id` | the same for the same bad row, whenever it is found |
| `run_id`, `rejected_at` | the run that found it, and when |
| `source`, `line` | the file or table, and the line or row in it, if it has one |
| `column_name`, `reason` | what is wrong |
| `raw` | the row as it was: the text of a CSV or JSON file, or a JSON object for databases and Parquet |
| `format`, `header` | `csv` or `json`, and what stands above the first row of a CSV file |

To correct and load them:
```sh
elver errors orders.yaml orders > fix.csv
```

- **Databases** save bad rows in the same commit as the good ones.
- **Files** cannot be changed together, so bad rows are written just before the data. If the load
  is interrupted between the two, a bad row may be there twice, but none is lost. A `replace` with
  `errors` takes one commit, whatever its size.
- **`replace`** also replaces the saved rows: they are always those of the table as it is.
- **`columns`** also applies to bad rows: what is not loaded is not saved.
- **A column of the destination that does not allow null** keeps its rule. Rows without a value for it
  are bad rows.
- **With `read: cursor` or `resume`**, a bad row is not read again unless it changes. Save bad rows
  there, or they are only counted.

Files that cannot be read to the end, such as one with a quote that is never closed, always fail.

## `settings` and `name`
```yaml
name: nightly      # which saved state to use; the file name (without .yaml) if left out
settings:
  write: merge                  # for every stream that does not set its own:
  read: { cursor: updated_at }  # read, write, key, columns,
                                # max_rejected and errors
  profile: large   # for the whole load: auto, small (one commit per stream)
                   # or large (resumes after a failure)
  parallelism: 8   # lanes at a time
  together: true   # read all streams from one moment and commit them at once
```

Streams that depend on each other, such as orders and their lines, belong together: with
`read: resume`, `together: true` makes every commit hold the changes of all of them up to the same
moment.

A pipeline finds its place by its name. If you rename the file or change `name`, `elver plan` says
that the target was last loaded under the old name; keep `name: <old name>` to continue where it
stopped. A pipeline that appends refuses to load until you do.

## Variables
`${PG_URL}` is replaced by the environment variable, and `${PG_HOST:-localhost}` falls back to
`localhost` if it is unset or empty. Write `$$` for a `$`. A variable that is not set, with no
fallback, is an error. A variable's content is always one value: it cannot add settings or lines.

A variable works for any setting: `port: ${PG_PORT}` becomes a number because the connector expects
one, and a password made only of digits stays text. A number typed straight into the file needs
quotes where text is expected: `password: "0123"`.

## YAML to know about
This is YAML 1.2: only `true` and `false` are booleans (`no` and `on` are text), and `010` is ten.
Quote a value to keep it text. Anchors (`&`), aliases (`*`), tags (`!`) and repeated keys are
refused.
