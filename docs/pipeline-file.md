# The pipeline file

`elver init` writes one to start from, and `elver run` loads it, once or, with
[`--follow`](cli.md#following), whenever there is something new. See [cli.md](cli.md).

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
- It is written in the SQL of the source, which must be a database: `postgres`, `mysql`, `sqlserver`, `clickhouse`, `sqlite` or `duckdb`.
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
- It cannot be used for reading changes (`read: resume`). Use a cursor, or read in full.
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
  Postgres, `main` in DuckDB, `dbo` in SQL Server.
- **MySQL, MariaDB and ClickHouse** call a schema a database. The default one is the one in the URL.
- **Kafka has no schemas**. A table becomes a topic with its whole name, such as `public.orders`.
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
| `raw` | the row as it was: the text of a CSV, JSON, fixed-width or logfmt file, or a JSON object for databases, Parquet and Excel |
| `format`, `header` | `csv`, `json`, `fixed` or `logfmt`, and what stands above the first row of a CSV file |

To correct and load them:
```sh
elver errors orders.yaml orders > fix.csv
```

- **Databases** save bad rows in the same commit as the good ones.
- **Files and Kafka topics** cannot be changed together, so bad rows are written just before the data. If the load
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

## `storage`: files in object stores and on the web
The connectors `csv`, `json`, `lines`, `parquet`, `delta`, `arrow`, `avro` and `excel` read and write these addresses in `path`, and nothing else
in the pipeline changes. `iceberg` learns the address of a table from its catalog.
```yaml
from: { csv: { path: "s3://acme-lake/raw/orders/*.csv.gz" } }
to:   { parquet: { path: gs://acme-warehouse/orders } }
```
**RustFS and MinIO** are tested as they are. **The clouds and web addresses are beta**: tested only on
servers that act like them, not on the services themselves. `elver plan` says so too.

| Store | Address |
|---|---|
| S3, and servers that speak like it | `s3://bucket/folder` |
| Google Cloud Storage | `gs://bucket/folder` |
| Azure | `az://container/folder`, or `abfss://container@account.dfs.core.windows.net/folder` |
| Web, only to read | `https://example.com/data.csv` |

Credentials are found where the tools of each cloud keep them, so often there is nothing to set.
What there is goes into `storage`, by address. The longest one that fits a path counts, and it is used
alone, not mixed with shorter ones:
```yaml
storage:
  s3://acme-lake:
    region: eu-central-1
  s3://partner/exports:       # one folder with keys of its own
    access_key_id: ${PARTNER_ID}
    secret_access_key: ${PARTNER_KEY}
  gs://acme-raw:
    credentials: /etc/keys/elver.json
  az://sales:
    account: acmesales
    account_key: ${AZURE_KEY}
```

| Store | Settings |
|---|---|
| S3 | `region`, `endpoint`, `access_key_id`, `secret_access_key`, `session_token`, `profile`, `role` |
| Google | `credentials` (path of a file), `endpoint` |
| Azure | `account`, `account_key`, `sas_token`, `tenant_id`, `client_id`, `client_secret`, `endpoint` |
| Web | `headers`, `query`, `allow_http` |

**Credentials** come from the first of these that has any: `storage`, the environment variables that
the tools of the cloud use, and the identity of the machine or container. The profiles of AWS need its
command line tool. Never put keys into a path: Elver refuses such addresses.

**RustFS** and **MinIO** need the address of the server and its keys. The connection is only
unencrypted if the address says `http://`:
```yaml
storage:
  s3://lake:                          # RustFS
    endpoint: http://rustfs.internal:9000
    access_key_id: ${RUSTFS_ACCESS_KEY}
    secret_access_key: ${RUSTFS_SECRET_KEY}
  s3://archive:                       # MinIO
    endpoint: https://minio.internal:9000
    access_key_id: ${MINIO_USER}
    secret_access_key: ${MINIO_PASSWORD}
```
Buckets are addressed as `http://rustfs.internal:9000/lake`, so no names have to be set up for them.
If the server was given a region, set `region` too.

**Cloudflare R2** is the same, with `endpoint: https://<account>.r2.cloudflarestorage.com` and
`region: auto`.

**A web address** is one file, without patterns. A login goes into `storage`, and is only sent to that
server, also if it passes the request on to another:
```yaml
storage:
  https://example.com/exports:
    headers: { Authorization: "Bearer ${TOKEN}" }
```
- `http://` addresses need `allow_http: true`, as anybody on the way can read and change the data.
- If the server cannot send parts of a file, it is read in one lane from front to back.
- If the server says neither the version nor the time of a file, Elver may not notice that it changed
  while it was read. It compares the size, if the server says it, and the first megabyte, no more.
- The stream has the name of the file: `https://example.com/data.csv` is `data`. If the address does
  not end in a file name, set `stream`.
- Parquet needs parts of a file, so without them it can have up to 32 MB. An Excel workbook is read whole, so the same limit is the one that matters there.

**A Google Sheet** can be loaded if it is published: in the sheet, choose File, Share, Publish to web,
one sheet, and CSV. Anybody who has that address can read the sheet.
```yaml
from:
  csv:
    path: "https://docs.google.com/spreadsheets/d/e/<id>/pub?gid=0&single=true&output=csv"
    stream: budget
```

### What is different from files on this machine
- **Several files are not one step.** A load is complete or not there for Elver, whatever happens. But
  other programs that list the folder see its files appear one after another, usually within seconds.
  With `write: replace` they see old and new files together for that time, and rows twice. After a
  crash it lasts until the next run, which finishes it first. One file for one other is a single step.
- **File names** end in eight more characters, like `orders-000001-5f3a9c21.csv`.
- **What a load needs to know** is in `.elver` beside the target, as on disk. Do not delete it.
- **Two runs cannot load the same target.** A run that was killed on another machine keeps the target
  until its lock runs out, about a minute.
- **A file that changes** while it is read fails the load. A file on disk that was replaced can still
  be read, but one in a bucket is gone.
- **Uploads that a killed run left behind** are not visible, but cost as much as the data. The next run
  removes them. Also set a rule in the bucket that deletes unfinished uploads after 7 days.
- **A single file loaded in several chunks** is put together at the end, which moves its data through
  this machine twice.
- **A row of a CSV file of more than 8 MB** can make a plain file fail that is read in several parts. The
  message says to set `parallelism: 1`.

`storage` without a connector that uses it is an error.

## Web APIs
Only as a source: [`frankfurter`](../connectors/frankfurter/README.md) for exchange rates, [`nager`](../connectors/nager/README.md) for public holidays, [`openholidays`](../connectors/openholidays/README.md) for public and school holidays, [`open-meteo`](../connectors/open-meteo/README.md) for weather, [`nws`](../connectors/nws/README.md) for US weather and alerts, and [`rest`](../connectors/rest/README.md) for any other API that answers in JSON, which is beta:
```yaml
from:
  rest:
    url: https://api.example.com/v1
    login: { bearer: "${TOKEN}" }
    limit: 60/min
    streams:
      orders:
        path: /orders
        rows: data                      # where the rows are in an answer
        pages: { link: links.next }     # where the address of the next page is
        params: { after: "{since}" }
        since: { field: id }            # an id that only grows
        key: id
        columns: [{ id: bigint }, { total: numeric }, { city: { type: text, at: address.city } }]
to: { duckdb: { path: shop.db } }
streams:
  - orders: { read: resume }
```
With `read: resume`, each run loads what is new. For rows of days that is every day that is over, and
a place, currency or other part that is added later gets its whole history. With `write: merge`, the last
days can be read again, for values that were corrected. Without `read: resume`, everything is read in
full and replaces the target.

A server may ask Elver to wait, and it does. If that takes more than five minutes, the run ends and says
when to try again; what was committed stays.

## Standard input and output
With the connectors `csv`, `json`, `lines`, `parquet`, `arrow`, `avro` and `excel`, `path: "-"` means what a shell pipes in or out. The
quotes are needed.
```sh
cat orders.csv | elver run load.yaml           # from: { csv: { path: "-" } }
elver run export.yaml | gzip > orders.csv.gz   # to: { csv: { path: "-" } }
```
A file that is really called `-` is `./-`.

**Reading.** Standard input is one stream, called `stdin`. `stream` gives it another name:
```yaml
from: { csv: { path: "-", stream: orders } }
to: { duckdb: { path: warehouse.db } }
streams: [orders]
```
- What comes in is first copied to a temporary file, which needs room for all of it. `TMPDIR` names
  another folder for that. So all settings work, it is read in parallel, and a retry reads it again. With
  `elver run load.yaml < orders.csv`, the file is read directly.
- **A program that dies looks as if it had finished.** In `export | elver run load.yaml`, Elver only sees
  that no more is coming, and loads what there was. `set -o pipefail` makes the script fail, but only after
  the load has been committed. If that matters, write a file first and load it if that worked:
  `export > orders.csv && elver run load.yaml`. Only input without a single byte is refused.
- There is no position to continue from, so `read` must be `full`, or a cursor column. `write: append`
  with `read: full` adds everything that comes in, with every run.
- `elver plan` does not read from a pipe, as the run after it would find nothing. Give it the file:
  `elver plan load.yaml < orders.csv`. `elver check` never reads standard input, so it does not look for the
  streams and columns in it. `elver preview` reads it, and what it read from a pipe is gone.

**Writing.** One stream, with `write: replace`, which is the default.
- Nothing is written before the load is complete, so a load that fails writes nothing. Until then the rows are in a
  temporary file.
- Whatever is there already stays: `>>` adds to a file.
- Everything Elver has to say goes to stderr, also with `--json`.
- Nobody can ask standard output what arrived, so Elver writes to it at most once. If the reader stops early, as
  `head` does, or something dies in the middle, the run fails and says that the outcome is unknown. Check what arrived
  before you run it again, because every run sends all rows.
- `errors`, `profile: large`, `partition_by`, `max_file_rows` and `max_file_size` are refused.

## Programs
With the same connectors, `run` takes the place of `path`: Elver runs a program and loads what it prints, or gives it
the rows. It is a list of the program and its arguments, and no shell takes part unless you name one.
```yaml
from: { json: { run: [gh, api, /repos/x/y/issues], stream: issues } }
to: { csv: { run: [./load.sh], env: { TOKEN: "${TOKEN}" }, timeout: 10m } }
streams: [issues]
```
| Setting | Meaning |
|---|---|
| `run` | the program and its arguments. It starts in the folder of the pipeline file, as all paths in it do. Write `$$` for a `$`, as everywhere in this file |
| `env` | variables for the program, on top of those Elver has. Every value of three or more characters, except `true` and `false`, is secret: messages, logs and the run database show `***` in its place |
| `timeout` | how long it may take, like `90s`, `10m` or `2h`. No limit unless set |

If the program fails, the message has the end of what it wrote to standard error. The values of `env` and the arguments
are hidden there, as they are written. A program that changes a secret first, such as by encoding it, can still show it.

**Reading.** The output is one stream, called `output` unless `stream` names it. A source runs one program.
- Nothing is read before the program has ended with exit code 0. Any other end, a timeout or an empty output is an
  error, nothing is loaded, and the program is not run again by itself.
- The output is kept in a temporary file, which needs room for all of it. `TMPDIR` names another folder for that. So
  all settings work, it is read in parallel, and a retry reads the same again.
- `elver run`, `elver plan` and `elver preview` each run the program once. `elver check` only looks whether it is there.
- There is no position to continue from, so `read` must be `full`, or a cursor column, as for standard input.
- If the program leaves something running that keeps the output open, Elver waits five seconds and then fails, because
  more might have come.

**Writing.** One stream for each program, with `write: replace`, which is the default. What that does to earlier rows is
up to the program.
- The program starts at the commit, when all rows are in a temporary file, and that file is its standard input. It never
  gets only some of the rows. What it prints is dropped.
- Exit code 0 is success, whether it has read everything or not.
- It runs at most once, by `elver run` only. If it fails, takes too long or dies, the run fails and says that the
  outcome is unknown, as nobody but the program knows what it did. If it cannot be started, nothing was done.
- `errors`, `profile: large`, `partition_by`, `max_file_rows` and `max_file_size` are refused.

After a cancel or a timeout the program and everything it has started get SIGTERM, and SIGKILL if they do not stop. That
also happens if Elver is killed. A program that has left its process group, as with `setsid`, is not reached.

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
