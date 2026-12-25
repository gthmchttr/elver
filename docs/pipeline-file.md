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
      max_rejected: 100           # bad rows tolerated; 0 unless you say otherwise
```
To take many streams, write `streams: all` (or `"*"`, **with** the quotes), or `public.*` for one
schema. Settings work there too (`- "*": { write: append }`), except `as`.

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
`public.orders`. It is then loaded into the destination's default schema.

The first dot splits schema from table. Put double quotes around a part that itself contains a dot:
`public."odd.name"`. If the whole line starts with a double quote, wrap it in single quotes:
`'"odd.schema".orders'`. No two streams may have the same destination name.

## `settings` and `name`
```yaml
name: nightly      # which saved state to use; the file name (without .yaml) if left out
settings:
  write: merge                  # for every stream that does not set its own:
  read: { cursor: updated_at }  # read, write, key, columns and max_rejected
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
