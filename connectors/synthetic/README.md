# elver-connector-synthetic

A source that generates rows and a sink that discards them. For benchmarks, load tests and
pipeline smoke tests: the data does not matter, but its shape, size and repeatability do. The
same seed always makes the same rows, however many partitions read them.

```yaml
# Benchmark a destination with a million generated rows.
from: { synthetic: { rows: 1000000 } }
to:   { postgres: { url: ${PG_URL} } }
streams: [generated]

# Or measure a source without storing anything.
from: { postgres: { url: ${PG_URL} } }
to:   { synthetic: {} }
streams: [public.orders]
```

No feature is limited. The source reads whole tables, by cursor, and by resume, several streams
together; the sink appends, replaces, merges, deletes, alters, commits in chunks and commits
several targets together.

## The source

| setting | default | |
|---|---|---|
| `rows` | 1000 | rows to generate per stream |
| `seed` | 1 | the same seed makes the same rows |
| `columns` | below | columns to generate |
| `key` | `id`, else the first sequence column | columns that identify a row |
| `update_rate` | 0 | share of each resumed batch that updates earlier rows |
| `delete_rate` | 0 | share of each resumed batch that deletes earlier rows |

All of them can be set per stream in a stream's `from:` settings. Discover returns the streams
named there, or one stream called `generated`. A stream that was not named can still be read;
it gets the settings for all streams, and its name is part of the seed, so two streams do not
generate the same rows.

Without `columns`, a stream is `id` (int64 sequence, the key), `name`, `email`,
`amount decimal(12,2)`, `created_at timestamp` and `active bool`.

### Columns

```yaml
from:
  synthetic:
    rows: 100000
    seed: 42
    columns:
      - { name: id, type: int64, generate: sequence }
      - { name: email, type: text, generate: email }
      - { name: amount, type: "decimal(12,2)", generate: { uniform: [0, 1000] } }
      - { name: status, type: text, generate: { choice: [new, paid, shipped] } }
      - { name: created_at, type: timestamp, generate: { between: ["2025-01-01", "2026-01-01"] } }
      - { name: note, type: text, generate: words, null_rate: 0.1 }
```

Types are the usual ones: `bool`, `int16`, `int32`, `int64`, `float32`, `float64`,
`decimal(p,s)`, `numeric`, `text`, `binary`, `date`, `time`, `timestamp`, `timestamptz`,
`uuid`, `json`. A column is nullable when it has a `null_rate`, or when `nullable: true` says
so. Without `generate`, a type gets a sensible default (`id` is a sequence, text is words, a
timestamp falls in 2020–2026, and so on).

Generators:

| | |
|---|---|
| `sequence` | `start + step × row`; `{ sequence: { start: 100, step: 5 } }`. Dates, times and timestamps step in days or microseconds |
| `{ uniform: [from, to] }` | inclusive both ends; decimals are exact, never through a float |
| `{ between: [from, to] }` | the same, for dates, times and timestamps written as text |
| `{ choice: [a, b, c] }` | one of the values; `{ choice: { values: […], weights: [3, 1, 1] } }` weights them |
| `{ constant: value }` | the same value every row |
| `{ probability: 0.9 }` | bool, true with this probability |
| `uuid` | a deterministic version-4 uuid (text columns get its text form) |
| `binary` | 16 random bytes; `{ binary: { length: 64 } }` |
| `json` | a small object with the row number, a value and a label |
| faker kinds | `name`, `first_name`, `last_name`, `email`, `username`, `city`, `country`, `company`, `address`, `postcode`, `phone`, `job`, `words`, `sentence` — English data from the `fake` crate |

Mistakes are refused when the pipeline is checked, with the column named: an unknown generator,
a generator that does not make the column's type, a range that does not fit, duplicate columns,
names starting with `_elver_`.

Generation is a pure function of seed, stream name, row number, generation and column, so
partitions and parallelism never change the data. Batches are about 16,000 rows.

### Cursor reads

Bounds for a sequence or constant column are arithmetic. For any other cursor column the bound
is found by generating that one column for every row, so asking for bounds costs a scan of
`rows` values; the read itself then generates and filters. Windows follow the runner's rules
exactly, including nulls.

### Resume reads

Each resumed run generates the next batch of `rows` rows, with sequence ids continuing from the
last batch. From the second batch on, `update_rate` and `delete_rate` of the batch are instead
updates to and deletes of earlier rows, chosen deterministically and regenerated with the batch
number as a salt so their values change; a sequence column keeps its value, which is what makes
it usable as the key. Change lanes carry `_elver_deleted` and `_elver_seq` as usual.

The position carries the seed and a fingerprint of the columns, key and rates. Reading from a
position made under different settings fails as lost rather than generating different data
under the same ids; `rows` may change, it only sizes the next batch. A batch cut short by a row
limit continues where it stopped. An update may resurrect a row an earlier batch deleted: the
source keeps no record of deletions, by design.

## The sink

Rows are discarded as they arrive. What is kept is a state file — `.elver-synthetic.json` in
the working directory, or where `state:` points — holding per target the schema, the row
count, a checksum of row hashes, key hashes with the hash of the row under each, and commit
receipts. Never a row value. That is enough to apply every write mode across runs: append
adds, replace resets (visible only at its last chunk), merge upserts by key with inserts and
updates counted correctly, deletes remove by key, alter updates the stored schema, chunks
commit receipt by receipt, and several targets commit in one atomic replace of the state file.
Staged rows are invisible until commit, abort discards them, and the lock is a file lock freed
when the process dies. `lookup` resolves a commit whose outcome was unknown from the stored
receipts; status and `last_commit` are only ever the calling pipeline's. A corrupt state file
fails clearly and is never reset silently.

Two honest limits of keeping hashes instead of rows:

- Merge needs the keys of the rows already there. If an earlier load had no key, or a different
  one, merge refuses and says so; replace the target or delete the state file. Counts and keys
  are otherwise exact; the checksum of a row merged from only some of its columns is the hash
  of what was loaded, so it can differ from the hash of the whole row.
- Saved rows cannot be read back: the rejected rows the errors sink took are counted like any
  others, under their own target, but their values are gone.

`state: none` keeps the same state in memory only. Receipts then do not survive the process,
so a commit whose outcome was unknown cannot be looked up afterwards.

## Tests

The conformance suite cannot judge this connector: it seeds arbitrary rows into a source and
reads target rows back, and a generator/null pair can do neither. The checks it would make —
determinism across partitions and reruns, cursor and resume windows, read-together, every
write mode, chunk and commit-together atomicity, receipt lookup after a restart, alter,
`state: none` — are in `tests/synthetic.rs`, driving the connector through
`elver_testkit::driver` and verifying the sink through its state file.

Build and test from this directory:

```sh
cargo test --locked
```
