# elver-connector-kafka

Loads topics of Apache Kafka 3.9 and newer into tables, and tables into topics.

> **Whoever reads topics that Elver writes must set `isolation.level=read_committed`.**
> Kafka's own default is `read_uncommitted`. Such a reader also gets rows of loads that failed, and
> gets them again when the load is repeated. Nothing on the side of the writer can prevent that.

```yaml
from:
  kafka:
    brokers: kafka1:9092,kafka2:9092
    user: elver
    password: ${KAFKA_PASSWORD}
    value: json
to: { postgres: { url: "${PG_URL}" } }
streams:
  - orders: { read: resume, write: append }
```

```yaml
from: { postgres: { url: "${PG_URL}" } }
to: { kafka: { brokers: "kafka1:9092", partitions: 6, replication: 3 } }
streams:
  - public.orders: { as: orders, key: id, write: merge }
```

A run reads what is there when it begins, and ends. Run it as often as you need new rows, or let
[`elver run --follow`](../../docs/cli.md#following) go on. Each of its rounds takes the sample
again, and leaves about 4 KB of memory behind for a topic with 3 partitions, as the `rdkafka` library
does not free a little of each client. With `--every 10s` that is some 35 MB a day for such a topic, so
follow many of them with a longer time, or start it again now and then.

## Connection

| Setting | |
| --- | --- |
| `brokers` | one or more servers, like `kafka1:9092,kafka2:9092` |
| `user`, `password` | log in with SASL |
| `sasl` | `plain` (default), `scram-sha-256` or `scram-sha-512` |
| `tls` | on with a user, off without, unless you set it |
| `ca_cert` | PEM file of the authority to trust; default: those of the system |
| `client_cert`, `client_key` | PEM files to log in with a certificate |
| `prefix` | only topics that begin like this; streams are called by the rest of the name |

With `prefix: prod.` the stream `orders` is the topic `prod.orders`, on both sides.

## Reading

`read: full` loads all rows that the topic has. `read: resume` loads those that came since the last
run; the position is kept in the destination, and nothing is stored in Kafka. Each partition is read
up to the last offset that no open transaction holds back. Rows of transactions that were aborted
are never read.

| Setting | |
| --- | --- |
| `value` | what values are written in, see below; default `raw` |
| `changes` | `true`: the topic is a table, see below |
| `types` | types of columns, like `{total: "decimal(12,2)"}` |
| `key` | names of the key columns |
| `sample_rows` | rows to work out the columns of JSON from; default 10000, 0 for all |
| `registry` | address of the schema registry, like `https://host` |
| `registry_user`, `registry_password` | name or API key, and password or secret |
| `allow_http` | allow a registry without encryption |

**`value: raw`** gives each message as it is: `key`, `value`, `headers` (JSON), `partition`,
`offset`, `timestamp`. `key` and `value` are binary; `types: {value: text}` or `json` changes that.

**`value: json`** makes a column of each field of the object. The columns are worked out from the
first and last rows of each partition, or set in `types`. Once a topic was read with `read: resume`,
its columns stay, and only get wider types or new ones beside them. The key of the message is not
loaded; use `changes` or `raw` for that.

**`value: avro`** and **`value: json_schema`** take the columns from the newest schema that the
registry has for the topic, under `<topic>-value`. Values may be written with older schemas of it.
Schemas that refer to others are refused.

**`value: protobuf`** is refused: its schemas have to be compiled. `raw` loads the bytes.

A message that does not fit is a [bad row](../../docs/pipeline-file.md#bad-rows), with its partition
and offset.

### Topics that are tables

With `changes: true`, the key of a message is the key of a row, its value is the row as it is now,
and a message without a value deletes the row. This is what a compacted topic holds.

- `read: resume` with `write: merge` keeps the destination like the topic, deletions included. With
  `write: append` every change is a row, with `_elver_deleted` and `_elver_seq`.
- `read: full` gives the rows as they are now. It reads the topic twice, and needs memory for the
  keys.
- The columns of the key come from the key if it is an object. If it is a single value, give it a
  name with `key`.
- A key must always be in the same partition, which is so for every usual client.

### When a load has to start again

`resume` says that the position is lost, and that the topic has to be loaded in full, if

- rows expired that were never loaded. Load more often than the topic forgets;
- the topic was deleted and made anew, or belongs to another cluster;
- with `changes: true`, partitions were added: a key may have moved, and then nobody knows which of
  its changes is the last.

## Writing

Each row is a message with a JSON object as its value. Its key is a JSON object of the key columns,
if the stream has a key.

- **`write: append`** adds the rows.
- **`write: merge`** needs a topic with `cleanup.policy=compact`, and writes the last row of each key
  that is in the load. A deleted row is a message without a value. A merge replaces whole rows, so
  it is refused if the topic has columns that are not loaded any more.
- **`write: replace`** is refused. A topic is a log: it cannot be emptied and filled in one step.

| Setting | |
| --- | --- |
| `partitions`, `replication` | for topics that are created; default: what the server is set to |
| `compression` | `lz4` (default), `zstd`, `snappy`, `gzip` or `none` |
| `transaction_timeout` | seconds until Kafka gives up a transaction; default 900 |

A topic that does not exist is created, compacted if you merge. One that exists is left as it is.
Avro is not written: it would mean to register schemas, and so to decide for all readers of the
topic what may change.

### What is guaranteed

Every chunk is one transaction, together with its receipt in the topic `_elver_<topic>`. So for a
reader with `read_committed`, no row is there twice and none is missing, whatever dies and when.
Elver creates that topic. Do not write to it, and do not delete it: an append would begin again.

- **One run at a time.** A second run of the same pipeline shuts out the first, which then fails
  without having changed anything more.
- **A run that is killed** leaves its transaction open. Until the next run of the pipeline, or until
  `transaction_timeout` is over, readers with `read_committed` wait at that place, also for the rows
  of others.
- **A chunk must fit into `transaction_timeout`.** The server allows 900 seconds; for more, raise
  its `transaction.max.timeout.ms` too.
- **Streams are committed one by one**, so `together: true` is refused.

The user needs the rights to read, write, describe and create the topics and those named
`_elver_…`, to describe the configuration of the topics, and to write and describe the transactional
ids that begin with `elver.`.

## Tested with

Apache Kafka 3.9 and 4.4, on every change. By hand: Redpanda.

librdkafka, zstd, zlib and OpenSSL are linked into the program. Building it needs CMake, a C++
compiler and Perl.
