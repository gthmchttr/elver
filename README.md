# Elver

A fast, reliable tool for loading data from A to B. No server, no scheduler, no containers.

**Status:** early, version 0.2.1. It loads CSV, JSON, fixed-width, logfmt, Parquet, Arrow, Avro and Excel files, Delta Lake and Apache Iceberg tables, and ClickHouse, DuckDB, MySQL, MariaDB, Postgres, SQL Server and SQLite databases, in any direction. The files may also be in [RustFS or MinIO, or, in beta, in S3, Google Cloud Storage or Azure, or on the web](docs/pipeline-file.md#storage-files-in-object-stores-and-on-the-web), or be [what a program prints or gets](docs/pipeline-file.md#programs). From MySQL, MariaDB, Postgres and SQL Server it can also follow changes. It also reads [web APIs](docs/pipeline-file.md#web-apis): exchange rates, public and school holidays, weather and, in beta, with a description any other that answers in JSON.

```yaml
# orders.yaml
from: { csv: { path: orders.csv } }
to:   { duckdb: { path: warehouse.db } }
streams: all
```

```sh
elver plan orders.yaml   # what it would do, and why
elver run orders.yaml    # load
```
From a table with a cursor or a log of changes, [`elver run --follow`](docs/cli.md#following) goes on loading what is new.

- **One file is enough.** Elver chooses how to load each table and says why. Everything can be overridden.
- **Never half finished.** Rows, position and receipt become visible in one commit. After a crash, run it again.
- **Every error** says what failed, whether the destination changed, and what to do next.

## Install
```sh
curl -fsSLO https://github.com/gthmchttr/elver/releases/latest/download/install.sh
sh install.sh csv duckdb     # elver and the connectors you need
```
For [Linux and macOS](docs/releasing.md#where-it-runs), on x86-64 and ARM64. Later, `elver install postgres` adds a connector and `elver upgrade` brings everything up to date.

## Build
```sh
(cd core && cargo build --release --locked)
for c in csv json lines parquet delta iceberg arrow avro excel clickhouse duckdb kafka mysql postgres sqlite sqlserver rest frankfurter nager open-meteo openholidays nws; do (cd connectors/$c && cargo build --release --locked); done
```
On a Mac this needs the command line tools: `xcode-select --install`.

Put `core/target/release/elver` and the `elver-connector-*` programs from each connector's `target/release` in one directory, and that directory in your `PATH`.

## What is where

| Path | What it is |
|---|---|
| `core/cli` | The `elver` command |
| `core/runner` | Plans and runs pipelines, and keeps their history |
| `core/config` | Reads pipeline files |
| `core/protocol` | Messages and data framing between the runner and connectors |
| `core/sdk` | What every connector is built on |
| `core/files` | What connectors for files have in common |
| `core/avro` | Rows of Avro, for its files and for Kafka |
| `core/cloud` | RustFS and MinIO; in beta: S3, Google Cloud Storage, Azure and web addresses |
| `core/lake` | What connectors for tables made of Parquet files have in common |
| `core/web` | Web APIs, each read from a description |
| `core/testkit` | The conformance suite every connector must pass, and test connectors |
| `core/testkit-cloud` | Tests of the file connectors in object stores and on the web |
| `connectors/` | One independent project per connector: `csv`, `json`, `lines`, `parquet`, `delta`, `iceberg`, `arrow`, `avro`, `excel`, `clickhouse`, `duckdb`, `kafka`, `mysql`, `postgres`, `sqlite`, `sqlserver`; only to read: `frankfurter`, `nager`, `open-meteo`, `openholidays`, `nws`, and in beta `rest` |
| `docker/` | The Docker images and their test |
| `docs/cli.md` | The command, its output and exit codes |
| `docs/pipeline-file.md` | Everything a pipeline file can say |
| `docs/design.md` | Decisions and why |
| `docs/releasing.md` | How a release is made and installed |
| `docs/connectors.md` | How to build a connector, written for AI agents and people |

```sh
cd core && cargo test
```

### Test coverage

CI fails if the tests run less than 90% of the lines of `core` or of any connector. It measures what a change touches, and everything once a night. To measure it yourself:

```sh
rustup component add llvm-tools
tools/get-cargo-llvm-cov.sh ~/.cargo/bin
python3 tools/coverage.py                          # everything; needs ELVER_TEST_POSTGRES, ELVER_TEST_MYSQL, ELVER_TEST_SQLSERVER, ELVER_TEST_CLICKHOUSE and ELVER_TEST_KAFKA, see connectors/index.toml
python3 tools/coverage.py measure csv              # or only what you changed
python3 tools/coverage.py report
python3 tools/coverage.py missing core/files/src/sink.rs   # the lines no test ran
```

Code in the programs that tests start counts, tests themselves do not, and `core` counts what the tests of the connectors run too. Test what a user or a caller relies on, and leave a line uncovered rather than write a test that checks nothing.

## Licence

Either [MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE), as you prefer. Contributions are accepted under the same terms.
