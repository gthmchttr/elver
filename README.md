# Elver

A fast, reliable tool for loading data from A to B. No server, no scheduler, no containers.

**Status:** early, version 0.0.1. It loads CSV files and DuckDB databases, in either direction.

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

- **One file is enough.** Elver chooses how to load each table and says why. Everything can be overridden.
- **Never half finished.** Rows, position and receipt become visible in one commit. After a crash, run it again.
- **Every error** says what failed, whether the destination changed, and what to do next.

## Build
```sh
(cd core && cargo build --release --locked)
(cd connectors/csv && cargo build --release --locked)
(cd connectors/duckdb && cargo build --release --locked)
```
Put `core/target/release/elver` and the `elver-connector-*` programs from each connector's `target/release` in one directory, and that directory in your `PATH`.

## What is where

| Path | What it is |
|---|---|
| `core/cli` | The `elver` command |
| `core/runner` | Plans and runs pipelines, and keeps their history |
| `core/config` | Reads pipeline files |
| `core/protocol` | Messages and data framing between the runner and connectors |
| `core/sdk` | What every connector is built on |
| `core/testkit` | The conformance suite every connector must pass, and test connectors |
| `connectors/` | One independent project per connector: `csv`, `duckdb` |
| `docs/cli.md` | The command, its output and exit codes |
| `docs/pipeline-file.md` | Everything a pipeline file can say |
| `docs/design.md` | Decisions and why |
| `docs/connectors.md` | How to build a connector, written for AI agents and people |

```sh
cd core && cargo test
```

## Licence

Either [MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE), as you prefer. Contributions are accepted under the same terms.
