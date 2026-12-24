# Elver

A fast, reliable tool for loading data from A to B. No server, no scheduler, no containers.

**Status:** early. The protocol, the connector SDK and the crash-test harness exist. The runner and the real connectors do not yet.

| Path | What it is |
|---|---|
| `core/protocol` | Messages and data framing between the runner and connectors |
| `core/sdk` | What every connector is built on |
| `core/testkit` | Fake connector and cross-process crash tests |
| `connectors/` | One independent project per connector (none yet) |
| `docs/design.md` | Decisions and why |

```sh
cd core && cargo test
```
