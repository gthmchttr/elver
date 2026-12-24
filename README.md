# Elver

A fast, reliable tool for loading data from A to B. No server, no scheduler, no containers.

**Status:** early. The protocol, the connector SDK and the crash-test harness exist. The runner and the real connectors do not yet.

| Path | What it is |
|---|---|
| `core/protocol` | Messages and data framing between the runner and connectors |
| `core/sdk` | What every connector is built on |
| `core/testkit` | Test connectors and cross-process tests |
| `connectors/` | One independent project per connector (none yet) |
| `docs/design.md` | Decisions and why |
| `docs/connectors.md` | How to build a connector, written for AI agents and people |

```sh
cd core && cargo test
```

## Licence

Either [MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE), as you prefer. Contributions are accepted under the same terms.
