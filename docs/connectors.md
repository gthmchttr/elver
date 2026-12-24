# Building a connector

Written for AI agents, and useful to people. Read `core/sdk/src/traits.rs` first: it is the contract. `core/testkit/src/bin/elver-connector-ledger.rs` is a small working example of nearly everything.

## Rules
1. **One project per system** in `connectors/<name>/`, with its own `Cargo.lock`, building one program, `elver-connector-<name>`, that is both source and sink.
2. **Support every `Feature`.** If the system makes one impossible, declare it with `Capabilities::limit` and a reason a user would understand. Being hard, slow or unfinished is not a reason.
3. **Describe every setting** with a type, a default where a sensible one exists, and one line of help. Mark passwords, tokens and URLs containing them `secret()`.
4. **Never write to stdout.** It carries the protocol. Log to stderr, without secrets or row contents.

## Source
- `open` fixes one consistent view of all requested streams. Every partition reads from it.
- Partitions are disjoint, cover everything requested, and are safe to read at the same time.
- Return `Ok` from `read` only if every row was sent or rejected. Never skip a row silently.
- For changes: complete rows only, one sequence per stream, higher means later. A changed key is a delete plus an upsert.
- If a position is no longer available, fail with `PositionLost`. Never continue from the nearest one.
- `acknowledge` may be repeated or late, and may carry an older position.

## Sink
- `lock` is exclusive, is freed when the process dies, and clears staging left by dead runs.
- Nothing staged is visible to readers before `commit`.
- `commit` applies data, state and receipts of all targets in one atomic step, and counts staged rows inside it.
- If the connection drops during `commit`, return `CommitUnknown`. Any other error promises that nothing changed.

## Errors
The class decides what the runner does, so choose it carefully: `Transient` is retried, `BadData`, `Config` and `Schema` are not. Say what failed and what the user can do about it.

## Speed
- Use the system's bulk path (`COPY`, appenders), not row-by-row statements.
- Build Arrow batches of about 8,000–64,000 rows straight from the source format.
- Register `Cancel::on_cancel` for every blocking native call.
- Measure time, CPU and peak memory against the system's own loader.

## Done means
Every feature not declared as a limit passes the testkit, including crashes at every step, and CI is green.
