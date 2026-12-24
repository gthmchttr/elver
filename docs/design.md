# Elver design

## Goal
Move tables from a source to a destination very fast, without ever leaving the destination or the sync state wrong. First connectors: CSV, JSON, Postgres, SQLite, DuckDB, each as source and sink.

**Out of scope for v1:** scheduling, DAGs, a UI, transforms, change data capture, object storage, Windows.

## Shape
The runner (`elver`) starts one source and one sink program. It controls both over stdin/stdout and holds state. Data goes directly from source to sink over Unix sockets, as Arrow IPC streams.

| Decision | Why | Rejected |
|---|---|---|
| Connectors are separate programs | Independent builds, releases and dependency versions; a crash is contained | One binary (couples everything); shared libraries (unsafe ABI, a crash kills the runner) |
| Arrow IPC over sockets | ~17M rows/s per lane on TPC-H rows, against ~2.7M for DuckDB writes on 4 lanes | JSON or row formats |
| Sockets with a small memory-bounded queue (**not built yet**) | Without it, one lane was ~27% slower: source and sink took turns waiting | Shared memory: same load time, needs `unsafe` and crash cleanup |
| One full-control SDK | Covering every scenario at full speed matters more than an easy start | A second, simplified connector API |
| Plain threads in the SDK | Most connector work blocks | Async traits |
| One repository, no shared connector workspace | One place to change the protocol, no shared builds | A repository per connector, for now |

Rules that keep one repository workable: every connector has its own lockfile, version and release; it depends on a published SDK version; CI builds only what changed; a connector index maps names to locations, so a connector can move out later.

## The rule everything serves
Nothing becomes visible, and no cursor advances, until one atomic commit in the destination covers the data, the state and a receipt.

1. The sink locks the target, and only then is state read.
2. The source fixes one snapshot. Cursor bounds and all partitions come from it.
3. The runner computes the window. Connectors never do.
4. Lanes run in parallel into staging.
5. The sink commits, refusing if row counts disagree or any lane failed.
6. The runner records the result in its own database.

- **Crash is not end-of-data.** Each lane ends with an explicit trailer holding the row count.
- **Unknown commit.** If the sink dies while committing, retake the lock and look up the receipt. Never retry blindly.
- **Orphans.** A connector stops when its runner disappears.

## State
SQLite by default: cursors, run history, chunk progress. It cannot commit together with the destination, so the destination keeps a small `_etl_commits` receipt table, and files keep receipts in a manifest. The receipt decides after a crash. Turning receipts off is allowed, but a crash can then duplicate appended rows.

## Guarantees
A rerun after a crash neither duplicates nor loses rows in the selected window.

| Sink | Replace | Append | Merge |
|---|---|---|---|
| Postgres, DuckDB, SQLite | yes | yes | yes |
| CSV/JSON directory | yes | yes, as new files | refused |
| CSV/JSON single file | yes | refused | refused |

**Known gap:** a row that commits late with an older cursor value can be missed. Merge re-reads a lookback (default 5 minutes). Only a full refresh closes the gap completely.

**Append with a non-unique cursor** holds back rows tied on the newest value until a newer value appears.

## Load profiles
- `small`: one commit per table; restart on failure.
- `large`: atomic chunks; continue after the last finished one. Needs an indexed key or cursor. Replace still appears all at once, at the end. A resumed full refresh mixes two points in time, so restarting instead is an option.
- `auto`: picks `large` from about 10 GB, to be tuned by benchmarks.

## Data rules
- A bad row fails the run. Quarantine is opt-in, with limits.
- Lossy conversions need explicit permission. Postgres `numeric` without precision becomes exact text.
- Nested JSON and Postgres arrays travel as JSON text in v1.
- Merge always deduplicates in core. DuckDB silently keeps the *first* duplicate in a batch; Postgres raises an error.

## Connector notes
- **CSV:** own tokenizer, because `""` and an empty field must differ. Parallel splitting by quote parity, verified at each boundary.
- **Postgres (15–19, direct connection):** binary `COPY`. Append is one direct `COPY` in the committing transaction. Replace loads a logged table and swaps it by rename, unless views, grants or foreign keys depend on the target (a rename leaves views reading the old table); then truncate and insert. Merge uses unlogged staging, whose count is checked inside the commit because it is emptied by a server crash.
- **SQLite:** one writer, one transaction.
- **DuckDB (2.x):** parallel appends to staging, then one transaction. One process may hold a file, so it cannot be both source and sink in a run.

## Scenarios the interface cannot express yet
To settle before protocol 1.0, because each one changes the contract:

1. **Change data capture:** rows carry no insert/update/delete marker, and merge cannot delete.
2. **Opaque positions:** a cursor must be a typed value with a known maximum. Log positions and API page tokens are neither.
3. **Commit acknowledgement:** a source is never told that its data was committed, so it cannot safely release a replication slot or queue message.
4. **Several tables in one snapshot:** each stream opens its own, so related tables can be from different moments.
5. **Settings description:** a connector cannot tell the runner which settings it accepts.

## Plan
| Phase | Work |
|---|---|
| 0 | Protocol, SDK contracts, fake connector, CI (**done**) |
| 1 | SDK helpers · runner and SQLite state · full testkit |
| 2 | CSV · DuckDB |
| 3 | Postgres · SQLite · JSON |
| 4 | Large profile everywhere · benchmarks · crash soak · docs |

**Release gate:** 1,000 random crashes per sink with no mismatch; CSV → DuckDB within 25% of DuckDB's own fastest load on the same machine; at least 1.5M rows/s CSV → Postgres append and 1.2M CSV → SQLite on a 4-core machine; process overhead under 5%.
