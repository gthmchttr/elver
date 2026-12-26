# Releasing

Elver and every connector have a version and releases of their own. A release of Elver has the tag
`v0.2.0`, one of a connector `postgres-v0.1.1`.

## Making a release
1. Raise the version in the `Cargo.toml` of what you release: `core/cli` for Elver, or
   `connectors/<name>`. Only the project owner decides versions. Run a build so that `Cargo.lock` follows.
2. Wait until **CI** and **Connectors** have passed on `main`.
3. On GitHub, open **Actions**, **Release**, **Run workflow**, choose what to release, and start it on
   `main`. `all` releases every version that has no release yet, each on its own.
4. It tests, builds, tries the result and creates a **draft** release. A connector runs its own tests,
   Elver those of every connector.
5. Read the draft, then publish it. That makes the tag, builds the Docker image and adds the release
   to the [list](#the-list-of-releases) that `elver install` reads. Until then nobody can download it.

It refuses a version that has a tag already, and a commit whose checks on `main` did not pass. If a
check was still running, re-run the failed job when it is done. To redo a release, delete the draft
and start again. Pushing a tag does nothing. If Elver and connectors are published together, Elver
comes first: an image of a connector is tried with a published Elver.

**A fix in `core/protocol`, `core/sdk` or `core/files`** reaches a connector with the next release of
that connector.

**After a change of the protocol** release Elver first, then the connectors. `elver upgrade` keeps
people on the Elver that all their connectors work with, until the last one has followed.

A pull request that changes the workflow, `install.sh`, `docker/` or `tools/` builds and tries Elver,
CSV and DuckDB, but creates no release.

## What is in it
| File | Content |
|---|---|
| `<program>-<version>-<target>.tar.gz` | The program, its README, both licences and `THIRD-PARTY-LICENSES.txt` |
| `SHA256SUMS` | Of both archives |
| `release.json` | Version, protocol and checksums, for the list of releases |
| `install.sh` | Only with Elver: the installer, as of the released commit |

`<program>` is `elver` or `elver-connector-<name>`; `<target>` is `x86_64-unknown-linux-gnu` or
`aarch64-unknown-linux-gnu`. Each file has a build provenance attestation:
`gh attestation verify <file> --repo gthmchttr/elver`.

## The list of releases
`connectors.json` on the branch `connector-list` has every published release with its version,
protocol, tag and checksums. The workflow **Connector list** updates it when a release is published or
taken back; start it by hand to repeat that. GitHub may serve the old list for five minutes.

The same workflow makes sure that Elver's newest release is the one GitHub calls "latest", since
`install.sh` is found there. Publishing a connector on the website can change that by accident.

## Where it runs
Linux with **glibc 2.28 or newer** and the libstdc++ of GCC 8 or newer: RHEL, Alma and Rocky 8, Debian
10, Ubuntu 20.04, Amazon Linux 2023, and later. Not Alpine or other musl systems.

Programs are built in an AlmaLinux 8 container, and `tools/check_glibc.py` fails the release if one
asks for anything newer.

## Installing
```sh
curl -fsSLO https://github.com/gthmchttr/elver/releases/latest/download/install.sh
sh install.sh csv sqlite          # elver and two connectors into ~/.local/bin
sh install.sh --dir DIR --version 0.2.0 duckdb@0.1.0
```
`install.sh` installs Elver, and Elver the connectors: see [`elver install`](cli.md#installing-connectors).

`ELVER_BASE_URL` names a mirror for both. It is laid out like the releases page, with the list on top:
`connectors.json`, `latest/download/` and `download/<tag>/`.

## Docker images
Publishing a release starts the **Docker** workflow. It downloads the archives of the release, checks
them, tries the image on both processors and pushes it to `ghcr.io/gthmchttr/elver`:

| Tag | Image |
|---|---|
| `0.2.0`, `0.2`, `latest` | Elver, on a system without a shell ([distroless](https://github.com/GoogleContainerTools/distroless)) |
| `postgres-0.1.0`, `postgres-0.1`, `postgres` | The Postgres connector, only its files |

Put together what a pipeline needs:

```dockerfile
FROM ghcr.io/gthmchttr/elver:0.1
COPY --from=ghcr.io/gthmchttr/elver:postgres-0.1 / /
COPY --from=ghcr.io/gthmchttr/elver:duckdb-0.1 / /
```
```sh
docker build -t my-elver .
docker run --rm --user "$(id -u):$(id -g)" -v "$PWD:/work" -e PG_URL my-elver run orders.yaml
```
`--user` lets it write to your directory, and makes the files yours.

All images are in one package, because a new package on ghcr.io can start out private and only its
owner can change that. To repeat an image, start the workflow by hand with the tag of the release.
`docker/image.sh` lays out the files, `docker/smoke.sh` is the test.

## Third-party licences
`cargo-about` collects them from the crates (`tools/about.toml`; a licence not accepted there fails
the release), and `NOTICE` files are added. Code that is not a crate goes in
`tools/licences/<connector>/`: today DuckDB, whose library a build script links in. **When DuckDB is
updated, replace that file**; a test compares the versions.

## Nightly
Conformance of every connector with 1,000 crash rounds, tests with the newest dependency versions
(`cargo update`; nothing is blocked by these), test coverage of everything, and `cargo deny check
advisories`. A failure opens the
issue "Nightly run failed", or comments on it while it is open. To repeat a run, start the workflow
by hand with the seed it printed.

## A connector that needs a server
Add to its entry in `connectors/index.toml`; CI and the nightly run get one job for each version:

```toml
[connector.service]
image = "postgres"
versions = ["15", "16", "17", "18", "19"]
port = 5432
variable = "ELVER_TEST_POSTGRES"
url = "postgres://postgres:secret@127.0.0.1:5432"
ready = ["pg_isready", "-h", "127.0.0.1", "-U", "postgres"]
environment = { POSTGRES_PASSWORD = "secret" }
args = ["-c", "wal_level=logical", "-c", "max_connections=300", "-c", "max_replication_slots=60", "-c", "max_wal_senders=60"]
```

The server is started by `tools/service.py` rather than a workflow's `services:`, which cannot pass
`args` to it.

## Keeping the workflows safe
Actions are pinned by commit, with the version in a comment. Only the last job of a release and of
the nightly run may write. Release builds restore no cache.
