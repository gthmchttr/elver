# Releasing

## Making a release
1. Every `Cargo.toml` must already have the version. Only the project owner changes versions.
2. Wait until **CI** and **Connectors** have passed on `main`.
3. On GitHub, open **Actions**, **Release**, **Run workflow**, and start it on `main`.
4. It tests every connector, builds, and creates a **draft** release.
5. Read the draft, then publish it. That makes the tag, such as `v0.1.0`, and starts the Docker image.
   Until then nobody can download it, and `install.sh` still sees the previous release.

It refuses a version that has a tag already, and a commit whose checks on `main` did not pass. If a
check was still running, re-run the failed job when it is done. To redo a release, delete the draft
and start again. Pushing a tag does nothing.

A pull request that changes the workflow, `install.sh` or `tools/` runs the build and the installer too,
but creates no release.

## What is in it
| File | Content |
|---|---|
| `<program>-<version>-<target>.tar.gz` | The program, its README, both licences and `THIRD-PARTY-LICENSES.txt` |
| `SHA256SUMS` | Of every archive |
| `install.sh` | The installer, as of the released commit |

`<program>` is `elver` or `elver-connector-<name>` for each entry of `connectors/index.toml`;
`<target>` is `x86_64-unknown-linux-gnu` or `aarch64-unknown-linux-gnu`. Each file has a build
provenance attestation: `gh attestation verify <file> --repo gthmchttr/elver`.

## Where it runs
Linux with **glibc 2.28 or newer** and the libstdc++ of GCC 8 or newer: RHEL, Alma and Rocky 8, Debian
10, Ubuntu 20.04, Amazon Linux 2023, and later. Not Alpine or other musl systems.

Programs are built in an AlmaLinux 8 container, and `tools/check_glibc.py` fails the release if one
asks for anything newer.

## Installing
```sh
curl -fsSLO https://github.com/gthmchttr/elver/releases/latest/download/install.sh
sh install.sh csv sqlite          # elver and two connectors into ~/.local/bin
sh install.sh --dir DIR --version 0.1.0 duckdb
```
`ELVER_BASE_URL` names a mirror laid out like the releases page.

## Docker image
Publishing a release starts the **Docker** workflow. It downloads the archives of the release, checks
them, tries the image on both processors and pushes it to `ghcr.io/gthmchttr/elver` as `X.Y.Z`, `X.Y`
and, for the latest release, `latest`. To repeat it, start the workflow by hand with the tag.

The image has `elver`, every connector and their licences, on a system without a shell
([distroless](https://github.com/GoogleContainerTools/distroless)). `docker/image.sh` lays out the
files, `docker/smoke.sh` is the test. A new package on ghcr.io can start out private: its settings on
GitHub make it public, once.

```sh
docker run --rm --user "$(id -u):$(id -g)" -v "$PWD:/work" -e PG_URL ghcr.io/gthmchttr/elver run orders.yaml
```
`--user` lets it write to your directory, and makes the files yours.

## Third-party licences
`cargo-about` collects them from the crates (`tools/about.toml`; a licence not accepted there fails
the release), and `NOTICE` files are added. Code that is not a crate goes in
`tools/licences/<connector>/`: today DuckDB, whose library a build script links in. **When DuckDB is
updated, replace that file**; a test compares the versions.

## Nightly
Conformance of every connector with 1,000 crash rounds, tests with the newest dependency versions
(`cargo update`; nothing is blocked by these) and `cargo deny check advisories`. A failure opens the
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
