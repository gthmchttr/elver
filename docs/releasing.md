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

**Beta connectors** have `beta = true` in `connectors/index.toml`. Their releases are pre-releases on
GitHub, and are installed like all others.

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
| `SHA256SUMS` | Of all four archives |
| `release.json` | Version, protocol and checksums, for the list of releases |
| `install.sh` | Only with Elver: the installer, as of the released commit |

`<program>` is `elver` or `elver-connector-<name>`; `<target>` is `x86_64-unknown-linux-gnu`,
`aarch64-unknown-linux-gnu`, `x86_64-apple-darwin` or `aarch64-apple-darwin`. Each file has a build provenance attestation:
`gh attestation verify <file> --repo gthmchttr/elver`.

## The list of releases
`connectors.json` on the branch `connector-list` has every published release with its version,
protocol, tag and checksums. The workflow **Connector list** updates it when a release is published or
taken back; start it by hand to repeat that. GitHub may serve the old list for five minutes.

The same workflow makes sure that Elver's newest release is the one GitHub calls "latest", since
`install.sh` is found there. Publishing a connector on the website can change that by accident.

## Where it runs
**Linux** with **glibc 2.28 or newer** and the libstdc++ of GCC 8 or newer: RHEL, Alma and Rocky 8, Debian
10, Ubuntu 20.04, Amazon Linux 2023, and later. Not Alpine or other musl systems.

Programs are built in an AlmaLinux 8 container, and `tools/check_glibc.py` fails the release if one
asks for anything newer.

**macOS 11 or newer**, on Apple silicon and Intel. The programs are built for that version, and
`tools/check_macos.py` fails the release if one asks for a newer one, or for a library that not every
Mac has. They are run on macOS 15 and 26 only.

A release waits for few Macs, and not for one with each program: `tools/release.py macs` shares the
programs among them, one more Mac of each kind tries all, and one runs all tests. If one program
fails, the others on that Mac are still done. "Re-run failed jobs" repeats all of that Mac.

All tests run on Macs every night and before a release, with the workflow **macOS**. Pull requests are
tested on Linux only, because GitHub has few Macs and a check can wait hours for one. Start the workflow
by hand to try a branch that may behave differently there.

GitHub offers machines with an Intel processor until August 2027 (`macos-15-intel`). After that, take
`x86_64-apple-darwin` out of `release.yml`, `tools/release.py` and `tools/about.toml`.

### Unsigned programs on a Mac
Apple's approval needs a paid account, which Elver does not have. Its programs carry a signature
that names nobody ("ad hoc"), as processors from Apple run nothing without one.

- **`install.sh`, `elver install`, Homebrew and pip** work without questions. macOS checks what is
  marked as downloaded (the attribute `com.apple.quarantine`), and `curl`, `tar` and Elver set no
  such mark.
- **An archive from a browser** is marked, and so is the program if Finder unpacks it. macOS then
  refuses to start it, as it cannot check who made it. After comparing the archive with `SHA256SUMS`,
  remove the mark, from every connector too: `xattr -d com.apple.quarantine elver`. Or start it once
  and allow it in System Settings, Privacy & Security, with "Open Anyway".
- **On a Mac that an employer manages**, a rule may forbid programs that Apple has not approved,
  however they were installed.

## Installing
```sh
curl -fsSLO https://github.com/gthmchttr/elver/releases/latest/download/install.sh
sh install.sh csv sqlite          # elver and two connectors into ~/.local/bin
sh install.sh --dir DIR --version 0.2.0 duckdb@0.1.0
```
`install.sh` installs Elver, and Elver the connectors: see [`elver install`](cli.md#installing-connectors).

`ELVER_BASE_URL` names a mirror for both. It is laid out like the releases page, with the list on top:
`connectors.json`, `latest/download/` and `download/<tag>/`.

## Homebrew and pip
Neither is published yet. The scripts that make the files exist and are tested; a person has to
create the places they go to.

### Homebrew
A formula for each program: `elver`, and `elver-csv` and so on for connectors, which need `elver`.
They install the archives of a release, unchanged, on macOS and Linux:

```sh
brew install gthmchttr/elver/elver gthmchttr/elver/elver-csv
```
Homebrew wants the full names of what it does not know, also of what another formula needs. Elver
finds connectors where Homebrew links them, and `elver install` and `elver upgrade` leave alone what
belongs to Homebrew: that is upgraded with `brew upgrade`. A connector without a formula needs
`elver install --dir`, with a directory in `PATH`.

To begin:
1. Create the public repository `gthmchttr/homebrew-elver` on GitHub, with a README. The part after
   `homebrew-` makes the name `gthmchttr/elver`.
2. For each release with archives for macOS, the first being that of `elver`, download its
   `SHA256SUMS` and write its formula:
   ```sh
   gh release download v0.2.0 --repo gthmchttr/elver --pattern SHA256SUMS
   tools/homebrew.py SHA256SUMS ../homebrew-elver
   ```
3. In a clone of the tap on a Mac: `brew style Formula/*.rb`. Then commit and push, and try it with
   `brew install` as above and `brew test gthmchttr/elver/elver`.

Repeat 2 and 3 for each release. Homebrew stops working on Intel Macs in or after September 2027.

### pip
A wheel for each system carries the program `elver` and no Python code:
`pip install <project>`, `pipx install <project>` or `uv tool install <project>`. It goes into the
`bin` directory of the environment, and `elver install csv` puts connectors next to it. Upgrade
connectors with `elver upgrade csv`, and Elver itself with pip: plain `elver upgrade` replaces the
program without pip knowing. Removing the project leaves the connectors there.

The name `elver` **is taken on PyPI**: a project of that name exists, without any files. If it is not
yours, use another, as in `elver-cli`, which was free in December 2026, or ask for `elver` as
[PEP 541](https://peps.python.org/pep-0541/) describes. The program is called `elver` either way.

To begin:
1. Create an account on [pypi.org](https://pypi.org/account/register/) and turn on two-factor
   authentication.
2. After a release of Elver with archives for macOS, make the wheels:
   ```sh
   gh release download v0.2.0 --repo gthmchttr/elver --dir dist
   tools/wheel.py elver-cli dist wheels
   ```
3. Try one: `python3 -m venv try && try/bin/pip install --no-index --find-links wheels elver-cli`.
4. Upload them with a token from the account's settings: `pipx run twine upload wheels/*`. The first
   upload creates the project. Then replace the token by one that is only for this project.

A version on PyPI can never be uploaded again with other files. To let a workflow publish without a
token, add a "trusted publisher" to the project on PyPI: owner `gthmchttr`, repository `elver`,
workflow `pypi.yml`. That workflow does not exist yet.

## Docker images
Publishing a release starts the **Docker** workflow. It downloads the archives of the release, checks
them, tries the image on both processors and pushes it to `ghcr.io/gthmchttr/elver`:

| Tag | Image |
|---|---|
| `0.2.0`, `0.2`, `latest` | Elver, on a system without a shell ([distroless](https://github.com/GoogleContainerTools/distroless)) |
| `postgres-0.1.0`, `postgres-0.1`, `postgres` | The Postgres connector, only its files |

Put together what a pipeline needs:

```dockerfile
FROM ghcr.io/gthmchttr/elver:0.2
COPY --from=ghcr.io/gthmchttr/elver:postgres-0.1 / /
COPY --from=ghcr.io/gthmchttr/elver:duckdb-0.1 / /
```
```sh
docker build -t my-elver .
docker run --rm --user "$(id -u):$(id -g)" -v "$PWD:/work" -e PG_URL my-elver run orders.yaml
```
`--user` lets it write to your directory, and makes the files yours.

To [follow a source](cli.md#following), leave out `--rm` and let Docker start it again if it is killed.
`docker stop` ends it in good order, with exit code 0:
```sh
docker run -d --restart on-failure --user "$(id -u):$(id -g)" -v "$PWD:/work" -e PG_URL \
  my-elver run orders.yaml --follow
```

All images are in one package, because a new package on ghcr.io can start out private and only its
owner can change that. To repeat an image, start the workflow by hand with the tag of the release.
`docker/image.sh` lays out the files, `docker/smoke.sh` is the test.

## Third-party licences
`cargo-about` collects them from the crates (`tools/about.toml`; a licence not accepted there fails
the release), and `NOTICE` files are added. Code that is not a crate goes in
`tools/licences/<connector>/`: today DuckDB and, for Kafka, librdkafka with
OpenSSL, which build scripts link in. **When one of them is updated, replace its file**; tests compare
the versions.

## Nightly
Conformance of every connector with 1,000 crash rounds, tests with the newest dependency versions
(`cargo update`; nothing is blocked by these), test coverage of everything, and `cargo deny check
advisories`. A failure opens the
issue "Nightly run failed", or comments on it while it is open. To repeat a run, start the workflow
by hand with the seed it printed.

## A connector that needs a server
Add to its entry in `connectors/index.toml`; CI and the nightly run get one job for each version:

```toml
[[connector.service]]
image = "postgres"
versions = ["15", "16", "17", "18", "19"]
port = 5432
variable = "ELVER_TEST_POSTGRES"
url = "postgres://postgres:secret@127.0.0.1:5432"
ready = ["pg_isready", "-h", "127.0.0.1", "-U", "postgres"]
environment = { POSTGRES_PASSWORD = "secret" }
macos = "tools/postgres-macos.sh"
args = ["-c", "wal_level=logical", "-c", "max_connections=300", "-c", "max_replication_slots=60", "-c", "max_wal_senders=60"]
```

Tests that run against several servers, as MySQL and MariaDB, have a `[[connector.service]]` for each.
A job starts one of them, found by its version, so no two may have the same one; each has a
`variable` of its own, and only that of the running server is set. Coverage is measured with the
newest version of the first.

On macOS there is no Docker. `macos` names a script in `tools/` that starts one version there, as
`tools/postgres-macos.sh` does with Homebrew; without it, the connector has no tests on macOS.
With several services, the first that has a script is used.

The server is started by `tools/service.py` rather than a workflow's `services:`, which cannot pass
`args` to it.

## Keeping the workflows safe
Actions are pinned by commit, with the version in a comment. Only the last job of a release and of
the nightly run may write. Release builds restore no cache.
