#!/bin/sh
# Starts a Postgres server for tests on a Mac with Homebrew, as the user and with the password that
# connectors/index.toml has. tools/service.py calls it.
#
# Usage: tools/postgres-macos.sh PORT [POSTGRES_OPTION...]
set -eu

port="$1"
shift
formula=postgresql@18
# The server refuses to start without a valid one.
export LC_ALL=en_US.UTF-8
brew list "$formula" >/dev/null 2>&1 || HOMEBREW_NO_AUTO_UPDATE=1 brew install --quiet "$formula"
bin="$(brew --prefix "$formula")/bin"
work="$(mktemp -d)"
printf 'secret\n' >"$work/password"
"$bin/initdb" --pgdata "$work/data" --username postgres --pwfile "$work/password" \
    --auth scram-sha-256 --encoding UTF8 >"$work/initdb.log"
"$bin/pg_ctl" start --wait --pgdata "$work/data" --log "$work/server.log" \
    --options "-p $port -c listen_addresses=127.0.0.1 -c unix_socket_directories= $*" ||
    { cat "$work/server.log" >&2; exit 1; }
