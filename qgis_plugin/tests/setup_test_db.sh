#!/usr/bin/env bash
# Start a throwaway PostGIS database with the sample data used by the
# integration tests, and print the environment the tests expect.
#
#   ./setup_test_db.sh start   # initdb + start + load fixtures
#   ./setup_test_db.sh stop    # stop and remove the cluster
#
# Requires initdb/pg_ctl/psql on PATH with the postgis extension available, e.g.
#   nix shell nixpkgs#postgresql_17 nixpkgs#postgresqlPackages.postgis
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="${NVRMAP_TEST_ROOT:-/tmp/nvrmap-test-db}"
DATA="$ROOT/data"
SOCKET="$ROOT/socket"
DB_NAME="${NVRMAP_TEST_DB:-gisdb_test}"
PORT="${NVRMAP_TEST_PORT:-5432}"

start() {
    if [ -f "$DATA/postmaster.pid" ]; then
        echo "Cluster already running in $DATA" >&2
        return 0
    fi
    mkdir -p "$ROOT" "$SOCKET"
    initdb -D "$DATA" -U postgres --auth=trust >/dev/null
    # Unix socket only, so the port cannot clash with a real local server.
    pg_ctl -D "$DATA" -l "$ROOT/postgres.log" \
        -o "-p $PORT -k $SOCKET -c listen_addresses=''" start >/dev/null
    psql -h "$SOCKET" -p "$PORT" -U postgres -d postgres \
        -c "CREATE DATABASE $DB_NAME" >/dev/null
    psql -h "$SOCKET" -p "$PORT" -U postgres -d "$DB_NAME" \
        -q -f "$HERE/fixtures/test_data.sql" >/dev/null
    echo "Test database ready."
    echo "export NVRMAP_TEST_HOST='$SOCKET'"
    echo "export NVRMAP_TEST_PORT='$PORT'"
    echo "export NVRMAP_TEST_DB='$DB_NAME'"
    echo "export NVRMAP_TEST_USER='postgres'"
}

stop() {
    if [ -f "$DATA/postmaster.pid" ]; then
        pg_ctl -D "$DATA" stop -m immediate >/dev/null || true
    fi
    rm -rf "$ROOT"
    echo "Test database removed."
}

case "${1:-start}" in
    start) start ;;
    stop) stop ;;
    *) echo "usage: $0 [start|stop]" >&2; exit 2 ;;
esac
