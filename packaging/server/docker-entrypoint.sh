#!/bin/sh
set -eu

BIN="${HOPING_SYNC_SERVER_BIN:-/usr/local/bin/hoping-sync-server}"
DATA_DIR="${HOPING_SYNC_DATA_DIR:-/data}"

if [ $# -eq 0 ]; then
    set -- serve
fi

if [ "$1" = "serve" ]; then
    shift
    mkdir -p "$DATA_DIR"
    if [ ! -f "$DATA_DIR/server.toml" ]; then
        "$BIN" --data-dir "$DATA_DIR" init --listen "${HOPING_SYNC_LISTEN:-0.0.0.0:8443}" >&2
    fi
    exec "$BIN" --data-dir "$DATA_DIR" serve "$@"
fi

exec "$BIN" "$@"
