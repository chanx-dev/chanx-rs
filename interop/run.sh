#!/usr/bin/env bash
# Every check against Python: the layer matrix, the differential test and chanx
# across servers (Python and Rust, then two Rust processes).
#
#   docker compose up -d      # two Redis on 6395/6396
#   interop/run.sh
set -euo pipefail

cd "$(dirname "$0")"
REDIS="${CHANX_RS_REDIS:-redis://localhost:6395,redis://localhost:6396}"
export CHANX_RS_REDIS="$REDIS"
PIDS=()
cleanup() {
	for pid in "${PIDS[@]:-}"; do kill "$pid" 2>/dev/null || true; done
}
trap cleanup EXIT

cargo build -q -p chanx-example-twin -p chanx-example-layerpeer
BIN="$(cd .. && pwd)/target/debug"
uv sync -q

wait_port() {
	for _ in $(seq 50); do
		(echo >/dev/tcp/127.0.0.1/"$1") 2>/dev/null && return 0
		sleep 0.2
	done
	echo "port $1 never opened" >&2
	return 1
}

serve_py() { # port [redis]
	(cd twin && CHANX_REDIS="${2:-}" exec uv run uvicorn app:app --port "$1" --log-level warning) &
	PIDS+=($!)
	wait_port "$1"
}

serve_rs() { # port [redis]
	"$BIN/chanx-example-twin" -addr ":$1" -redis "${2:-}" 2>/dev/null &
	PIDS+=($!)
	wait_port "$1"
}

stop_all() {
	cleanup
	PIDS=()
	sleep 0.5
}

echo "== layer interop"
uv run layers.py "$BIN/chanx-example-layerpeer"

echo "== differential test (in-memory layers)"
serve_py 8090
serve_rs 8093
(cd twin && uv run diff.py localhost:8090 localhost:8093)
stop_all

echo "== chanx across servers (shared Redis)"
serve_py 8090 "$REDIS"
serve_rs 8093 "$REDIS"
(cd twin && uv run cross.py localhost:8090 localhost:8093)
stop_all

echo "== two Rust processes on Redis"
serve_rs 8093 "$REDIS"
serve_rs 8094 "$REDIS"
(cd twin && uv run cross.py localhost:8093 localhost:8094)
