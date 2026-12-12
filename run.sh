#!/usr/bin/env bash
# Builds the engine and keeps it running. If the process dies, for example
# from kill -9, it is started again at once; rules, alerts and trigger state
# come back from the store.
#
#   ./run.sh                    # listens on :8080, data in ./data
#   ./run.sh --addr :8787       # any flag of `alertengine serve`
set -euo pipefail
cd "$(dirname "$0")"

go build -o ./alertengine .
trap 'exit 0' INT TERM
while true; do
	./alertengine serve "$@" || true
	echo "$(date -u +%FT%TZ) engine exited, starting it again" >&2
	sleep 0.2
done
