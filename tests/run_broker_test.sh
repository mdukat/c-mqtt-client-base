#!/bin/sh
# SPDX-License-Identifier: MIT
# Build and start ~/go-mqtt-broker, then run the live C client test suite.
set -eu

TEST_BIN=${1:-./tests/test_broker}
REPO=${GO_MQTT_BROKER:-"$HOME/go-mqtt-broker"}
TMPDIR_LIVE=$(mktemp -d)
BROKER_BIN="$TMPDIR_LIVE/mqttbroker"
BROKER_LOG="$TMPDIR_LIVE/broker.log"
BPID=""

cleanup() {
    if [ -n "$BPID" ]; then
        kill "$BPID" 2>/dev/null || true
        wait "$BPID" 2>/dev/null || true
    fi
    rm -rf "$TMPDIR_LIVE"
}
trap cleanup EXIT INT TERM

if [ ! -d "$REPO" ]; then
    echo "broker repository not found: $REPO" >&2
    exit 1
fi
if ! command -v go >/dev/null 2>&1; then
    echo "go is required to build the broker" >&2
    exit 1
fi
if ! command -v python3 >/dev/null 2>&1; then
    echo "python3 is required to pick a free TCP port" >&2
    exit 1
fi

echo "Building broker from $REPO"
(cd "$REPO" && go build -o "$BROKER_BIN" ./cmd/mqttbroker)

PORT=$(python3 -c 'import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()')

"$BROKER_BIN" -addr "127.0.0.1:$PORT" >"$BROKER_LOG" 2>&1 &
BPID=$!

ready=0
i=0
while [ "$i" -lt 100 ]; do
    if python3 -c "import socket,sys
s = socket.socket()
s.settimeout(0.1)
sys.exit(0 if s.connect_ex(('127.0.0.1', $PORT)) == 0 else 1)"; then
        ready=1
        break
    fi
    sleep 0.05
    i=$((i + 1))
done

if [ "$ready" -ne 1 ]; then
    echo "broker did not start listening on port $PORT" >&2
    cat "$BROKER_LOG" >&2
    exit 1
fi

echo "Running live client tests against 127.0.0.1:$PORT"
if ! "$TEST_BIN" 127.0.0.1 "$PORT"; then
    echo "--- broker log ---" >&2
    cat "$BROKER_LOG" >&2
    exit 1
fi
