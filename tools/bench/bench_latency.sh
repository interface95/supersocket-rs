#!/usr/bin/env bash
# Linux, Bash 4.4+. From the repository root: bash tools/bench/bench_latency.sh [66|68]
set -euo pipefail

interval=${1-66}
port=${PORT-8912}
if (( $# > 1 )) || [[ ! $interval =~ ^(66|68)$ || ! $port =~ ^[1-9][0-9]{0,4}$ ]] || (( port > 65518 )); then
    echo "expected interval 66 or 68 and PORT in 1..65518" >&2
    exit 1
fi
if [[ $(ulimit -n) != unlimited ]] && (( $(ulimit -n) < 10100 )); then
    echo "raise ulimit -n to at least 10100" >&2
    exit 1
fi

server=target/release/examples/bench_pipeline
fast=target/fast/release/examples/bench_pipeline
client=target/release/pipeline
for bin in "$server" "$fast" "$client"; do
    [[ -x $bin ]] || { echo "missing executable: $bin" >&2; exit 1; }
done
out=$(mktemp -d target/bench-latency.XXXXXXXX)
echo "$out"
server_pid=
client_pid=

stop() {
    if [[ -n $client_pid ]]; then
        kill -TERM "$client_pid" 2>/dev/null || true
        wait "$client_pid" 2>/dev/null || true
        client_pid=
    fi
    if [[ -n $server_pid ]]; then
        kill -KILL "$server_pid" 2>/dev/null || true
        wait "$server_pid" 2>/dev/null || true
        server_pid=
    fi
}
trap stop EXIT
trap 'exit 130' INT TERM HUP

# Check the child's own listening socket without creating a warmup session.
listening() {
    local inode fd
    inode=$(awk -v addr="$(printf '0100007F:%04X' "$port")" \
        '$2 == addr && $4 == "0A" {print $10; exit}' /proc/net/tcp)
    [[ -n $inode ]] || return 1
    for fd in /proc/"$server_pid"/fd/*; do
        [[ $(readlink "$fd") == "socket:[$inode]" ]] && return 0
    done
    return 1
}

wait_for_server() {
    local attempt
    for ((attempt=0; attempt<200; attempt++)); do
        if ! kill -0 "$server_pid" 2>/dev/null; then break; fi
        if listening; then kill -0 "$server_pid" 2>/dev/null; return; fi
        sleep .03
    done
    return 1
}

measure() {
    local label=$1 binary=$server prefix="$out/$round-$1"
    local tuning=()
    if [[ $label != default ]]; then
        tuning=(RT_EVENT_INTERVAL="$interval" RT_MAX_IO_EVENTS=192)
    fi
    if [[ $label == fast-* ]]; then binary=$fast; fi
    env -i PATH="$PATH" BENCH_THREADS=6 BENCH_PORT="$port" "${tuning[@]}" \
        taskset -c "${SERVER_CPUS-2-7}" "$binary" >"$prefix.server.log" 2>&1 &
    server_pid=$!
    if ! wait_for_server; then
        echo "server failed to start on port $port, see $prefix.server.log" >&2
        exit 1
    fi

    env -i PATH="$PATH" BENCH_THREADS=6 BENCH_WARMUP_SECONDS=4 \
        timeout -k 2s 75s taskset -c "${CLIENT_CPUS-10-15}" "$client" \
        run "127.0.0.1:$port" 10000 6 32 1 "$server_pid" "$label" >"$prefix.tmp" &
    client_pid=$!
    wait "$client_pid"
    client_pid=
    kill -0 "$server_pid"
    stop
    mv "$prefix.tmp" "$prefix.json"
    # Avoid reusing the same client port space while previous connections are in TIME_WAIT.
    ((port+=1))
}

candidate=e${interval}m192
labels=(default "$candidate" "fast-$candidate")
round=0
# Rotate and reverse so each configuration occupies each position twice.
for order in 012 210 120 021 201 102; do
    ((round+=1))
    for i in 0 1 2; do
        measure "${labels[${order:i:1}]}"
    done
done
