#!/usr/bin/env bash
# Linux, as root: STALL_GROUPS="default gqi31" ROUNDS=3 bash tools/bench/bench_stall.sh /var/tmp/run
# Put target/release/{examples/bench_pipeline,pipeline} under the supplied directory.
# Override SERVER_CPUS, CLIENT_CPUS, PORT and BUDGET_SECONDS as needed.
# Run python3 tools/bench/analyze_stall.py on the printed result directory.
set -euo pipefail
cd -P -- "${1:?pass the upload directory under /var/tmp}"
[[ $PWD == /var/tmp/* && $EUID == 0 ]] || {
    echo "run as root in a directory under /var/tmp" >&2
    exit 1
}
server=$PWD/target/release/examples/bench_pipeline
client=$PWD/target/release/pipeline
[[ -x $server && -x $client ]]
server_cpus=${SERVER_CPUS:-2-7}
client_cpus=${CLIENT_CPUS:-8-15,24-31}
port=${PORT:-24040}
rounds=${ROUNDS:-18}
budget=${BUDGET_SECONDS:-2280}
for value in "$port" "$rounds" "$budget"; do
    [[ $value =~ ^[1-9][0-9]{0,8}$ ]] || { echo "invalid positive integer: $value" >&2; exit 1; }
done
((port <= 65535)) || { echo "invalid port: $port" >&2; exit 1; }
read -r -a cases <<<"${STALL_GROUPS-default gqi31 snapshot nobcast multi off}"
count=${#cases[@]}
((count > 0)) || { echo "empty STALL_GROUPS" >&2; exit 1; }
seen=" "
for group in "${cases[@]}"; do
    case $group in
        default|gqi31|snapshot|nobcast|multi|off) ;;
        *) echo "unknown group: $group" >&2; exit 1 ;;
    esac
    [[ $seen != *" $group "* ]] || { echo "duplicate group: $group" >&2; exit 1; }
    seen+="$group "
done

ulimit -n 100000
out=$(mktemp -d "$PWD/stall.XXXXXXXX")
echo "$out"
server_pid=
client_pid=

stop() {
    if [[ -n $client_pid ]]; then
        kill -TERM "$client_pid" 2>/dev/null || true
        wait "$client_pid" 2>/dev/null || true
        client_pid=
    fi

    [[ -n $server_pid ]] || return 0
    kill -TERM "$server_pid" 2>/dev/null || true
    for ((i=0; i<50; i++)); do
        kill -0 "$server_pid" 2>/dev/null || break
        sleep .1
    done
    kill -KILL "$server_pid" 2>/dev/null || true
    wait "$server_pid" || echo "server exit=$?" >>"$out/progress"
    server_pid=
}
trap stop EXIT
trap 'exit 130' INT TERM HUP

# Allow 15 seconds of workload, two for timeout -k, five for cleanup and one between runs.
check_budget() {
    if ((budget - SECONDS < 23)); then
        echo "insufficient time for another round" | tee -a "$out/progress"
        exit 0
    fi
}

# A full listen backlog can block a TCP connect. Fail closed on a probe timeout.
listening() {
    local status=0
    timeout 1s bash -c 'exec 3<>"/dev/tcp/127.0.0.1/$1"' bash "$port" 2>/dev/null || status=$?
    case $status in
        0) return 0 ;;
        1) return 1 ;;
        *) echo "cannot check port $port" >&2; exit 1 ;;
    esac
}

# Debian calls the primary group of nobody nogroup, Red Hat calls it nobody.
nobody_group=$(id -g nobody) || {
    echo "no user nobody" >&2
    exit 1
}
restricted=(setpriv --reuid=nobody --regid="$nobody_group" --clear-groups env -i PATH=/usr/bin:/bin nice -n 10 taskset -c)
one() {
    local label=$1-r$2 runtime=dedicated mode=locked trace=1 interval=1
    local extra=()
    case $1 in
        snapshot) mode=snapshot ;;
        multi) runtime=multithread ;;
        off) trace=0 ;;
        nobcast) interval=0 ;;
        gqi31) extra=(RT_GLOBAL_QUEUE_INTERVAL=31) ;;
    esac
    if listening; then
        echo "port $port already in use" >&2
        exit 1
    fi
    # ${extra[@]+...} expands an empty array to nothing under set -u, also before Bash 4.4.
    "${restricted[@]}" "$server_cpus" env BENCH_PORT="$port" BENCH_THREADS=6 BENCH_RUNTIME="$runtime" \
        BENCH_STALL="$trace" ${extra[@]+"${extra[@]}"} "$server" \
        >"$out/$label.out" 2>"$out/$label.server.err" &
    server_pid=$!
    for ((n=0; n<100; n++)); do
        kill -0 "$server_pid" || exit 1
        if listening; then break; fi
        sleep .1
    done
    ((n < 100)) || exit 1
    check_budget
    local limit=$((budget - SECONDS - 8))
    if ((limit > 35)); then limit=35; fi

    # Wait for the client in the background: a trapped signal interrupts wait at once, while a
    # foreground command would keep both programs running until it ends.
    timeout -k 2s "${limit}s" "${restricted[@]}" "$client_cpus" env BENCH_THREADS=16 \
        RT_MAX_IO_EVENTS=256 RT_MAX_IO_EVENTS_BUSY=61 BENCH_STALL="$trace" \
        BENCH_BROADCAST_MODE="$mode" BENCH_BROADCAST_SECONDS="$interval" \
        "$client" mixed "127.0.0.1:$port" 5000 10 32 "$server_pid" "$label" \
        >"$out/$label.json" 2>"$out/$label.err" &
    client_pid=$!
    local status=0
    wait "$client_pid" || status=$?
    client_pid=
    if ((status != 0)); then
        echo "$label client exit=$status" | tee -a "$out/progress" >&2
        exit 1
    fi

    stop
    echo "$(date -Is) $label $(cat /proc/loadavg)" | tee -a "$out/progress"
    sleep 1
}

for ((r=1; r<=rounds; r++)); do
    for ((j=0; j<count; j++)); do
        check_budget
        one "${cases[(j+r-1)%count]}" "$r"
    done
done
