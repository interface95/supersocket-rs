#!/usr/bin/env python3
"""Correlate mixed traces on one host. All trace intervals are in Unix microseconds."""
import argparse
import collections
import json
import statistics
from pathlib import Path


def classify(server, client, workers):
    if server and client:
        return "both sides"
    if client:
        return "client"
    if not server:
        return "undetermined"
    if server == {"multi"}:
        return "server multi-thread runtime heartbeat"
    if len(server) == workers:
        return "all server workers"
    return "one server worker" if len(server) == 1 else "multiple server workers"


class Trace:
    def __init__(self, lines):
        self.beats = set()
        self.mapping = {}
        self.cpu = collections.defaultdict(list)
        self.events = collections.defaultdict(list)
        self.queues = collections.defaultdict(list)
        self.deliveries = collections.defaultdict(list)
        for line in lines:
            if not line.startswith("STALL "):
                continue
            _, kind, *args = line.split()
            if kind == "no-schedstat":
                continue
            if kind == "beat":
                self.beats.add(args[1])
            elif kind == "map":
                self.mapping[args[0]] = args[1]
            elif kind == "queue":
                self.queues[args[1]].append((int(args[0]), int(args[2])))
            elif kind == "delivery":
                self.deliveries[args[0]].append((args[1], int(args[2])))
            elif kind == "cpu":
                # timestamp, tid, comm, runtime_ns, delay_ns, slices, voluntary, involuntary
                ts, tid, name, cpu, delay, _, vol, inv = args
                self.cpu[(name, tid)].append(tuple(map(int, (ts, cpu, delay, vol, inv))))
            else:
                end, name, duration, *extra = args
                self.events[kind].append((int(end) - int(duration), int(end), name, extra))

    def overlapping(self, kind, a, b, minimum=0):
        return [(name, end - start) for start, end, name, _ in self.events[kind]
                if min(end, b) - max(start, a) > minimum]

    def backlog(self, a, b):
        result = {}
        for name, points in self.queues.items():
            values = [depth for ts, depth in points if a <= ts <= b]
            if values:
                result[name] = (len(values), max(values), values[-1])
        return result

    def scheduling(self, a, b, workers):
        if not self.cpu:
            return "no schedstat"
        result = []
        for (name, tid), rows in self.cpu.items():
            # Wait time can be charged only on resumption. Include the next tick.
            before = next((row for row in reversed(rows) if row[0] <= a), None)
            after = next((row for row in rows if row[0] >= b + 10000), None)
            if not before or not after:
                continue
            span, cpu, delay, vol, inv = (y - x for x, y in zip(before, after))
            if name not in workers and delay < 12000000:
                continue
            result.append(f"{name}/{tid} window {span/1000:.1f}ms CPU {cpu/1e6:.1f}ms "
                          f"queued {delay/1e6:.1f}ms switches {vol}/{inv}"
                          + (" possible scheduler contention" if delay >= 12000000 else ""))
        return " | ".join(result) or "no significant queueing or insufficient samples"


def describe(server, client, a, b, worker_count=6):
    # Use a common instant inside the slowest request. Adjacent gaps on
    # different threads must not masquerade as a simultaneous process pause.
    middle = (a + b) // 2
    window = (middle - 1000, middle + 1000)
    sg = dict(server.overlapping("gap", *window, 1000))
    cg = dict(client.overlapping("gap", *window, 1000))
    workers = set(sg) - {"accept"}
    verdict = classify(workers, set(cg), worker_count)
    echoes = [(idx, flags) for start, end, idx, flags in client.events["echo"]
              if start <= middle < end]
    by_worker = collections.Counter(server.mapping.get(idx, "?") for idx, _ in echoes)
    sends = server.overlapping("send", a, b)
    bursts = client.overlapping("burst", a, b)
    queues = server.backlog(a, b)
    if not workers and not cg and any(
            count >= 3 and by_worker[name] for name, (count, _, _) in queues.items()):
        verdict = "healthy heartbeat, slow connection's worker may have a global queue backlog"
    print(f"  Unix µs {a}..{b} heartbeat verdict={verdict} server={sg} client={cg}")
    print(f"  slow echoes in flight={len(echoes)} overlapping a burst={sum(f == ['true'] for _, f in echoes)} "
          f"NAME threads={dict(by_worker)} broadcast(id,µs)={bursts} send(worker,µs)={sends}")
    for burst, _ in bursts:
        late = collections.Counter(server.mapping.get(idx, "?")
                                   for idx, _ in client.deliveries[burst])
        print(f"  broadcast {burst} deliveries ≥25ms by worker={dict(late)}")
    for side, trace in (("server", server), ("client", client)):
        progress = trace.overlapping("progress", *window, 1000)
        print(f"  {side} global queue ≥16(samples,peak,last)={trace.backlog(a, b)}")
        print(f"  {side} ECHO gaps(tid,µs)={progress} {trace.scheduling(a, b, workers)}")


def analyze(path, groups, worker_count=6):
    data = json.loads(path.read_text())
    case = path.stem.rsplit("-r", 1)[0]
    broadcast = data["broadcast"]
    local = data["local"]
    # A refused delivery met a full send buffer or a closing session, such as one opened by churn.
    # Report it. Every measured connection must still receive every broadcast.
    refused = broadcast.get("refused", 0)
    for key in ("local", "remote", "broadcast", "churn"):
        errors = data[key]["errors"] - (refused if key == "broadcast" else 0)
        if errors or data[key]["timeouts"]:
            raise ValueError(f"{key} errors or timeouts")
    if broadcast["count"] != broadcast["bursts"] * data["config"]["connections"]:
        raise ValueError("incomplete broadcast count")
    if refused:
        print(path.stem, "refused broadcast deliveries", refused)
    # A high local max also catches stalls in the no-broadcast arm.
    outlier = local["max_us"] >= 35000
    qps = local["count"] / data["seconds"]
    if case == "off":
        groups[case].append((outlier, qps))
        if outlier:
            print(path.stem, "probes off, slow ECHO", local["max_us"])
        return
    with path.with_suffix(".server.err").open() as f:
        server = Trace(f)
    with path.with_suffix(".err").open() as f:
        client = Trace(f)
    expected = {"multi"} if case == "multi" else {"ss-" + str(i) for i in range(worker_count)}
    if not expected <= server.beats or "client" not in client.beats:
        raise ValueError("missing heartbeat registration")
    if len(server.mapping) != data["config"]["connections"]:
        raise ValueError("missing connection mapping")
    if len(client.events["burst"]) != broadcast["bursts"]:
        raise ValueError("missing burst record")
    if outlier and not client.events["echo"]:
        raise ValueError("missing slow ECHO record")
    groups[case].append((outlier, qps))
    if not server.cpu or not client.cpu:
        print(path.stem, "missing Linux scheduling data")
    if not outlier:
        return
    print(path.stem, "local.max_us", local["max_us"], "broadcast.p99_us", broadcast["p99_us"])
    # Report the longest sample from each separate episode.
    covered = []
    for a, b, _, _ in sorted(client.events["echo"], key=lambda x: x[0] - x[1]):
        if b - a < 35000 or any(a < end and b > start for start, end in covered):
            continue
        describe(server, client, a, b, worker_count)
        covered.append((a, b))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--workers", type=int, default=6, help="dedicated server workers (default 6)")
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be positive")
    groups = collections.defaultdict(list)
    failed = 0
    for path in sorted(args.directory.glob("*.json")):
        try:
            analyze(path, groups, args.workers)
        except (ValueError, KeyError, OSError, TypeError, IndexError) as exc:
            print(path.stem, "invalid", exc)
            failed += 1
    for case, rows in sorted(groups.items()):
        print(f"{case} slow rounds (local max ≥35ms) {sum(flag for flag, _ in rows)}/{len(rows)} "
              f"median local QPS {statistics.median(q for _, q in rows):.0f}")
    print("Heartbeats reflect task scheduling. ECHO gaps can originate at the peer. "
          "Switches are voluntary/involuntary. Queueing is cumulative over the window.")
    if failed or not groups:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
