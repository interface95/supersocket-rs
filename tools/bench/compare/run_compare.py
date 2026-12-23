"""Compare line-echo servers across frameworks. Linux, Python 3, no third-party dependencies.

Every server speaks the same protocol: a line that ends in CRLF is decoded to a string and sent
back. Every sample starts a fresh server process, warms it up and measures it with the same
client, `supersocket-bench`. The servers take turns inside a round, and each round starts with
another one, so slow drift of the machine does not favour any of them.

Build everything first; README.md in this directory has the commands.
"""

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import re
import resource
import signal
import socket
import struct
import subprocess
import threading
import time

ROOT = Path(__file__).resolve().parents[3]
DOTNET = Path(__file__).resolve().parent / "dotnet"
CLIENT = ROOT / "target/release/supersocket-bench"
TICKS = os.sysconf("SC_CLK_TCK")
CGROUPS = Path("/sys/fs/cgroup")


def dotnet(project):
    return ["dotnet", str(DOTNET / f"{project}/bin/Release/net10.0/{project}.dll")]


# `managed` servers run on .NET, where the garbage collector mode changes the memory use a lot.
SERVERS = {
    "supersocket-rs": {
        "command": [str(ROOT / "target/release/examples/bench_echo")], "managed": False},
    "rust-tokio": {
        "command": [str(ROOT / "target/release/raw_echo")], "managed": False,
        "env": {"BENCH_RUNTIME": "tokio"}},
    "rust-std": {
        "command": [str(ROOT / "target/release/raw_echo")], "managed": False,
        "env": {"BENCH_RUNTIME": "threads"}},
    "supersocket-net": {"command": dotnet("SuperSocketEcho"), "managed": True},
    "hpsocket": {"command": dotnet("HpSocketEcho"), "managed": True},
    "dotnet-socket": {"command": dotnet("SocketEcho"), "managed": True},
    "kestrel": {"command": dotnet("KestrelEcho"), "managed": True},
}

# Closed loop: every connection sends `depth` requests, waits for all replies, then sends again.
CLOSED = [
    {"id": "c100", "connections": 100, "depth": 1, "payload": 32},
    {"id": "c1000", "connections": 1000, "depth": 1, "payload": 32},
    {"id": "c10000", "connections": 10000, "depth": 1, "payload": 32},
    {"id": "c100-d16", "connections": 100, "depth": 16, "payload": 32},
    {"id": "c1000-1k", "connections": 1000, "depth": 1, "payload": 1024},
]


def cgroup_cpu(path):
    """CPU seconds used by everything in a control group."""
    return int((path / "cpu.stat").read_text().split()[1]) / 1e6


def other_cpu():
    """CPU seconds used by everything outside this script's own control group."""
    own = Path("/proc/self/cgroup").read_text().strip().rpartition("::/")[2]
    return cgroup_cpu(CGROUPS) - cgroup_cpu(CGROUPS / own)


def process_cpu(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()
    return (int(fields[11]) + int(fields[12])) / TICKS


def process_status(pid):
    """Resident memory in MiB and the number of threads."""
    values = {}
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        key, _, value = line.partition(":")
        if key in ("VmRSS", "RssAnon", "VmHWM"):
            values[key] = int(value.split()[0]) / 1024
        elif key == "Threads":
            values[key] = int(value)
    return values


def queue_wait(pid):
    """Seconds that threads of the process were ready to run but had to wait for a CPU."""
    return sum(int(path.read_text().split()[1]) for path in Path(f"/proc/{pid}/task").glob("*/schedstat")) / 1e9


class Disturbed(Exception):
    """Another job started while a sample was taken."""


class Monitor:
    """Samples the server's memory and the machine's CPU time while a client runs.

    When other jobs use more than `burst_cores` for a second, it stops the client: such a burst
    usually outlasts the sample, which would then have to be repeated anyway.
    """

    def __init__(self, server_pid, client, burst_cores):
        self.server_pid, self.client_pid, self.client = server_pid, client.pid, client
        self.burst_cores, self.burst = burst_cores, False
        self.samples = []
        self.stopped = threading.Event()
        self.thread = threading.Thread(target=self.run)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stopped.set()
        self.thread.join()

    def run(self):
        while not self.stopped.is_set():
            try:
                status = process_status(self.server_pid)

                # With a thread per connection, reading them all would disturb the measurement.
                waited = queue_wait(self.server_pid) if status["Threads"] <= 200 else None
                self.samples.append({"time": time.monotonic(), "others": other_cpu(), "waited": waited,
                                     "server": process_cpu(self.server_pid),
                                     "client": process_cpu(self.client_pid), **status})
            except (OSError, IndexError, KeyError):
                # One of the two processes has just exited.
                pass

            if len(self.samples) > 5:
                before, now = self.samples[-6], self.samples[-1]
                if now["others"] - before["others"] > self.burst_cores * (now["time"] - before["time"]):
                    self.burst = True
                    self.client.kill()
                    return

            self.stopped.wait(0.2)

    def summary(self, seconds):
        """Values over the last `seconds` before the client finished."""
        if len(self.samples) < 2:
            return {}

        last = self.samples[-1]
        window = [sample for sample in self.samples if sample["time"] >= last["time"] - seconds]
        first = window[0]
        elapsed = last["time"] - first["time"]
        if elapsed <= 0:
            return {}

        return {
            "rss_peak_mib": round(max(sample["VmRSS"] for sample in window), 1),
            "rss_anon_peak_mib": round(max(sample["RssAnon"] for sample in window), 1),
            "rss_high_water_mib": round(max(sample["VmHWM"] for sample in self.samples), 1),
            "threads": max(sample["Threads"] for sample in window),
            "server_cores": round((last["server"] - first["server"]) / elapsed, 3),
            "client_cores": round((last["client"] - first["client"]) / elapsed, 3),
            # Threads of the server that were waiting for a CPU, on average.
            # A thread that ended took its time with it, so the difference would be wrong.
            "queued_threads": None if first["waited"] is None or last["waited"] is None
            or first["Threads"] > last["Threads"] else round((last["waited"] - first["waited"]) / elapsed, 3),
            # Everything else that ran on the machine at the same time.
            "background_cores": round((last["others"] - first["others"]) / elapsed, 3),
        }


def background_cores(seconds=0.5):
    before, started = other_cpu(), time.monotonic()
    time.sleep(seconds)
    return (other_cpu() - before) / (time.monotonic() - started)


def wait_quiet(limit, timeout):
    """Waits until other jobs on the machine use less than `limit` cores."""
    deadline = time.monotonic() + timeout
    while (used := background_cores()) > limit:
        if time.monotonic() >= deadline:
            raise SystemExit(f"other jobs still used {used:.1f} cores after {timeout:.0f} s; "
                             "continue later with --resume")


class Client:
    def __init__(self, address):
        self.socket = socket.create_connection(address, timeout=5)
        self.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.reader = self.socket.makefile("rb")

    def send(self, data):
        self.socket.sendall(data)

    def expect(self, line):
        actual = self.reader.readline(65536)
        assert actual == line + b"\r\n", (line[:80], actual[:80])

    def exchange(self, line):
        self.send(line + b"\r\n")
        self.expect(line)

    def close(self, reset=False):
        if reset:
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        self.reader.close()
        self.socket.close()


def clean_environment():
    """The environment without settings of the calling shell that would change the results unseen."""
    settings = ("BENCH_", "RT_", "RAW_", "TOKIO_", "DOTNET_", "COMPlus_")
    return {key: value for key, value in os.environ.items()
            if key.startswith("DOTNET_ROOT") or not key.startswith(settings)}


def free_port():
    """A port below the ephemeral range, where connections of an earlier sample cannot hold it."""
    first_ephemeral = int(Path("/proc/sys/net/ipv4/ip_local_port_range").read_text().split()[0])
    last = min(first_ephemeral, 32768) if first_ephemeral > 3000 else 32768
    while True:
        port = random.randrange(2000, last)
        with socket.socket() as probe:
            try:
                probe.bind(("127.0.0.1", port))
                return port
            except OSError:
                continue


@contextmanager
def server(name, args, log_name, server_gc=True):
    port = free_port()
    spec, address = SERVERS[name], ("127.0.0.1", port)
    environment = {**clean_environment(), "BENCH_PORT": str(port), **spec.get("env", {})}
    if spec["managed"]:
        environment["DOTNET_gcServer"] = "1" if server_gc else "0"

    logs = args.output / "logs"
    logs.mkdir(exist_ok=True)
    with (logs / f"{log_name}.log").open("w") as log:
        process = subprocess.Popen(["taskset", "-c", args.server_cpus, *spec["command"]],
                                   cwd=ROOT, env=environment, stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 20
            while True:
                if process.poll() is not None:
                    raise RuntimeError(f"{log_name} exited during startup; see {log.name}")

                try:
                    probe = Client(address)
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"{log_name} did not listen")
                    time.sleep(0.05)

            probe.exchange(b"ready?")
            probe.close()
            time.sleep(0.2)
            yield process, address

            if process.poll() is not None:
                raise RuntimeError(f"{log_name} exited unexpectedly; see {log.name}")
        finally:
            if process.poll() is None:
                # A shell that starts jobs in the background makes them ignore SIGINT.
                process.send_signal(signal.SIGTERM)
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def validate(name, args):
    """The wire contract that makes the servers comparable."""
    with server(name, args, f"validate-{name}") as (_, address):
        first, second = Client(address), Client(address)
        first.exchange(b"hello")

        # One byte per segment, so CR and LF arrive apart as well.
        for byte in b"split\r\n":
            first.send(bytes([byte]))
            time.sleep(0.002)
        first.expect(b"split")

        first.send(b"one\r\ntwo\r\nthree\r\nfo")
        for line in [b"one", b"two", b"three"]:
            first.expect(line)
        second.exchange(b"another session")
        first.send(b"ur\r\n")
        first.expect(b"four")

        lines = [f"request {index}".encode() for index in range(64)]
        first.send(b"".join(line + b"\r\n" for line in lines))
        for line in lines:
            first.expect(line)

        text = "你好，世界".encode()
        first.send(text[:4])
        time.sleep(0.02)
        first.send(text[4:] + b"\r\n")
        first.expect(text)

        for size in [1024, 4095, 4096, 4097, 8000]:
            first.exchange(b"x" * size)

        first.close(reset=True)
        second.exchange(b"still here")
        second.close()


def run_client(arguments, process, args, *, threads, cpus, window, burst_cores):
    environment = {**clean_environment(), "BENCH_THREADS": str(threads), "BENCH_CLIENT": "percore",
                   "BENCH_WARMUP_SECONDS": str(args.warmup), "CONNECT_CONCURRENCY": "128"}
    client = subprocess.Popen(["taskset", "-c", cpus, str(CLIENT), *map(str, arguments)],
                              env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    with Monitor(process.pid, client, burst_cores) as monitor:
        try:
            stdout, stderr = client.communicate(timeout=args.seconds + args.warmup + 120)
        except subprocess.TimeoutExpired:
            client.kill()
            client.communicate()
            raise RuntimeError(f"the client did not finish: {arguments}")

    if monitor.burst:
        raise Disturbed

    if client.returncode:
        raise RuntimeError(f"the client failed ({client.returncode}): {stderr.strip()[-500:]}")

    kind, *fields = stdout.strip().splitlines()[-1].split(",")
    return kind, fields, {**monitor.summary(window), "client_stderr": stderr.strip()}


def closed_sample(name, scenario, args, log_name):
    with server(name, args, log_name) as (process, address):
        kind, fields, extra = run_client(
            ["pingpong", f"{address[0]}:{address[1]}", scenario["connections"], args.seconds,
             scenario["payload"], scenario["depth"], process.pid, name],
            process, args, threads=args.client_threads, cpus=args.client_cpus, window=args.seconds,
            burst_cores=2.5 * args.quiet_cores)
    assert kind == "RESULT", kind
    keys = ["rps", "p50_us", "p99_us", "p999_us", "max_us", "cores", "requests_per_cpu_second", "rss_mib"]
    return {"kind": "closed", "scenario": scenario["id"], **dict(zip(keys, map(float, fields[3:]))), **extra}


def paced_sample(name, rate, args, log_name):
    with server(name, args, log_name) as (process, address):
        kind, fields, extra = run_client(
            ["paced", f"{address[0]}:{address[1]}", args.paced_connections, args.seconds, 32, rate,
             process.pid, name],
            process, args, threads=args.paced_threads, cpus=args.paced_cpus, window=args.seconds,
            burst_cores=2.5 * args.quiet_cores)
    assert kind == "PACED", kind
    keys = ["rps", "p50_us", "p90_us", "p99_us", "p999_us", "p9999_us", "max_us", "cores", "rss_mib",
            "send_lag_p50_us", "send_lag_p99_us", "send_lag_max_us"]
    return {"kind": "paced", "scenario": f"paced-{rate}", "rate": rate,
            **dict(zip(keys, map(float, fields[3:]))), **extra}


def idle_sample(name, server_gc, args, log_name):
    with server(name, args, log_name, server_gc) as (process, address):
        kind, fields, extra = run_client(
            ["idle", f"{address[0]}:{address[1]}", args.idle_connections, process.pid, name],
            process, args, threads=args.client_threads, cpus=args.client_cpus, window=2,
            burst_cores=float("inf"))
    assert kind == "IDLE", kind
    before, after, per_connection = map(float, fields[2:])
    gc = None if not SERVERS[name]["managed"] else "server" if server_gc else "workstation"
    return {"kind": "idle", "scenario": "idle", "gc": gc, "connections": args.idle_connections,
            "before_mib": before, "after_mib": after, "kib_per_connection": per_connection, **extra}


def output_of(command, cwd=ROOT):
    return subprocess.run(command, cwd=cwd, capture_output=True, text=True).stdout.strip()


def metadata(args):
    cpu = next((line.partition(":")[2].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                if line.startswith("model name")), platform.processor())
    system = next((line.partition("=")[2].strip('"') for line in Path("/etc/os-release").read_text().splitlines()
                   if line.startswith("PRETTY_NAME")), "")
    return {
        "started_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "cpu": cpu, "logical_cpus": os.cpu_count(), "os": system, "kernel": platform.release(),
        "memory_gib": round(os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") / 2**30),
        "rustc": output_of(["rustc", "--version"]),
        # Without the directories that they are installed in.
        "dotnet_runtime": re.sub(r" \[.*\]", "", output_of(["dotnet", "--list-runtimes"])),
        "git_head": output_of(["git", "rev-parse", "--short", "HEAD"]),
        "git_status": output_of(["git", "status", "--short"]),
        "settings": {key: value for key, value in vars(args).items()
                     if key not in ("output", "resume", "validate_only")},
        "closed_scenarios": CLOSED,
        "binaries": {name: hashlib.sha256(Path(spec["command"][-1]).read_bytes()).hexdigest()
                     for name, spec in SERVERS.items()}
                    | {"client": hashlib.sha256(CLIENT.read_bytes()).hexdigest()},
    }


def assert_same_run(recorded, current):
    """Samples of different code, machines or settings must not end up in one result."""
    ignored = {"attempts", "quiet_timeout", "rounds", "servers", "scenarios"}
    for metadata_of in (recorded, current):
        metadata_of["settings"] = dict(metadata_of["settings"])
    for key in ("cpu", "kernel", "rustc", "dotnet_runtime", "binaries"):
        assert recorded[key] == current[key], f"{key} has changed since the run started"
    for key, value in current["settings"].items():
        assert key in ignored or recorded["settings"][key] == value, f"--{key} differs from the first run"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--output", type=Path, required=True, help="a new directory")
    parser.add_argument("--servers", nargs="+", choices=SERVERS, default=list(SERVERS))
    parser.add_argument("--scenarios", nargs="+", help="scenario ids to run (default: all)")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--warmup", type=int, default=3)
    parser.add_argument("--seconds", type=int, default=4)
    parser.add_argument("--rates", type=int, nargs="*", default=[100000, 500000])
    parser.add_argument("--paced-connections", type=int, default=1000)
    parser.add_argument("--idle-connections", type=int, default=10000)
    parser.add_argument("--server-cpus", default="2-7,18-23")
    parser.add_argument("--client-cpus", default="8-15,24-31")
    parser.add_argument("--client-threads", type=int, default=16)
    parser.add_argument("--paced-cpus", default="8-15")
    parser.add_argument("--paced-threads", type=int, default=8)
    parser.add_argument("--quiet-cores", type=float, default=2.0,
                        help="only measure while other jobs use fewer cores than this; a sample they "
                             "disturbed is set aside and repeated")
    parser.add_argument("--quiet-timeout", type=float, default=3600, help="seconds to wait for that")
    parser.add_argument("--attempts", type=int, default=200, help="give a sample up after so many disturbed ones")
    parser.add_argument("--resume", action="store_true", help="add the missing samples to --output")
    parser.add_argument("--validate-only", action="store_true")
    args = parser.parse_args()

    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=args.resume)
    _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))

    result_file = args.output / "results.json"
    if args.resume and result_file.exists():
        data = json.loads(result_file.read_text())
        assert_same_run(data["metadata"], metadata(args))
    else:
        data = {"metadata": metadata(args), "samples": [], "disturbed": [], "failures": []}

    def save():
        result_file.write_text(json.dumps(data, indent=1, ensure_ascii=False) + "\n")

    for name in args.servers:
        validate(name, args)
        print(f"{name}: wire contract ok", flush=True)
    save()
    if args.validate_only:
        return

    jobs = [(scenario["id"], lambda name, log, scenario=scenario: closed_sample(name, scenario, args, log))
            for scenario in CLOSED]
    jobs += [(f"paced-{rate}", lambda name, log, rate=rate: paced_sample(name, rate, args, log))
             for rate in args.rates]
    jobs += [("idle", lambda name, log: idle_sample(name, True, args, log)),
             ("idle-workstation", lambda name, log: idle_sample(name, False, args, log))]
    if args.scenarios:
        jobs = [job for job in jobs if job[0] in args.scenarios]

    for round_number in range(1, args.rounds + 1):
        for job_number, (scenario, run) in enumerate(jobs):
            names = [name for name in args.servers
                     if scenario != "idle-workstation" or SERVERS[name]["managed"]]
            shift = (round_number - 1) * 2 + job_number
            names = [names[(index + shift) % len(names)] for index in range(len(names))]
            for name in names:
                key = {"server": name, "job": scenario, "round": round_number}
                if any(key.items() <= sample.items() for sample in data["samples"] + data["failures"]):
                    continue

                log_name = f"{scenario}-{name}-r{round_number}"

                # Other jobs do not change how much memory an idle connection takes.
                quiet_cores = float("inf") if scenario.startswith("idle") else args.quiet_cores
                for attempt in range(1, args.attempts + 2):
                    if attempt > args.attempts:
                        data["failures"].append({**key, "error": f"disturbed {args.attempts} times"})
                        print(f"{log_name}: FAILED disturbed {args.attempts} times", flush=True)
                        break

                    wait_quiet(quiet_cores, args.quiet_timeout)
                    try:
                        sample = {**key, **run(name, log_name)}
                    except Disturbed:
                        print(f"{log_name}: stopped, another job started", flush=True)
                        continue
                    except (RuntimeError, TimeoutError, AssertionError, OSError, ValueError) as error:
                        # A server that cannot serve a scenario is a result too: keep it visible.
                        data["failures"].append({**key, "error": str(error) or repr(error)})
                        print(f"{log_name}: FAILED {error}", flush=True)
                        break

                    # A client that sent late measured its own delay.
                    disturbed = (sample["background_cores"] > quiet_cores
                                 or sample.get("send_lag_p99_us", 0) > 20)
                    data["disturbed" if disturbed else "samples"].append(sample)
                    shown = ("rps", "p50_us", "p99_us", "after_mib", "kib_per_connection", "rss_peak_mib",
                             "server_cores", "background_cores")
                    print(f"{log_name}: " + ("DISTURBED " if disturbed else "")
                          + " ".join(f"{field}={sample[field]:,.1f}" for field in shown if field in sample),
                          flush=True)
                    if not disturbed:
                        break

                    save()
                save()

    data["metadata"]["finished_utc"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    save()
    print(f"Saved {result_file}", flush=True)


if __name__ == "__main__":
    main()
