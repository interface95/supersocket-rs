"""Turn the results.json of run_compare.py into one self-contained HTML page.

    python3 tools/bench/compare/report.py <results directory>

The page holds the medians and ranges of the rounds. What they mean is written by hand: the
fragments `summary.html`, `sensitivity.html` and `notes.html` in the results directory are put above
the charts, below the chart of the background load and at the end if they exist. `--embed` leaves out
the title and the page background, for hosts that bring their own.
"""

import argparse
import html
import json
from pathlib import Path
import statistics

TEMPLATE = Path(__file__).with_name("report_template.html")

SERVERS = [
    ("supersocket-rs", "supersocket-rs", "Rust 框架，本项目"),
    ("rust-tokio", "Rust Tokio", "原生 socket，异步"),
    ("rust-std", "Rust std::net", "原生 socket，每连接一线程"),
    ("supersocket-net", "SuperSocket.NET", "2.1.0"),
    ("hpsocket", "HPSocket.Net", "6.0.9.2，C++ 内核"),
    ("dotnet-socket", ".NET Socket", "原生 socket，异步"),
    ("kestrel", "Kestrel", "ConnectionHandler"),
]

CLOSED_TITLES = {
    "c100": "100 连接",
    "c1000": "1,000 连接",
    "c10000": "10,000 连接",
    "c100-d16": "100 连接 × 16 条连发",
    "c1000-1k": "1,000 连接，1 KiB 消息",
}
# The colors of a scatter plot stay distinguishable for everyone with at most three series.
SENSITIVITY = ["supersocket-rs", "rust-tokio", "dotnet-socket"]
IDLE_TITLES = {"idle": ".NET 用服务器 GC", "idle-workstation": ".NET 用工作站 GC"}


def stat(samples, key):
    values = [sample[key] for sample in samples]
    return {"median": statistics.median(values), "min": min(values), "max": max(values)}


def rows(samples, keys):
    """One row per server that has samples, in the fixed order of SERVERS."""
    result = []
    for server, _, _ in SERVERS:
        own = [sample for sample in samples if sample["server"] == server]
        if own:
            result.append({"server": server, "rounds": len(own), **{key: stat(own, key) for key in keys}})
    return result


def page_data(data):
    samples = data["samples"]

    def of(job):
        return [sample for sample in samples if sample["job"] == job]

    # `cores` is the CPU time that the client measured over exactly its own window.
    latency = ["p50_us", "p99_us", "p999_us", "max_us", "cores", "rss_peak_mib", "background_cores"]
    closed = [{"id": job, "title": title, "rows": rows(of(job), ["rps", *latency])}
              for job, title in CLOSED_TITLES.items() if of(job)]
    rates = sorted({sample["rate"] for sample in samples if sample["kind"] == "paced"})
    paced = [{"title": f"每秒 {rate // 10000} 万请求", "rows": rows(of(f"paced-{rate}"), latency)} for rate in rates]

    # The Rust servers have no garbage collector, so they belong in both groups unchanged.
    unmanaged = [sample for sample in of("idle") if sample["gc"] is None]
    memory = ["before_mib", "after_mib", "kib_per_connection"]
    idle = [{"title": title, "rows": rows(of(job) + (unmanaged if job != "idle" else []), memory)}
            for job, title in IDLE_TITLES.items() if of(job)]

    # Every sample that was ever taken, also those that other jobs disturbed: here that is the point.
    everything = samples + data["disturbed"] + data.get("extra", [])
    sensitivity = [{"server": server, "points": sorted(
        [sample["background_cores"], sample["rps"], sample["p99_us"]]
        for sample in everything if sample["job"] == "c100" and sample["server"] == server)}
        for server in SENSITIVITY]
    names = {key: name for key, name, _ in SERVERS}
    problems = [f"{names[entry['server']]}，{entry['job']}，第 {entry['round']} 轮：{entry['error']}"
                for entry in data["failures"]]
    problems += [f"{names[sample['server']]}，{sample['job']}，第 {sample['round']} 轮：没有跟上请求速率"
                 for sample in samples if "PACED_LATE" in sample["client_stderr"]]
    return {
        "problems": problems,
        "sensitivity": [series for series in sensitivity if series["points"]],
        "self": SERVERS[0][0],
        "servers": [{"id": key, "name": name, "note": note} for key, name, note in SERVERS],
        "closed": closed, "paced": paced, "idle": idle,
        "closed_first": next((index for index, entry in enumerate(closed) if entry["id"] == "c1000"), 0),
        "idle_connections": data["metadata"]["settings"]["idle_connections"],
    }


def header(metadata):
    line = (f"{metadata['cpu']}，{metadata['os']}，Linux {metadata['kernel']}；"
            f"{metadata['started_utc'][:10]}，{metadata['git_head']}")
    return f'<h1>TCP 回显框架对比</h1>\n  <p class="lead">{html.escape(line)}</p>'


def fragment(path):
    return path.read_text().strip() if path.exists() else ""


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("results", type=Path)
    parser.add_argument("--output", type=Path, help="default: report.html in the results directory")
    parser.add_argument("--embed", action="store_true")
    args = parser.parse_args()

    data = json.loads((args.results / "results.json").read_text())
    # "</script>" inside the data would end the element that holds it.
    encoded = json.dumps(page_data(data), ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")
    page = TEMPLATE.read_text()
    replacements = {
        "/*DATA*/": encoded,
        "<!--HEADER-->": "" if args.embed else header(data["metadata"]),
        "<!--SUMMARY-->": fragment(args.results / "summary.html"),
        "<!--SENSITIVITY-->": fragment(args.results / "sensitivity.html"),
        "<!--NOTES-->": fragment(args.results / "notes.html"),
        "<body>": "<body>" if args.embed else '<body class="standalone">',
    }
    for marker, text in replacements.items():
        assert page.count(marker) == 1, marker
        page = page.replace(marker, text)

    output = args.output or args.results / "report.html"
    output.write_text(page)
    print(f"Saved {output}")


if __name__ == "__main__":
    main()
