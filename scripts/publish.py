#!/usr/bin/env python3
"""Publishes the workspace crates to crates.io, dependencies first.

    python3 scripts/publish.py --dry-run          # package and verify every crate, upload nothing
    python3 scripts/publish.py --check-tag v0.1.0  # the tag must match every crate's version
    python3 scripts/publish.py                    # publish; needs CARGO_REGISTRY_TOKEN or `cargo login`

Versions that are already on crates.io are skipped, so a run that stopped halfway can simply be
repeated. crates.io accepts a burst of five new crates and then one every ten minutes; when it
answers 429, the script waits until the time crates.io names and tries again; network errors are
retried after a short pause.
"""

import argparse
import email.utils
import json
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

INDEX_URL = "https://index.crates.io"
USER_AGENT = "supersocket-rs release script (https://github.com/interface95/supersocket-rs)"
RATE_LIMITED = re.compile(r"429 Too Many Requests|published too many", re.IGNORECASE)
RETRY_AFTER = re.compile(r"try again after (.+? GMT)")
ALREADY_EXISTS = re.compile(r"already exists|already uploaded", re.IGNORECASE)
TRANSIENT = re.compile(
    r"SSL connect error|Couldn't connect|Could not resolve|Connection reset|timed out|status 5\d\d",
    re.IGNORECASE,
)
TRANSIENT_WAIT_SECONDS = 30
DEFAULT_WAIT_SECONDS = 10 * 60
WAIT_MARGIN_SECONDS = 15
MAX_ATTEMPTS = 12
INDEX_WAIT_SECONDS = 5 * 60
INDEX_POLL_SECONDS = 10


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true", help="package and verify, upload nothing")
    parser.add_argument("--check-tag", metavar="TAG", help="only check that TAG (vX.Y.Z) matches the crate versions")
    args = parser.parse_args()

    packages = publishable_packages()
    if args.check_tag:
        check_tag(args.check_tag, packages)
        return

    if args.dry_run:
        run(["cargo", "publish", "--workspace", "--locked", "--dry-run"])
        return

    for package in packages:
        publish(package["name"], package["version"])


def publishable_packages():
    """The workspace members that may go to crates.io, in an order where dependencies come first."""
    output = subprocess.run(
        ["cargo", "metadata", "--no-deps", "--format-version", "1"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    metadata = json.loads(output)
    members = set(metadata["workspace_members"])
    packages = {
        package["name"]: package
        for package in metadata["packages"]
        if package["id"] in members and allows_crates_io(package)
    }

    # Every kind of dependency counts: crates.io rejects a crate whose versioned dev-dependency
    # does not exist yet.
    pending = {
        name: {dep["name"] for dep in package["dependencies"] if dep["name"] in packages and dep["name"] != name}
        for name, package in packages.items()
    }
    ordered = []
    while pending:
        ready = sorted(name for name, deps in pending.items() if not deps)
        if not ready:
            sys.exit(f"error: the workspace crates depend on each other in a cycle: {sorted(pending)}")

        for name in ready:
            ordered.append(packages[name])
            del pending[name]

        for deps in pending.values():
            deps.difference_update(ready)

    return ordered


def allows_crates_io(package):
    registries = package["publish"]
    return registries is None or "crates-io" in registries


def check_tag(tag, packages):
    version = tag[1:] if tag.startswith("v") else tag
    mismatched = [f"{p['name']} {p['version']}" for p in packages if p["version"] != version]
    if mismatched:
        sys.exit(f"error: tag {tag} does not match the crate versions: {', '.join(mismatched)}")

    print(f"tag {tag} matches all {len(packages)} crates")


def publish(name, version):
    for attempt in range(1, MAX_ATTEMPTS + 1):
        if is_published(name, version):
            print(f"{name} {version} is already on crates.io, skipping", flush=True)
            return

        print(f"publishing {name} {version} (attempt {attempt})", flush=True)
        code, output = run_capturing(["cargo", "publish", "-p", name, "--locked"])
        if code == 0 or ALREADY_EXISTS.search(output):
            # Cargo only warns when it gives up waiting for the index, but the next crate cannot
            # be verified until its dependency is there.
            wait_for_index(name, version)
            return

        if TRANSIENT.search(output) and not RATE_LIMITED.search(output):
            print(f"network error, trying {name} again in {TRANSIENT_WAIT_SECONDS} s", flush=True)
            time.sleep(TRANSIENT_WAIT_SECONDS)
            continue

        if not RATE_LIMITED.search(output):
            sys.exit(f"error: publishing {name} {version} failed")

        wait = seconds_until_retry(output)
        print(f"crates.io rate limit reached, waiting {wait} s before trying {name} again", flush=True)
        time.sleep(wait)

    sys.exit(f"error: publishing {name} {version} was still rate limited after {MAX_ATTEMPTS} attempts")


def wait_for_index(name, version):
    deadline = time.monotonic() + INDEX_WAIT_SECONDS
    while not is_published(name, version):
        if time.monotonic() > deadline:
            sys.exit(f"error: {name} {version} was uploaded but did not appear in the index in time")

        print(f"waiting for {name} {version} to appear in the index", flush=True)
        time.sleep(INDEX_POLL_SECONDS)


def seconds_until_retry(output):
    match = RETRY_AFTER.search(output)
    if not match:
        return DEFAULT_WAIT_SECONDS

    try:
        retry_at = email.utils.parsedate_to_datetime(match.group(1))
    except (TypeError, ValueError):
        return DEFAULT_WAIT_SECONDS

    remaining = (retry_at - datetime.now(timezone.utc)).total_seconds()
    return max(0, int(remaining)) + WAIT_MARGIN_SECONDS


def is_published(name, version):
    """Looks the version up in the crates.io sparse index, which is meant for automated reads."""
    request = urllib.request.Request(f"{INDEX_URL}/{index_path(name)}", headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            body = response.read().decode()
    except urllib.error.HTTPError as error:
        if error.code in (403, 404):
            return False

        raise

    return any(json.loads(line)["vers"] == version for line in body.splitlines() if line.strip())


def index_path(name):
    name = name.lower()
    if len(name) <= 2:
        return f"{len(name)}/{name}"

    if len(name) == 3:
        return f"3/{name[0]}/{name}"

    return f"{name[:2]}/{name[2:4]}/{name}"


def run(command):
    print("+ " + " ".join(command), flush=True)
    code = subprocess.run(command).returncode
    if code != 0:
        sys.exit(code)


def run_capturing(command):
    """Runs the command, echoing its output as it arrives, and returns the exit code and output."""
    print("+ " + " ".join(command), flush=True)
    process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    lines = []
    for line in process.stdout:
        sys.stdout.write(line)
        sys.stdout.flush()
        lines.append(line)

    return process.wait(), "".join(lines)


if __name__ == "__main__":
    main()
