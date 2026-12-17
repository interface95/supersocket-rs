"""Synthetic correlated traces, independent of host scheduling."""
import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from analyze_stall import Trace, classify, describe, main


class VerdictTest(unittest.TestCase):
    def test_scopes(self):
        for server, client, expected in [
            (["ss-2"], [], "one server worker"),
            (["ss-" + str(i) for i in range(6)], [], "all server workers"),
            ([], ["client"], "client"),
            (["ss-1"], ["client"], "both sides"),
            ([], [], "undetermined"),
        ]:
            with self.subTest(expected=expected):
                self.assertEqual(classify(set(server), set(client), 6), expected)

    def test_two_workers_without_schedstat(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "default-r1.json"
            data = {key: {"errors": 0, "timeouts": 0}
                    for key in ("local", "remote", "broadcast", "churn")}
            data["local"].update(count=100, max_us=40000)
            data["broadcast"].update(count=0, bursts=0, p99_us=0)
            data.update(seconds=2, config={"connections": 2})
            path.write_text(json.dumps(data))
            path.with_suffix(".server.err").write_text(
                "STALL beat 1 ss-0\nSTALL beat 2 ss-1\nSTALL map 0 ss-0\nSTALL map 1 ss-1\n"
                "STALL gap 41000 ss-0 40000\nSTALL gap 41000 ss-1 40000\n")
            path.with_suffix(".err").write_text(
                "STALL no-schedstat 1\nSTALL beat 2 client\nSTALL echo 41000 1 40000 false\n")
            output = io.StringIO()
            with patch("sys.argv", ["analyze_stall.py", directory]), contextlib.redirect_stdout(output):
                with self.assertRaises(SystemExit) as error:
                    main()

            self.assertEqual(error.exception.code, 1)
            self.assertIn("missing heartbeat registration", output.getvalue())

            output = io.StringIO()
            with patch("sys.argv", ["analyze_stall.py", "--workers", "2", directory]):
                with contextlib.redirect_stdout(output):
                    main()

            self.assertIn("1/1 median local QPS 50", output.getvalue())
            self.assertIn("all server workers", output.getvalue())
            self.assertIn("missing Linux scheduling data", output.getvalue())

    def test_refused_deliveries_are_reported_but_missing_ones_fail(self):
        def run(directory):
            output = io.StringIO()
            with patch("sys.argv", ["analyze_stall.py", directory]), contextlib.redirect_stdout(output):
                try:
                    main()
                except SystemExit as error:
                    return error.code, output.getvalue()

            return 0, output.getvalue()

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "off-r1.json"
            data = {key: {"errors": 0, "timeouts": 0}
                    for key in ("local", "remote", "broadcast", "churn")}
            data["local"].update(count=100, max_us=1000)
            data["broadcast"].update(count=4, bursts=2, errors=1, refused=1)
            data.update(seconds=2, config={"connections": 2})
            path.write_text(json.dumps(data))
            code, output = run(directory)
            self.assertEqual(code, 0)
            self.assertIn("off-r1 refused broadcast deliveries 1", output)
            self.assertIn("off slow rounds (local max ≥35ms) 0/1", output)

            data["broadcast"].update(count=3)
            path.write_text(json.dumps(data))
            code, output = run(directory)
            self.assertEqual(code, 1)
            self.assertIn("incomplete broadcast count", output)

            data["broadcast"].update(count=4, errors=2)
            path.write_text(json.dumps(data))
            code, output = run(directory)
            self.assertEqual(code, 1)
            self.assertIn("broadcast errors or timeouts", output)

    def test_linux_wait_and_context_switches(self):
        trace = Trace([
            "STALL cpu 100 42 ss-2 5000000 2000000 10 3 6",
            "STALL cpu 60100 42 ss-2 9000000 54000000 12 4 7",
        ])
        result = trace.scheduling(101, 50000, {"ss-2"})
        self.assertIn("queued 52.0ms switches 1/1", result)
        self.assertIn("possible scheduler contention", result)
        self.assertIn("no schedstat", Trace([]).scheduling(0, 100, set()))

    def test_backlog_with_healthy_heartbeat(self):
        server = Trace([
            "STALL map 9 ss-2",
            "STALL queue 10000 ss-2 520",
            "STALL queue 20000 ss-2 351",
            "STALL queue 30000 ss-2 181",
            "STALL queue 90000 ss-2 700",
        ])
        client = Trace([
            "STALL burst 60000 1 55000",
            "STALL echo 50000 9 47000 true",
            "STALL delivery 1 9 42000",
        ])
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            describe(server, client, 3000, 50000)
        self.assertIn("global queue backlog", output.getvalue())
        self.assertIn("(3, 520, 181)", output.getvalue())
        self.assertIn("deliveries ≥25ms by worker={'ss-2': 1}", output.getvalue())

    def test_sequential_gaps_do_not_imply_process_pause(self):
        server = Trace(["STALL gap 30000 ss-0 30000", "STALL gap 60000 ss-1 30000"])
        self.assertEqual(server.overlapping("gap", 19000, 21000, 1000), [("ss-0", 30000)])


if __name__ == "__main__":
    unittest.main()
