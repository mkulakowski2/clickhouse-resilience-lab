"""Safety and command behavior. Starts no ClickHouse process."""
import io
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from resilience_lab import cli, cluster, drills, install
from resilience_lab.report import render
from resilience_lab.topology import evaluate


class ClusterTests(unittest.TestCase):
    def make(self, stretch):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        with patch.object(cluster, "LAB", Path(folder.name)):
            return cluster.Cluster(stretch)

    def test_both_profiles_pass_their_own_topology_check(self):
        compact, stretch = self.make(False), self.make(True)
        self.assertEqual(compact.topology(), dict(keeper_domains=list("ABC"),
                                                  replica_domains=[list("AB")] * 2))
        self.assertEqual(stretch.topology(), dict(keeper_domains=list("AABBC"),
                                                  replica_domains=[list("AAABBB")] * 2))
        for c in (compact, stretch):
            self.assertTrue(evaluate(c.topology())["single_domain_topology_pass"])
            self.assertTrue(drills.preflight(c)["predicted_to_survive_one_domain"])

    def test_preflight_rejects_a_fragile_layout(self):
        c = self.make(False)
        c.keepers = {1: "A", 2: "A", 3: "B"}
        with self.assertRaises(AssertionError):
            drills.preflight(c)

    def test_ports_and_passwords_are_unique(self):
        a, b = self.make(True), self.make(True)
        used = [p for group in (a.kports, a.ports) for t in group.values() for p in t]
        self.assertEqual(len(used), len(set(used)))
        self.assertNotEqual(a.password, b.password)

    def test_non_loopback_listener_is_rejected(self):
        c = self.make(False)
        for listing, ok in [("p1\nn127.0.0.1:9000\n", True), ("p1\nn127.0.0.1:9000\nn*:8123\n", False), ("", False)]:
            with patch.object(cluster.subprocess, "check_output", return_value=listing):
                if ok:
                    self.assertEqual(c.check_listeners(), ["127.0.0.1:9000"])
                else:
                    with self.assertRaises(RuntimeError):
                        c.check_listeners()


class InstallTests(unittest.TestCase):
    def test_unexpected_binary_is_never_executed_or_replaced(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "clickhouse"
            path.write_text("not clickhouse")
            with patch.object(install.subprocess, "check_output") as execute, self.assertRaises(RuntimeError):
                install.install(path, "1", "a", "b")
            execute.assert_not_called()
            self.assertEqual(path.read_text(), "not clickhouse")

    def test_bad_download_is_discarded(self):
        def fake_download(cmd, check):
            Path(cmd[cmd.index("-o") + 1]).write_text("tampered")
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "clickhouse"
            with patch.object(install.subprocess, "run", side_effect=fake_download), \
                    patch.object(install.subprocess, "check_output") as execute, \
                    redirect_stdout(io.StringIO()), self.assertRaises(RuntimeError):
                install.install(path, "1", "a", "b")
            execute.assert_not_called()
            self.assertFalse(path.exists())


class CommandTests(unittest.TestCase):
    def test_help_and_unknown_command(self):
        with redirect_stdout(io.StringIO()) as out:
            self.assertEqual(cli.main([]), 0)
        self.assertIn("topology", out.getvalue())
        with redirect_stderr(io.StringIO()):
            self.assertEqual(cli.main(["destroy"]), 2)

    def test_failed_run_still_renders_an_escaped_report(self):
        run = dict(profile="compact", status="failed", error="<script>x</script>", checks={},
                   elapsed_s=1, created="now", run="run-1", all_stopped=True)
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "compact.html"
            render(run, path)
            html = path.read_text()
        self.assertIn("Run interrupted", html)
        self.assertNotIn("<script>", html)


if __name__ == "__main__":
    unittest.main()
