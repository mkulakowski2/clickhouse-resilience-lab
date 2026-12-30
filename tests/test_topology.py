import io
import itertools
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import patch

from resilience_lab.planner import matrix
from resilience_lab.topology import evaluate, main


def topology(keepers, shards=None):
    return {"keeper_domains": keepers, "replica_domains": shards or [["a", "b"]]}


def passes(*args):
    return evaluate(topology(*args))["single_domain_topology_pass"]


class TopologyTests(unittest.TestCase):
    def test_quorum_boundaries(self):
        for n, quorum, tolerance, ok in [(1, 1, 0, False), (2, 2, 0, False), (3, 2, 1, True),
                                         (4, 3, 1, True), (5, 3, 2, True)]:
            with self.subTest(n=n):
                result = evaluate(topology([str(i) for i in range(n)]))
                self.assertEqual(result["keeper_quorum"], quorum)
                self.assertEqual(result["keeper_node_failure_tolerance"], tolerance)
                self.assertEqual(result["single_domain_topology_pass"], ok)

    def test_colocated_keeper_majority_fails(self):
        self.assertFalse(passes(["a", "a", "b"]))
        self.assertTrue(passes(["a", "a", "b", "b", "c"]))

    def test_each_shard_must_survive(self):
        for shards in [[["a"]], [["a", "a"]], [["a", "b"], ["c"]]]:
            with self.subTest(shards=shards):
                self.assertFalse(passes(["a", "b", "c"], shards))
        self.assertTrue(passes(["a", "b", "c"], [["a", "b"], ["b", "c"]]))

    def test_agrees_with_planner_failure_matrix(self):
        # The planner models five voters (A2 B2 C1). Compare read survival for every copy count.
        for a, b in itertools.product(range(4), repeat=2):
            if a + b == 0:
                continue
            rows = {r["loss"]: r for r in matrix([dict(A=a, B=b)], 1)}
            expected = all(rows[s]["keeper"] and min(rows[s]["copies"]) >= 1 for s in "ABC")
            with self.subTest(a=a, b=b):
                self.assertEqual(passes(list("AABBC"), [list("A" * a + "B" * b)]), expected)

    def test_invalid_schemas(self):
        for spec in [None, [], {}, {"keeper_domains": 3, "replica_domains": 2}, topology([]),
                     topology([True]), topology([" "]), topology(["a"] * 101),
                     {"keeper_domains": ["a"], "replica_domains": []},
                     {"keeper_domains": ["a"], "replica_domains": [[]]},
                     {"keeper_domains": ["a"], "replica_domains": [2]}, dict(topology(["a"]), extra=True)]:
            with self.subTest(spec=spec), self.assertRaises(ValueError):
                evaluate(spec)


class TopologyCommandTests(unittest.TestCase):
    def run_main(self, text):
        out, err = io.StringIO(), io.StringIO()
        with patch("sys.stdin", io.StringIO(text)), redirect_stdout(out), redirect_stderr(err):
            code = main([])
        return code, out.getvalue(), err.getvalue()

    def test_exit_codes(self):
        self.assertEqual(self.run_main(json.dumps(topology(["a", "b", "c"])))[0], 0)
        self.assertEqual(self.run_main(json.dumps(topology(["a"])))[0], 1)

    def test_bad_input_is_rejected_without_echo(self):
        for text in ["private-label", "[" * 5000, "x" * 16001]:
            code, out, err = self.run_main(text)
            self.assertEqual((code, out), (2, ""))
            self.assertNotIn("private-label", err)

    def test_reads_a_file(self):
        with tempfile.NamedTemporaryFile("w", suffix=".json") as f:
            json.dump(topology(["a", "b", "c"]), f)
            f.flush()
            with redirect_stdout(io.StringIO()):
                self.assertEqual(main([f.name]), 0)


if __name__ == "__main__":
    unittest.main()
