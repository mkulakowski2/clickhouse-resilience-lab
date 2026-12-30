"""No cluster or third-party package needed."""
import itertools
import json
import unittest
from copy import deepcopy

from resilience_lab.planner import CASES, distributions, fixture, matrix, plan


class PlannerTests(unittest.TestCase):
    def test_stories(self):
        expected = ["REVIEW_ADD", "REPLAY_KEYS", "BLOCK_ADD", "FREEZE", "FREEZE", "BLOCK_ADD", "HOLD"]
        for case, action in zip(CASES, expected):
            with self.subTest(case=case):
                self.assertEqual(plan(fixture(case))["action"], action)

    def test_surviving_votes_are_not_a_write_quorum(self):
        rows = {r["loss"]: r for r in plan(fixture("strict"))["current"]}
        for loss in ("A", "B"):
            self.assertTrue(rows[loss]["keeper"])
            self.assertFalse(rows[loss]["all_shards_can_ack"])
        self.assertEqual(rows["C"]["votes"], 4)
        self.assertTrue(rows["C"]["all_shards_can_ack"])

    def test_third_site_dependency(self):
        rows = {r["loss"]: r for r in plan(fixture("surge"))["current"]}
        for site in ("A", "B"):
            self.assertTrue(rows[site]["all_shards_can_ack"])
            combined = rows[site + "+C"]
            self.assertEqual(combined["copies"], [3, 3])
            self.assertFalse(combined["keeper"])
            self.assertFalse(combined["all_shards_can_ack"])

    def test_add_changes_cross_site_guarantee(self):
        result = plan(fixture("strict"))
        self.assertIn("entirely in one site", result["blocked_by"][0])
        self.assertEqual(result["candidate"]["copies"], dict(A=4, B=3))
        self.assertEqual(result["candidate"]["matrix"][2]["copies"], [4, 3])
        self.assertFalse(result["candidate"]["matrix"][2]["all_shards_can_ack"])

    def test_no_fixed_count_meets_both_policies(self):
        for q in range(2, 8):
            s = fixture("strict")
            s.update(insert_quorum=q, require_writes_after_site_loss=True)
            self.assertEqual(plan(s)["action"], "FREEZE")

    def test_quorum_vs_exhaustive_ack_sets(self):
        for a, b in itertools.product(range(1, 5), repeat=2):
            sites = "A" * a + "B" * b
            for q in range(2, a + b + 1):
                can_ack_locally = any(len(set(group)) == 1 for group in itertools.combinations(sites, q))
                self.assertEqual(can_ack_locally, max(a, b) >= q)
                after_a = matrix([dict(A=a, B=b)], q)[1]
                self.assertEqual(after_a["all_shards_can_ack"], b >= q)

    def test_skew_comparison_and_conservation(self):
        r = distributions(fixture("skew")["groups"])
        self.assertEqual([v["rows"] for v in r], [
            [7200, 1800], [7200, 1800], [6600, 1200, 1200], [4500, 4500], [3000, 3000, 3000]])
        self.assertEqual([v["rerouted_rows"] for v in r], [0, 0, 2400, 4500, 6000])
        self.assertTrue(all(sum(d["rows"]) == 9000 for d in r))

    def test_mixed_existing_placement_blocks_key_inference(self):
        s = fixture("surge")
        s["groups"][0][0] = 2
        self.assertEqual(plan(s)["action"], "CHECK_ROUTING")

    def test_spike_needs_full_window(self):
        s = fixture("surge")
        s["shards"][0]["windows"][0] = [35, 150, 4]
        self.assertEqual(plan(s)["action"], "HOLD")

    def test_capacity_not_the_only_explanation(self):
        for change in (dict(merges_growing=True), dict(query_regression=True),
                       dict(routing_balanced=False), dict(windows=[[90, 400, 2]] * 3)):
            s = fixture("surge")
            s["shards"][0].update(change)
            self.assertEqual(plan(s)["action"], "DIAGNOSE")

    def test_replica_bootstrap(self):
        s = fixture("surge")
        self.assertEqual(plan(s)["candidate"]["estimated_ready_min"], 66.9)
        s["shards"][0]["incoming_mib_s"] = 200
        self.assertEqual(plan(s)["action"], "BLOCK_ADD")
        self.assertNotIn("estimated_ready_min", plan(s)["candidate"])

    def test_no_change_if_other_shard_degraded(self):
        for change in (dict(max_lag_s=6), dict(healthy=False), dict(disk_ok=False),
                       dict(site_capacity_tested=False)):
            s = fixture("surge")
            s["shards"][1].update(change)
            self.assertEqual(plan(s)["action"], "FREEZE")

    def test_control_and_recovery_checks(self):
        for change in (dict(routing_tested=False), dict(evidence_age_s=121),
                       dict(keeper_healthy=False), dict(competing_change=True),
                       dict(cooldown_remaining_min=1)):
            s = fixture("surge")
            s.update(change)
            self.assertEqual(plan(s)["action"], "FREEZE")
        for change in (dict(independent=False), dict(rto_s=1801), dict(rpo_s=301), dict(age_days=31)):
            s = fixture("surge")
            s["restore"].update(change)
            self.assertEqual(plan(s)["action"], "FREEZE")

    def test_spare_capacity_and_budget(self):
        s = fixture("surge")
        s["spare_gib"] = 779
        self.assertEqual(plan(s)["action"], "BLOCK_ADD")
        s = fixture("surge")
        s["policy"]["max_replicas_per_shard"] = 6
        self.assertEqual(plan(s)["action"], "BLOCK_ADD")

    def test_missing_or_invalid_inputs_rejected(self):
        for bad in (dict(evidence_age_s=float("nan")), dict(groups=[]), dict(synthetic=False),
                    dict(insert_quorum=2.5), dict(keeper_healthy="yes"), dict(unavailable=["D"])):
            with self.assertRaises(ValueError):
                plan(dict(fixture("surge"), **bad))
        s = fixture("surge")
        del s["shards"][1]["windows"]
        with self.assertRaises(ValueError):
            plan(s)

    def test_replay_is_pure_and_repeatable(self):
        s = fixture("surge")
        before = deepcopy(s)
        self.assertEqual(plan(s), plan(json.loads(json.dumps(s))))
        self.assertEqual(s, before)


if __name__ == "__main__":
    unittest.main()
