import unittest
from resilience_lab.workload import predict, recommend, p95, mae


def cycle(latencies):
    return [dict(p95_ms=v, requests=10) for v in latencies]


class LocalPolicyTests(unittest.TestCase):
    def test_median_resists_one_spike(self):
        history=[cycle([1,30]),cycle([2,25]),cycle([250,32])]
        self.assertEqual([v["p95_ms"] for v in predict(history)],[2,30])

    def test_partial_data(self):
        for case in [[cycle([2,3])]*2, [cycle([1,2])]*2+[cycle([3])],
                     [cycle([3,float("nan")])]*3]:
            with self.assertRaises(ValueError):
                predict(case)

    def test_activation_and_lead_time(self):
        p=cycle([12,65,75])
        self.assertEqual(recommend(p,50,(3,3),3,False,5),"PREPARE")
        self.assertEqual(recommend(p,50,(3,3),3,False,30),"TOO_LATE")
        self.assertEqual(recommend(p,70,(3,3),3,False,5),"HOLD")

    def test_policy_overrides_demand(self):
        p=cycle([12,65,75])
        self.assertEqual(recommend(p,50,(3,3),4,True,5,False),"BLOCK_ACK_POLICY")
        self.assertEqual(recommend(p,50,(3,3),4,False,5),"BLOCK_AVAILABILITY")

    def test_statistics(self):
        self.assertEqual(p95(list(range(1,21))),19)
        self.assertEqual(mae([5,3],[4,8]),3)


if __name__=="__main__":
    unittest.main()
