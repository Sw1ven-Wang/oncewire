import unittest

from hot_group import cases, parse_metrics, check_counts


class HotGroupTest(unittest.TestCase):
    def test_controls(self):
        plan = list(cases("diagnose"))
        self.assertEqual([p.members for p in plan if p.senders == 25], [25, 50, 100])
        self.assertEqual([p.observe for p in plan if p.label == "overhead"],
                         [False, True] * 3)
        self.assertTrue(any(p.groups == 20 and p.members == p.senders == 100 for p in plan))

    def test_buckets(self):
        values = parse_metrics("""
tinode_publish_503_total{reason="queue_full"} 8
tinode_publish_503_total{reason="other"} 0
tinode_publish_503_total{reason="overload"} 0
tinode_publish_stage_seconds_bucket{stage="service",le="0.002"} 4
tinode_publish_stage_seconds_bucket{stage="service",le="+Inf"} 5
tinode_publish_stage_seconds_sum{stage="service"} 0.012
tinode_publish_stage_seconds_count{stage="service"} 5
tinode_broadcast_deliveries_total 500
""")
        self.assertEqual(values["stages"]["service"]["count"], 5)
        self.assertEqual(values["stages"]["service"]["buckets"], {"0.002": 4, "+Inf": 5})
        self.assertEqual(values["reasons"]["queue_full"], 8)
        record = dict(values, publish_metrics=True, codes_total={"503": 7, "202": 5},
                      sent=12, codes={"202": 5, "503": 7}, disconnected=0, rows_match=True,
                      row_counts_match=True, audit_total={}, members=100, accepted_total=5,
                      unknown=0)
        self.assertIn("503", check_counts(record))


if __name__ == "__main__":
    unittest.main()
