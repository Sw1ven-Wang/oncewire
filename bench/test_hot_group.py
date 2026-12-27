import contextlib
import io
import unittest

from hot_group import cases, parse_metrics, check_counts, parse_args


class HotGroupTest(unittest.TestCase):
    def test_quick(self):
        plan = list(cases("quick"))
        self.assertEqual([p.limit for p in plan], [1, 8])
        self.assertEqual(plan[0]._replace(limit=8), plan[1])

    def test_controls(self):
        plan = list(cases("diagnose"))
        self.assertEqual([p.members for p in plan if p.senders == 25], [25, 50, 100])
        self.assertEqual([p.observe for p in plan if p.label == "overhead"],
                         [False, True] * 3)
        self.assertTrue(any(p.groups == 20 and p.members == p.senders == 100 for p in plan))

    def test_compare(self):
        plan = list(cases("compare"))
        for rate in (80, 120, 140, 200):
            versions = [p for p in plan if p.rate == rate and not p.observe]
            orders = [[p.limit for p in versions if p.round == i] for i in (1, 2, 3)]
            self.assertEqual(len({tuple(order) for order in orders}), 3)
            for order in orders:
                self.assertEqual(sorted(order), [1, 4, 8, 16])
        self.assertEqual(sorted(p.limit for p in plan if p.observe), [1, 4, 8, 16])
        self.assertTrue(all(p.ordinary == 20 and p.members == p.senders == 100 for p in plan))

    def test_selected_comparisons(self):
        args = parse_args("compare --rates 80,200 --limits 1,8".split())
        plan = list(cases(args.mode, args.rates, args.limits, args.rounds))
        self.assertEqual([(p.round, p.rate, p.limit) for p in plan],
                         [(n, rate, limit) for n in (1, 2, 3) for rate in (80, 200) for limit in (1, 8)])
        self.assertTrue(all(not p.observe and p.ordinary == 20 for p in plan))
        args = parse_args("compare --cluster --rates 200 --limits 1,8 --rounds 2".split())
        plan = list(cases(args.mode, args.rates, args.limits, args.rounds))
        self.assertEqual([(p.round, p.rate, p.limit) for p in plan],
                         [(1, 200, 1), (1, 200, 8), (2, 200, 1), (2, 200, 8)])

    def test_invalid_comparisons(self):
        for command in ("quick --limits 1", "diagnose --cluster", "compare --rates 0",
                        "compare --limits 1,17", "compare --limits 1,1", "compare --rates 80,",
                        "compare --rounds 0", "compare --cluster --port 6597"):
            with self.subTest(command), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                parse_args(command.split())

    def test_cluster_totals(self):
        sample = """tinode_broadcast_deliveries_total {}
tinode_message_batch_size_bucket{{le="1"}} {}
tinode_message_batch_size_bucket{{le="2"}} {}
tinode_publish_503_total{{reason="queue_full"}} {}
tinode_publish_stage_seconds_count{{stage="db_commit"}} {}
tinode_publish_stage_seconds_bucket{{stage="db_commit",le="0.1"}} {}
tinode_publish_stage_seconds_sum{{stage="db_commit"}} {}
"""
        values = parse_metrics(sample.format(170, 1, 2, 2, 2, 1, .5),
                               sample.format(165, 0, 1, 1, 1, 1, .0625),
                               sample.format(165, 0, 0, 0, 0, 0, 0))
        self.assertEqual(values["batch_sizes"], {1: 1, 2: 2})
        self.assertEqual(values["queued_copies"], 500)
        self.assertEqual(values["reasons"], {"queue_full": 3})
        self.assertEqual(values["stages"]["db_commit"], {"count": 3, "buckets": {"0.1": 2}, "sum": .5625})
        with self.assertRaises(ValueError):
            parse_metrics("tinode_broadcast_deliveries_total 0", "")

    def test_distribution(self):
        values = parse_metrics("""
tinode_message_batch_size_bucket{le="1"} 1
tinode_message_batch_size_bucket{le="2"} 3
tinode_message_batch_size_bucket{le="+Inf"} 3
tinode_message_batch_size_sum 5
tinode_message_batch_size_count 3
tinode_broadcast_deliveries_total 310
""")
        self.assertEqual(values["batch_sizes"], {1: 1, 2: 2})
        record = dict(values, publish_metrics=False, codes_total={"202": 5}, disconnected=0,
                      rows_match=True, row_counts_match=True, audit_total={}, members=100,
                      wanted_total=310, accepted_total=5, unknown=0, group_batch_size=2)
        self.assertEqual(check_counts(record), [])
        record["group_batch_size"] = 1
        self.assertIn("batches", check_counts(record))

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
        record["stages"]["broadcast"] = {"count": 15}
        self.assertIn("broadcast", check_counts(record))
        record["broadcast_nodes"] = 3
        self.assertNotIn("broadcast", check_counts(record))
        record["stages"]["broadcast"]["count"] = 14
        self.assertIn("broadcast", check_counts(record))


if __name__ == "__main__":
    unittest.main()
