import unittest

from af_xdp_umem_validator import run_acceptance_report


class SloAcceptanceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.report = run_acceptance_report(write=False)
        cls.slo = cls.report["slo"]
        cls.metrics = cls.slo["metrics"]
        cls.checks = cls.slo["checks"]

    def test_overall_acceptance_passes(self):
        self.assertTrue(self.report["ok"])
        self.assertTrue(self.report["ownership_drill"]["ok"])
        self.assertTrue(self.report["backpressure_drill"]["ok"])
        self.assertTrue(all(self.checks.values()))

    def test_switch_time_and_throughput(self):
        self.assertLess(self.metrics["switch_duration_seconds"], 1.0)
        self.assertGreaterEqual(self.metrics["throughput_ratio"], 0.80)
        self.assertAlmostEqual(
            self.slo["details"]["baseline"]["throughput_pps"], 40000.0, delta=1.0
        )

    def test_loss_and_p99_thresholds(self):
        self.assertLess(self.metrics["loss_rate"], 0.0001)
        self.assertLessEqual(self.metrics["p99_ratio"], 1.10)
        self.assertEqual(self.slo["details"]["switched"]["losses"], 0)

    def test_memory_has_hard_ceiling_and_unaffected_vni(self):
        self.assertTrue(self.checks["memory_within_hard_limits"])
        self.assertTrue(self.checks["unaffected_vni_keeps_forwarding"])
        details = self.slo["details"]
        self.assertEqual(details["unaffected_queue"], "q-vni-200")
        self.assertEqual(details["unaffected_packets"], 12500)
        self.assertEqual(details["unaffected_forwarded"], 12500)
        self.assertEqual(details["unaffected_losses"], 0)
        for scenario in (details["baseline"], details["switched"]):
            usage = scenario["budget_usage"]
            self.assertLessEqual(usage["total_bytes"], usage["limit_total_bytes"])
            self.assertLessEqual(usage["ring_bytes"], usage["limit_ring_bytes"])
            self.assertLessEqual(
                usage["pending_reference_count"], usage["limit_pending_references"]
            )


if __name__ == "__main__":
    unittest.main()
