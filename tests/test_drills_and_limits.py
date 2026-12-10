import unittest

from af_xdp_umem_validator import run_backpressure_drill, run_ownership_drill


class DrillTests(unittest.TestCase):
    def test_ownership_drill_passes_all_invariants_and_trace(self):
        report = run_ownership_drill()
        self.assertTrue(report["ok"])
        self.assertTrue(report["switch"]["committed"])
        self.assertEqual(report["switch"]["old_generation"], 0)
        self.assertEqual(report["switch"]["new_generation"], 1)
        self.assertEqual(report["frames_total"], 64)
        self.assertEqual(report["frames_free_after_switch"], 32)
        self.assertEqual(report["frames_in_fill_after_switch"], 32)
        self.assertEqual(report["new_q_a_target_vni"], 102)
        self.assertEqual(report["new_q_a_version"], "v2")
        self.assertEqual(report["new_q_b_target_vni"], 201)
        self.assertEqual(report["drained_inflight_old_rule_targets"], [999] * 4)
        self.assertTrue(report["audit"]["ok"])
        self.assertEqual(report["audit"]["violations"], [])
        self.assertEqual(report["trace"]["issues"], [])
        budget = report["budget"]
        self.assertLessEqual(budget["total_bytes"], budget["limit_total_bytes"])
        self.assertLessEqual(budget["ring_bytes"], budget["limit_ring_bytes"])
        self.assertLessEqual(
            budget["pending_reference_count"], budget["limit_pending_references"]
        )
        self.assertEqual(budget["pending_reference_count"], 0)

    def test_backpressure_drill_prevents_completion_stall(self):
        report = run_backpressure_drill()
        self.assertTrue(report["ok"])
        self.assertTrue(report["switch"]["committed"])
        self.assertEqual(report["first_completed"], 4)
        self.assertEqual(report["completion_full_after_first"], 4)
        self.assertEqual(report["reaped_first_batch"], 4)
        self.assertEqual(report["second_completed"], 4)
        self.assertEqual(report["completion_left_for_switch"], 4)
        self.assertEqual(report["switch"]["reaped_completions"], 4)
        self.assertEqual(report["blocked_completions"], 0)
        self.assertEqual(report["frames_total"], 32)
        self.assertEqual(report["frames_free_after_switch"], 24)
        self.assertEqual(report["frames_in_fill_after_switch"], 8)
        self.assertTrue(report["trace"]["ok"])
        self.assertEqual(report["trace"]["issues"], [])
        budget = report["budget"]
        self.assertLessEqual(budget["peak_pending_references"], budget["limit_pending_references"])
        self.assertLessEqual(budget["peak_ring_bytes"], budget["limit_ring_bytes"])
        self.assertLessEqual(budget["peak_total_bytes"], budget["limit_total_bytes"])
        self.assertEqual(budget["pending_reference_count"], 0)


if __name__ == "__main__":
    unittest.main()
