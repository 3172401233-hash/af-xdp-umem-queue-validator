import unittest

from af_xdp_umem_validator import (
    Packet,
    QueueConfig,
    RedirectRule,
    ProgramSpec,
    UmemPlane,
    TraceAuditor,
    run_ownership_drill,
)


class TraceAuditorTests(unittest.TestCase):
    def audit_codes(self, events):
        report = TraceAuditor().audit(events)
        return report, {issue.code for issue in report.issues}

    def test_wrong_fill_queue_is_detected(self):
        events = [
            {"type": "RING_CREATE", "generation": 0, "queue_id": "q-a", "ring": "fill", "capacity": 4},
            {"type": "FILL_POST", "generation": 0, "queue_id": "q-a", "ring": "fill",
             "frame_id": 1, "token": 1},
            {"type": "FILL_POST", "generation": 0, "queue_id": "q-b", "ring": "fill",
             "frame_id": 1, "token": 2},
        ]
        report, codes = self.audit_codes(events)
        self.assertFalse(report.ok)
        self.assertIn("WRONG_FILL_QUEUE", codes)

    def test_stale_decision_after_commit_is_detected(self):
        events = [
            {"type": "GENERATION_COMMIT", "generation": 0, "ring_capacities": {}},
            {"type": "DECISION", "generation": 0, "frame_id": 1},
            {"type": "GENERATION_COMMIT", "generation": 1, "ring_capacities": {}},
            {"type": "DECISION", "generation": 0, "frame_id": 2},
        ]
        report, codes = self.audit_codes(events)
        self.assertFalse(report.ok)
        self.assertIn("STALE_GENERATION_DECISION", codes)

    def test_ring_capacity_and_reuse_are_detected(self):
        events = [
            {"type": "RING_CREATE", "generation": 0, "queue_id": "q-a", "ring": "fill", "capacity": 1},
            {"type": "FILL_POST", "generation": 0, "queue_id": "q-a", "ring": "fill",
             "frame_id": 1, "token": 1},
            {"type": "FILL_POST", "generation": 0, "queue_id": "q-a", "ring": "fill",
             "frame_id": 2, "token": 2},
            {"type": "FILL_POST", "generation": 0, "queue_id": "q-a", "ring": "fill",
             "frame_id": 1, "token": 3},
        ]
        report, codes = self.audit_codes(events)
        self.assertFalse(report.ok)
        self.assertIn("RING_CAPACITY_EXCEEDED", codes)
        self.assertIn("FRAME_REUSE", codes)

    def test_safe_coordinator_trace_passes(self):
        drill = run_ownership_drill()
        self.assertTrue(drill["trace"]["ok"])
        self.assertEqual(drill["trace"]["issues"], [])

        plane = UmemPlane(
            frame_count=16,
            queues=[QueueConfig("q-a", 100, "tenant-a", 8, 4, 4, 4)],
            program=ProgramSpec("v1", (RedirectRule("r", 100, 101, "q-a", "v1"),)),
        )
        plane.process_ingress("q-a", Packet("safe-packet", 100, "tenant-a"))
        plane.switch_generation(
            "v2",
            (RedirectRule("r2", 100, 102, "q-a", "v2"),),
            [QueueConfig("q-a", 100, "tenant-a", 8, 4, 4, 4)],
            "safe-trace-switch",
        )
        report = plane.audit_trace()
        self.assertTrue(report.ok, [issue.to_dict() for issue in report.issues])


if __name__ == "__main__":
    unittest.main()
