import unittest

from af_xdp_umem_validator import (
    GenerationFenced,
    MemoryLimits,
    Packet,
    ProgramSpec,
    QueueConfig,
    RedirectRule,
    UmemPlane,
)


def queues_v1():
    return [
        QueueConfig("q-a", 100, "tenant-a", 8, 4, 4, 4),
        QueueConfig("q-b", 200, "tenant-b", 8, 4, 4, 4),
    ]


def queues_v2():
    return [
        QueueConfig("q-a", 100, "tenant-a", 16, 8, 4, 4),
        QueueConfig("q-b", 200, "tenant-b", 8, 4, 4, 4),
    ]


def program_v1():
    return ProgramSpec(
        "v1",
        (
            RedirectRule("old-a", 100, 201, "q-a", "v1"),
            RedirectRule("old-b", 200, 999, "q-b", "v1"),
        ),
    )


def rules_v2():
    return (
        RedirectRule("new-a", 100, 102, "q-a", "v2"),
        RedirectRule("new-b", 200, 201, "q-b", "v2"),
    )


def limits(frame_count=64, ring_bytes=64 * 1024 * 1024):
    return MemoryLimits(
        frame_count=frame_count,
        ring_bytes=ring_bytes,
        total_bytes=128 * 1024 * 1024,
        pending_references=1024,
    )


class GenerationSwitchTests(unittest.TestCase):
    def test_switch_commits_new_rules_and_moves_all_frames(self):
        plane = UmemPlane(
            frame_count=64, limits=limits(64), queues=queues_v1(), program=program_v1()
        )
        result = plane.switch_generation("v2", rules_v2(), queues_v2(), "commit")

        self.assertTrue(result.committed, result.rollback_reason)
        self.assertEqual((result.old_generation, result.new_generation), (0, 1))
        self.assertEqual(result.reclaimed_fill, 16)
        self.assertEqual(result.refilled, 24)
        self.assertEqual(plane.active.generation, 1)
        self.assertEqual(plane.active.program_version, "v2")
        self.assertEqual(plane.select_rule("q-a", 100).target_vni, 102)
        self.assertEqual(plane.select_rule("q-b", 200).target_vni, 201)
        counts = plane.frame_counts()
        self.assertEqual(counts["fill"], 24)
        self.assertEqual(counts["free"], 40)
        audit = plane.audit_trace()
        self.assertTrue(audit.ok, audit.issues)

    def test_old_inflight_packets_drain_under_old_generation(self):
        plane = UmemPlane(
            frame_count=64, limits=limits(64), queues=queues_v1(), program=program_v1()
        )
        old_results = [
            plane.process_ingress(
                "q-a", Packet(f"old-inflight-{index}", 100, "tenant-a", sequence=index),
                recycle=False,
            )
            for index in range(2)
        ]
        self.assertEqual([result.decision.target_vni for result in old_results], [201, 201])

        result = plane.switch_generation("v2", rules_v2(), queues_v2(), "drain-old")

        self.assertTrue(result.committed)
        self.assertGreaterEqual(result.drained_rx, 2)
        self.assertEqual(plane.frame_counts()["rx"], 0)
        self.assertEqual(plane.frame_counts()["completion"], 0)
        self.assertTrue(plane.audit_trace().ok)

    def test_stale_descriptor_from_old_generation_is_rejected(self):
        plane = UmemPlane(
            frame_count=64, limits=limits(64), queues=queues_v1(), program=program_v1()
        )
        old_result = plane.process_ingress(
            "q-a", Packet("stale-descriptor", 100, "tenant-a"), recycle=False
        )
        plane.switch_generation("v2", rules_v2(), queues_v2(), "stale-fence")

        with self.assertRaises(GenerationFenced):
            plane.submit_ingress_as_tx(old_result)

    def test_failed_commit_rolls_back_to_previous_generation(self):
        tight_limits = MemoryLimits(
            frame_count=8,
            ring_bytes=2048,
            total_bytes=8 * 1024 * 1024,
            pending_references=32,
        )
        plane = UmemPlane(
            frame_count=8,
            limits=tight_limits,
            queues=[QueueConfig("q-a", 100, "tenant-a", 4, 2, 2, 2)],
            program=ProgramSpec("v1", (RedirectRule("old", 100, 101, "q-a", "v1"),)),
        )
        old_ring_bytes = plane.budget.ring_bytes
        oversized = [QueueConfig("q-a", 100, "tenant-a", 1024, 64, 64, 64)]
        result = plane.switch_generation(
            "v2",
            (RedirectRule("new", 100, 102, "q-a", "v2"),),
            oversized,
            "failed-staging",
        )

        self.assertFalse(result.committed)
        self.assertIn("MemoryLimitExceeded", result.rollback_reason)
        self.assertEqual(plane.active.generation, 0)
        self.assertEqual(plane.active.program_version, "v1")
        self.assertEqual(plane.active.queues["q-a"].fill.capacity, 4)
        self.assertEqual(plane.budget.ring_bytes, old_ring_bytes)
        self.assertEqual(plane.select_rule("q-a", 100).target_vni, 101)

    def test_oversized_new_ring_fails_before_commit_and_keeps_old(self):
        tight_limits = MemoryLimits(
            frame_count=8, ring_bytes=4096, total_bytes=8 * 1024 * 1024
        )
        plane = UmemPlane(
            frame_count=8,
            limits=tight_limits,
            queues=[QueueConfig("q-a", 100, "tenant-a", 4, 2, 2, 2)],
        )
        result = plane.switch_generation(
            "v2",
            (),
            [QueueConfig("q-a", 100, "tenant-a", 4096, 16, 16, 16)],
            "oversized-ring",
        )
        self.assertFalse(result.committed)
        self.assertEqual(plane.active.generation, 0)
        self.assertEqual(plane.ring_lengths()["q-a"]["fill"], 4)

    def test_repeated_switches_do_not_leak_ring_memory(self):
        plane = UmemPlane(
            frame_count=128,
            limits=limits(128),
            queues=queues_v1(),
            program=program_v1(),
            max_events=100000,
        )
        for generation in range(1, 11):
            configs = queues_v1() if generation % 2 else queues_v2()
            rules = tuple(
                RedirectRule(f"r-{generation}-{rule.queue_id}", rule.source_vni,
                             rule.target_vni + generation, rule.queue_id, f"v{generation + 1}")
                for rule in program_v1().rules
            )
            result = plane.switch_generation(
                f"v{generation + 1}", rules, configs, f"repeat-{generation}"
            )
            self.assertTrue(result.committed, result.rollback_reason)
            self.assertEqual(plane.budget.ring_bytes, plane.active.ring_bytes)

    def test_topology_add_and_remove_is_one_transaction(self):
        initial = [
            QueueConfig("q-a", 100, "tenant-a", 8, 4, 4, 4),
            QueueConfig("q-b", 200, "tenant-b", 8, 4, 4, 4),
        ]
        plane = UmemPlane(
            frame_count=64, limits=limits(64), queues=initial, program=program_v1()
        )
        expanded = [
            QueueConfig("q-a", 100, "tenant-a", 8, 4, 4, 4),
            QueueConfig("q-c", 300, "tenant-c", 8, 4, 4, 4),
        ]
        rules = (
            RedirectRule("a", 100, 102, "q-a", "v2"),
            RedirectRule("c", 300, 302, "q-c", "v2"),
        )
        result = plane.switch_generation("v2", rules, expanded, "topology-add-remove")
        self.assertTrue(result.committed, result.rollback_reason)
        self.assertEqual(set(plane.active.queues), {"q-a", "q-c"})

        invalid = plane.switch_generation(
            "v3",
            (RedirectRule("ghost", 200, 201, "q-b", "v3"),),
            [QueueConfig("q-a", 100, "tenant-a", 8, 4, 4, 4)],
            "invalid-topology",
        )
        self.assertFalse(invalid.committed)
        self.assertEqual(set(plane.active.queues), {"q-a", "q-c"})


if __name__ == "__main__":
    unittest.main()
