import unittest

from af_xdp_umem_validator import (
    FrameState,
    InvariantViolation,
    MemoryLimits,
    Packet,
    ProgramSpec,
    QueueConfig,
    RedirectRule,
    RingLease,
    UmemPlane,
)
from af_xdp_umem_validator.ownership import FrameRegistry


class FrameRegistryTests(unittest.TestCase):
    def setUp(self):
        self.registry = FrameRegistry(8)

    def test_completion_pending_frame_cannot_be_reused(self):
        frame = self.registry.allocate_free()
        token = self.registry.begin_tx(frame.frame_id, 0, "q-a")
        lease = RingLease(frame.frame_id, 0, "q-a", token, "tx")
        self.registry.mark_completion(lease)

        with self.assertRaises(InvariantViolation):
            self.registry.begin_tx(frame.frame_id, 1, "q-b")
        with self.assertRaises(InvariantViolation):
            self.registry.post_fill(frame.frame_id, 1, "q-b")

        self.registry.reap_completion(RingLease(frame.frame_id, 0, "q-a", token, "completion"))
        new_token = self.registry.post_fill(frame.frame_id, 1, "q-b")
        self.assertEqual(self.registry.get(frame.frame_id).generation, 1)
        self.assertEqual(self.registry.get(frame.frame_id).queue_id, "q-b")
        self.assertNotEqual(token, new_token)

    def test_full_lifecycle_issues_new_lease_token(self):
        frame = self.registry.allocate_free()
        fill_token = self.registry.post_fill(frame.frame_id, 0, "q-a")
        fill_lease = RingLease(frame.frame_id, 0, "q-a", fill_token, "fill")

        self.registry.take_fill(fill_lease)
        recycle_token = self.registry.recycle_rx_to_fill(fill_lease)

        self.assertNotEqual(fill_token, recycle_token)
        recycled_lease = RingLease(frame.frame_id, 0, "q-a", recycle_token, "fill")
        self.registry.reclaim_fill(recycled_lease)
        self.assertEqual(self.registry.get(frame.frame_id).state, FrameState.FREE)

    def test_generation_and_queue_are_checked_on_return(self):
        frame = self.registry.allocate_free()
        token = self.registry.post_fill(frame.frame_id, 0, "q-a")
        lease = RingLease(frame.frame_id, 0, "q-a", token, "fill")
        self.registry.take_fill(lease)

        stale_generation = RingLease(frame.frame_id, 1, "q-a", token, "rx")
        wrong_queue = RingLease(frame.frame_id, 0, "q-b", token, "rx")
        wrong_token = RingLease(frame.frame_id, 0, "q-a", token + 100, "rx")

        for bad_lease in (stale_generation, wrong_queue, wrong_token):
            with self.assertRaises(InvariantViolation):
                self.registry.recycle_rx_to_fill(bad_lease)

        self.assertEqual(self.registry.get(frame.frame_id).state, FrameState.RX)
        good_token = self.registry.recycle_rx_to_fill(lease)
        self.assertIsInstance(good_token, int)

    def test_generation_reassignment_requires_free_frames(self):
        registry = FrameRegistry(2)
        first = registry.allocate_free()
        second = registry.allocate_free()
        registry.post_fill(first.frame_id, 0, "q-a")
        registry.post_fill(second.frame_id, 0, "q-a")

        with self.assertRaises(InvariantViolation):
            registry.allocate_free()
        with self.assertRaises(InvariantViolation):
            registry.post_fill(first.frame_id, 1, "q-b")

        lease = RingLease(first.frame_id, 0, "q-a", registry.get(first.frame_id).token, "fill")
        registry.reclaim_fill(lease)
        token = registry.post_fill(first.frame_id, 1, "q-b")
        frame = registry.get(first.frame_id)
        self.assertEqual((frame.generation, frame.queue_id, frame.token), (1, "q-b", token))


class PlaneOwnershipTests(unittest.TestCase):
    def make_plane(self, frame_count=16, queues=None, program=None, limits=None):
        queue_configs = queues or [QueueConfig("q-a", 100, "tenant-a", 8, 4, 4, 4)]
        rules = program or ProgramSpec(
            "v1", (RedirectRule("r-a", 100, 101, "q-a", "v1"),)
        )
        return UmemPlane(
            frame_count=frame_count,
            limits=limits or MemoryLimits(frame_count=frame_count),
            queues=queue_configs,
            program=rules,
            max_events=20000,
        )

    def test_fill_resident_frame_cannot_be_allocated_for_tx(self):
        plane = self.make_plane()
        fill_frame_id = 0
        self.assertEqual(plane.registry.get(fill_frame_id).state, FrameState.FILL)
        with self.assertRaises(InvariantViolation):
            plane.submit_tx("q-a", Packet("bad-tx", 100, "tenant-a"), frame_id=fill_frame_id)

    def test_frame_can_change_tenant_only_after_completion(self):
        plane = self.make_plane()
        submission = plane.submit_tx("q-a", Packet("tx-a", 100, "tenant-a"))
        plane.post_completions("q-a", 1)

        with self.assertRaises(InvariantViolation):
            plane.submit_tx(
                "q-a", Packet("reuse-before-reap", 100, "tenant-a"),
                frame_id=submission.frame_id,
            )

        reaped = plane.reap_completions("q-a", 1)
        self.assertEqual(reaped, [submission.frame_id])
        second = plane.submit_tx(
            "q-a", Packet("tx-b", 100, "tenant-b"), frame_id=submission.frame_id
        )
        self.assertEqual(second.frame_id, submission.frame_id)

    def test_processed_packet_recycles_to_same_queue_generation(self):
        plane = self.make_plane()
        result = plane.process_ingress("q-a", Packet("ingress-a", 100, "tenant-a"))

        self.assertEqual(result.generation, 0)
        counts = plane.frame_counts()
        self.assertEqual(counts["fill"], 8)
        self.assertEqual(counts["rx"], 0)
        self.assertEqual(plane.ring_lengths()["q-a"]["fill"], 8)
        frame = plane.registry.get(result.frame_id)
        self.assertEqual((frame.state, frame.generation, frame.queue_id),
                         (FrameState.FILL, 0, "q-a"))

    def test_wrong_queue_return_is_rejected_without_mutation(self):
        plane = self.make_plane()
        result = plane.process_ingress(
            "q-a", Packet("deferred-a", 100, "tenant-a"), recycle=False
        )
        assert result.lease is not None
        wrong_lease = RingLease(
            result.frame_id, result.generation, "q-b", result.lease.token, "rx"
        )

        with self.assertRaises(InvariantViolation):
            plane.registry.recycle_rx_to_fill(wrong_lease)
        self.assertEqual(plane.registry.get(result.frame_id).state, FrameState.RX)
        self.assertEqual(plane.ring_lengths()["q-a"]["fill"], 7)

        plane.recycle_ingress(result)
        self.assertEqual(plane.frame_counts()["fill"], 8)
        self.assertEqual(plane.ring_lengths()["q-a"]["fill"], 8)


if __name__ == "__main__":
    unittest.main()
