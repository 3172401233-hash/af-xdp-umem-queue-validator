import unittest

from af_xdp_umem_validator import MemoryBudget, MemoryLimits, RingFull
from af_xdp_umem_validator.rings import BoundedRing


class RingTests(unittest.TestCase):
    def test_fifo_sequence_and_bounds(self):
        ring = BoundedRing[int]("test-ring", 2)
        self.assertEqual(ring.push(1), 1)
        self.assertEqual(ring.push(2), 2)
        self.assertEqual(ring.sequence, 2)
        with self.assertRaises(RingFull):
            ring.push(3)
        self.assertEqual(ring.pop(), 1)
        self.assertEqual(ring.push(3), 3)
        self.assertEqual([ring.pop(), ring.pop()], [2, 3])
        self.assertEqual(len(ring), 0)

    def test_pending_reference_ceiling(self):
        limits = MemoryLimits(
            frame_count=4,
            ring_bytes=1024 * 1024,
            total_bytes=8 * 1024 * 1024,
            pending_references=2,
            pending_reference_bytes=64,
        )
        budget = MemoryBudget(limits)
        budget.reserve_pending_reference()
        budget.reserve_pending_reference()
        with self.assertRaises(Exception):
            budget.reserve_pending_reference()
        budget.release_pending_reference()
        budget.reserve_pending_reference()
        self.assertEqual(budget.pending_reference_count, 2)
        self.assertEqual(budget.peak_pending_references, 2)

    def test_ring_memory_ceiling_is_real(self):
        limits = MemoryLimits(
            frame_count=1,
            ring_bytes=1024,
            total_bytes=8 * 1024 * 1024,
            pending_references=4,
        )
        budget = MemoryBudget(limits)
        budget.reserve_ring(800)
        with self.assertRaises(Exception):
            budget.reserve_ring(300)
        budget.release_ring(200)
        budget.reserve_ring(300)
        self.assertEqual(budget.ring_bytes, 900)
        self.assertLessEqual(budget.usage()["peak_ring_bytes"], 1100)

    def test_ring_memory_is_reserved_and_released(self):
        ring = BoundedRing("descriptor-ring", capacity=4, slot_bytes=16, header_bytes=0)
        self.assertEqual(ring.memory_bytes, 64)
        limits = MemoryLimits(frame_count=1, ring_bytes=1024, total_bytes=8192)
        budget = MemoryBudget(limits)
        budget.reserve_ring(ring.memory_bytes)
        self.assertEqual(budget.ring_bytes, 64)
        budget.release_ring(ring.memory_bytes)
        self.assertEqual(budget.ring_bytes, 0)
        self.assertEqual(budget.total_bytes, limits.frame_count * limits.frame_size)


if __name__ == "__main__":
    unittest.main()
