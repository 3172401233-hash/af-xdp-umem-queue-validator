import random
import threading
import unittest

from af_xdp_umem_validator import (
    MemoryLimits,
    Packet,
    ProgramSpec,
    QueueConfig,
    RedirectRule,
    UmemPlane,
)


def make_plane(frame_count=256, record_events=False, seed_queues=True):
    queues = [
        QueueConfig(f"q-vni-{100 + index}", 100 + index, f"tenant-{100 + index}",
                    32, 16, 64, 64)
        for index in range(4)
    ]
    rules = tuple(
        RedirectRule(f"rule-{queue.queue_id}", queue.vni, queue.vni + 101,
                     queue.queue_id, "v1")
        for queue in queues
    )
    limits = MemoryLimits(
        frame_count=frame_count,
        ring_bytes=32 * 1024 * 1024,
        total_bytes=128 * 1024 * 1024,
        pending_references=512,
    )
    plane = UmemPlane(
        frame_count=frame_count,
        limits=limits,
        queues=queues,
        program=ProgramSpec("v1", rules),
        record_events=record_events,
        max_events=100000,
    )
    return plane, queues


class ConcurrentIngressTests(unittest.TestCase):
    def test_threaded_ingress_preserves_invariants(self):
        plane, queues = make_plane(frame_count=256)
        errors = []
        barrier = threading.Barrier(4)

        def worker(worker_id):
            rng = random.Random(79788 + worker_id)
            barrier.wait()
            try:
                for step in range(120):
                    queue = queues[rng.randrange(len(queues))]
                    packet = Packet(
                        f"thread-{worker_id}-{step}", queue.vni, queue.tenant, sequence=step
                    )
                    plane.process_ingress(queue.queue_id, packet)
                    if rng.random() < 0.55:
                        tx = plane.submit_tx(queue.queue_id, packet)
                        plane.post_completions(queue.queue_id, 1)
                        plane.reap_completions(queue.queue_id, 1)
                        self.assertGreaterEqual(tx.frame_id, 0)
            except Exception as exc:  # pragma: no cover - reported through assertions
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(worker_id,)) for worker_id in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)

        self.assertEqual(errors, [])
        self.assertFalse(any(thread.is_alive() for thread in threads))
        report = plane.audit_state()
        self.assertTrue(report.ok, [issue.to_dict() for issue in report.issues])
        counts = plane.frame_counts()
        self.assertEqual(sum(counts.values()), 256)
        usage = plane.budget.usage()
        self.assertLessEqual(usage["total_bytes"], usage["limit_total_bytes"])
        self.assertLessEqual(usage["pending_reference_count"], usage["limit_pending_references"])


class RandomizedDrillTests(unittest.TestCase):
    def test_mixed_traffic_tx_backpressure_and_switches(self):
        plane, queues = make_plane(frame_count=256, record_events=True)
        rng = random.Random(20261210)
        switch_generation = 0

        for step in range(360):
            queue = queues[rng.randrange(len(queues))]
            packet = Packet(f"random-{step}", queue.vni, queue.tenant, sequence=step)
            operation = rng.randrange(4)

            if operation < 2:
                result = plane.process_ingress(queue.queue_id, packet)
                self.assertTrue(result.delivered)
            elif operation == 2:
                plane.submit_tx(queue.queue_id, packet)
                plane.post_completions(queue.queue_id, 1)
                plane.reap_completions(queue.queue_id, 1)
            else:
                ingress = plane.process_ingress(queue.queue_id, packet, recycle=False)
                if rng.random() < 0.5:
                    plane.recycle_ingress(ingress)
                else:
                    plane.submit_ingress_as_tx(ingress)
                    plane.post_completions(queue.queue_id, 1)
                    plane.reap_completions(queue.queue_id, 1)

            if step % 60 == 59:
                switch_generation += 1
                new_queues = []
                for index, old_queue in enumerate(queues):
                    fill_capacity = rng.choice((16, 32, 64))
                    new_queues.append(
                        QueueConfig(
                            old_queue.queue_id,
                            old_queue.vni,
                            old_queue.tenant,
                            fill_capacity,
                            8,
                            32,
                            32,
                        )
                    )
                rules = tuple(
                    RedirectRule(
                        f"random-rule-{switch_generation}-{queue.queue_id}",
                        queue.vni,
                        queue.vni + 100 + switch_generation,
                        queue.queue_id,
                        f"v{switch_generation + 1}",
                    )
                    for queue in new_queues
                )
                result = plane.switch_generation(
                    f"v{switch_generation + 1}", rules, new_queues,
                    f"random-switch-{switch_generation}",
                )
                self.assertTrue(result.committed, result.rollback_reason)
                self.assertEqual(plane.budget.ring_bytes, plane.active.ring_bytes)

        report = plane.audit_state()
        self.assertTrue(report.ok, [issue.to_dict() for issue in report.issues])
        trace_report = plane.audit_trace()
        self.assertTrue(trace_report.ok, [issue.to_dict() for issue in trace_report.issues])
        self.assertEqual(plane.frame_counts()["rx"], 0)
        self.assertEqual(plane.frame_counts()["tx"], 0)
        self.assertEqual(plane.frame_counts()["completion"], 0)


if __name__ == "__main__":
    unittest.main()
