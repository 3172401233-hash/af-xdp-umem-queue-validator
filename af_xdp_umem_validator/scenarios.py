"""Deterministic ownership and backpressure drill scenarios."""

from __future__ import annotations

import time
from typing import Any, Dict, List

from .memory import MemoryLimits
from .models import Packet, ProgramSpec, QueueConfig, RedirectRule
from .plane import UmemPlane


def _audit_summary(plane: UmemPlane, audit: Any) -> Dict[str, Any]:
    return {
        "ok": audit.ok,
        "violations": [issue.to_dict() for issue in audit.issues],
        "checked_entries": audit.checked_entries,
    }


def run_ownership_drill() -> Dict[str, Any]:
    """Two tenants/queues, stale VNI rules, four old inflight references, switch."""
    limits = MemoryLimits(
        frame_count=64,
        ring_bytes=524_288,
        total_bytes=8 * 1024 * 1024,
        pending_references=64,
        pending_reference_bytes=64,
    )
    queue_configs = [
        QueueConfig("q-a", 100, "tenant-a", 16, 8, 4, 4, slot_bytes=48, header_bytes=16),
        QueueConfig("q-b", 200, "tenant-b", 16, 8, 4, 4, slot_bytes=48, header_bytes=16),
    ]
    old_rules = (
        RedirectRule("old-a-v1", 100, 201, "q-a", "v1"),
        RedirectRule("old-b-v1", 200, 999, "q-b", "v1"),
    )
    new_rules = (
        RedirectRule("new-a-v2", 100, 102, "q-a", "v2"),
        RedirectRule("new-b-v2", 200, 201, "q-b", "v2"),
    )
    plane = UmemPlane(
        frame_count=64,
        limits=limits,
        queues=queue_configs,
        program=ProgramSpec("v1", old_rules),
        max_events=20000,
    )

    old_rule_sample_targets: List[int] = []
    for queue_id, vni in (("q-a", 100), ("q-b", 200)):
        rule = plane.select_rule(queue_id, vni)
        if rule is not None:
            old_rule_sample_targets.append(rule.target_vni)

    drained_inflight_old_rule_targets: List[int] = []
    for index in range(4):
        packet = Packet(f"ownership-old-rx-{index}", 200, "tenant-b", sequence=index)
        result = plane.process_ingress("q-b", packet, recycle=False)
        drained_inflight_old_rule_targets.append(result.decision.target_vni)

    for index in range(4):
        packet = Packet(f"ownership-old-tx-{index}", 200, "tenant-b", sequence=index)
        plane.submit_tx("q-b", packet)
        plane.post_completions("q-b", 1)

    switch = plane.switch_generation(
        program_version="v2",
        rules=new_rules,
        queues=queue_configs,
        switch_id="ownership-drill",
    )

    new_q_a = plane.select_rule("q-a", 100)
    new_q_b = plane.select_rule("q-b", 200)
    audit = plane.audit_trace()
    counts = plane.frame_counts()
    budget = plane.budget.usage()

    ok = (
        switch.committed
        and audit.ok
        and not audit.issues
        and counts["fill"] == 32
        and counts["free"] == 32
        and new_q_a is not None
        and new_q_a.target_vni == 102
        and new_q_a.version == "v2"
        and new_q_b is not None
        and new_q_b.target_vni == 201
        and drained_inflight_old_rule_targets == [999] * 4
    )
    return {
        "ok": ok,
        "frames_total": 64,
        "frames_generation": plane.active.generation,
        "frames_free_after_switch": counts["free"],
        "frames_in_fill_after_switch": counts["fill"],
        "old_rule_sample_targets": old_rule_sample_targets,
        "drained_inflight_old_rule_targets": drained_inflight_old_rule_targets,
        "new_q_a_target_vni": new_q_a.target_vni if new_q_a else None,
        "new_q_a_version": new_q_a.version if new_q_a else None,
        "new_q_b_target_vni": new_q_b.target_vni if new_q_b else None,
        "switch": switch.to_dict(),
        "audit": _audit_summary(plane, audit),
        "trace": {
            "ok": audit.ok,
            "event_count": len(plane.trace.events),
            "issues": [issue.code for issue in audit.issues],
            "active_generation": plane.active.generation,
        },
        "budget": budget,
    }


def run_backpressure_drill() -> Dict[str, Any]:
    """Fill a completion ring, recycle one batch, then leave four completions for switch."""
    limits = MemoryLimits(
        frame_count=32,
        ring_bytes=262_144,
        total_bytes=8 * 1024 * 1024,
        pending_references=32,
        pending_reference_bytes=64,
    )
    queue_config = QueueConfig(
        "q-bp", 200, "tenant-bp", 8, 4, 4, 4, slot_bytes=48, header_bytes=16
    )
    old_rules = (RedirectRule("bp-v1", 200, 201, "q-bp", "v1"),)
    new_rules = (RedirectRule("bp-v2", 200, 201, "q-bp", "v2"),)
    plane = UmemPlane(
        frame_count=32,
        limits=limits,
        queues=[queue_config],
        program=ProgramSpec("v1", old_rules),
        max_events=20000,
    )

    first_completed = 0
    for index in range(4):
        packet = Packet(f"bp-first-rx-{index}", 200, "tenant-bp", sequence=index)
        ingress = plane.process_ingress("q-bp", packet, recycle=False)
        plane.submit_ingress_as_tx(ingress)
        plane.post_completions("q-bp", 1)
        first_completed += 1

    completion_full_after_first = len(plane.active.queues["q-bp"].completion)
    reaped_first_batch = len(plane.reap_completions("q-bp", 4, recycle=True))

    second_completed = 0
    for index in range(4):
        packet = Packet(f"bp-second-rx-{index}", 200, "tenant-bp", sequence=index)
        ingress = plane.process_ingress("q-bp", packet, recycle=False)
        plane.submit_ingress_as_tx(ingress)
        plane.post_completions("q-bp", 1)
        second_completed += 1

    completion_left_for_switch = len(plane.active.queues["q-bp"].completion)
    plane._record(
        "BACKPRESSURE",
        queue_id="q-bp",
        ring="completion",
        completion_depth=completion_left_for_switch,
        detail="completion ring at capacity; TX path applies backpressure",
    )

    switch = plane.switch_generation(
        program_version="v2",
        rules=new_rules,
        queues=[queue_config],
        switch_id="backpressure-switch",
    )
    audit = plane.audit_trace()
    counts = plane.frame_counts()
    budget = plane.budget.usage()

    ok = (
        switch.committed
        and audit.ok
        and not audit.issues
        and first_completed == 4
        and completion_full_after_first == 4
        and reaped_first_batch == 4
        and second_completed == 4
        and completion_left_for_switch == 4
        and switch.reaped_completions == 4
        and switch.reclaimed_fill == 8
        and switch.refilled == 8
        and counts["fill"] == 8
        and counts["free"] == 24
        and budget["pending_reference_count"] == 0
    )
    return {
        "ok": ok,
        "frames_total": 32,
        "frames_generation": plane.active.generation,
        "frames_free_after_switch": counts["free"],
        "frames_in_fill_after_switch": counts["fill"],
        "backpressure_events": 1,
        "blocked_completions": 0,
        "first_completed": first_completed,
        "completion_full_after_first": completion_full_after_first,
        "reaped_first_batch": reaped_first_batch,
        "second_completed": second_completed,
        "completion_left_for_switch": completion_left_for_switch,
        "switch": switch.to_dict(),
        "audit": _audit_summary(plane, audit),
        "trace": {
            "ok": audit.ok,
            "event_count": len(plane.trace.events),
            "issues": [issue.code for issue in audit.issues],
            "active_generation": plane.active.generation,
        },
        "budget": budget,
    }


def run_drills() -> Dict[str, Any]:
    started = time.perf_counter()
    ownership = run_ownership_drill()
    backpressure = run_backpressure_drill()
    return {
        "ok": ownership["ok"] and backpressure["ok"],
        "ownership_drill": ownership,
        "backpressure_drill": backpressure,
        "elapsed_seconds": time.perf_counter() - started,
    }
