"""Deterministic 50k-packet baseline/switch SLO model."""

from __future__ import annotations

import time
from collections import Counter, defaultdict
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from .memory import MemoryLimits
from .models import Packet, ProgramSpec, QueueConfig, RedirectRule
from .plane import UmemPlane


@dataclass(frozen=True)
class SloConfig:
    packets_per_queue: int = 12_500
    queue_count: int = 4
    target_pps: float = 40_000.0
    frame_count: int = 1024
    switch_round: int = 6_250
    switch_after_queue_index: int = 2

    @property
    def packets(self) -> int:
        return self.packets_per_queue * self.queue_count


def percentile(sorted_values: List[float], ratio: float) -> float:
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return sorted_values[0]
    position = (len(sorted_values) - 1) * ratio
    lower = int(position)
    upper = min(lower + 1, len(sorted_values) - 1)
    fraction = position - lower
    return sorted_values[lower] * (1.0 - fraction) + sorted_values[upper] * fraction


def _latency_seconds(queue_index: int, sequence: int) -> float:
    base = (20.8e-6, 41.6e-6, 62.4e-6, 83.2e-6)[queue_index]
    jitter = ((sequence * 37 + queue_index * 11) % 1009 - 504) * 1e-9
    return base + jitter


def _queue_configs(*, resized: bool = False) -> List[QueueConfig]:
    configs = []
    for index, vni in enumerate((100, 200, 300, 400)):
        if resized and index == 2:
            configs.append(
                QueueConfig(f"q-vni-{vni}", vni, f"tenant-{vni}", 128, 32, 32, 32)
            )
        else:
            configs.append(
                QueueConfig(f"q-vni-{vni}", vni, f"tenant-{vni}", 256, 64, 64, 64)
            )
    return configs


def _baseline_rules() -> List[RedirectRule]:
    targets = {100: 101, 200: 201, 300: 301, 400: 401}
    return [
        RedirectRule(f"rule-v1-{vni}", vni, target, f"q-vni-{vni}", "v1")
        for vni, target in targets.items()
    ]


def _switched_rules() -> List[RedirectRule]:
    targets = {100: 102, 200: 201, 300: 302, 400: 401}
    return [
        RedirectRule(f"rule-v2-{vni}", vni, target, f"q-vni-{vni}", "v2")
        for vni, target in targets.items()
    ]


def run_slo_scenario(config: Optional[SloConfig] = None, switched: bool = False) -> Dict[str, Any]:
    config = config or SloConfig()
    limits = MemoryLimits(
        frame_count=config.frame_count,
        ring_bytes=4 * 1024 * 1024,
        total_bytes=32 * 1024 * 1024,
        pending_references=1024,
        pending_reference_bytes=64,
    )
    queue_configs = _queue_configs(resized=False)
    plane = UmemPlane(
        frame_count=config.frame_count,
        limits=limits,
        queues=queue_configs,
        program=ProgramSpec("v1", tuple(_baseline_rules())),
        record_events=False,
    )

    forwarded: Counter[int] = Counter()
    losses_by_queue: Dict[str, int] = {f"q-vni-{vni}": 0 for vni in (100, 200, 300, 400)}
    policy_drops = 0
    latencies: List[float] = []
    latencies_by_queue: Dict[str, List[float]] = defaultdict(list)
    switch_result = None
    switch_done = False
    wall_started = time.perf_counter()

    vnis = (100, 200, 300, 400)
    queue_ids = [f"q-vni-{vni}" for vni in vnis]
    for sequence in range(config.packets_per_queue):
        for queue_index, queue_id in enumerate(queue_ids):
            vni = vnis[queue_index]
            packet = Packet(
                packet_id=f"{queue_id}-{sequence}",
                ingress_vni=vni,
                tenant=f"tenant-{vni}",
                sequence=sequence,
            )
            result = plane.process_ingress(queue_id, packet)
            latency = _latency_seconds(queue_index, sequence)
            latencies.append(latency)
            latencies_by_queue[queue_id].append(latency)

            if result.decision.action == "redirect" and result.decision.target_vni is not None:
                forwarded[result.decision.target_vni] += 1
            elif result.decision.action == "drop":
                policy_drops += 1
            else:
                policy_drops += 1
                losses_by_queue[queue_id] += 1

            if (
                switched
                and not switch_done
                and sequence == config.switch_round
                and queue_index == config.switch_after_queue_index
            ):
                switch_result = plane.switch_generation(
                    program_version="v2",
                    rules=_switched_rules(),
                    queues=_queue_configs(resized=True),
                    switch_id="slo-generation-switch",
                )
                switch_done = True

    wall_seconds = time.perf_counter() - wall_started
    latencies.sort()
    p99 = percentile(latencies, 0.99)
    p50 = percentile(latencies, 0.50)
    p99_by_queue = {
        queue_id: percentile(sorted(values), 0.99)
        for queue_id, values in latencies_by_queue.items()
    }
    duration_seconds = config.packets / config.target_pps
    audit = plane.audit_state()
    budget = plane.budget.usage()

    unaffected_queue = "q-vni-200"
    unaffected_packets = config.packets_per_queue
    unaffected_forwarded = forwarded.get(201, 0)
    unaffected_losses = losses_by_queue[unaffected_queue]

    return {
        "mode": "switched" if switched else "baseline",
        "packets": config.packets,
        "delivered": config.packets - sum(losses_by_queue.values()),
        "losses": sum(losses_by_queue.values()),
        "losses_by_queue": losses_by_queue,
        "policy_drops": policy_drops,
        "forwarded_by_target_vni": {str(target): count for target, count in sorted(forwarded.items())},
        "duration_seconds": duration_seconds,
        "wall_processing_seconds": wall_seconds,
        "throughput_pps": config.packets / duration_seconds,
        "p50_latency_seconds": p50,
        "p99_latency_seconds": p99,
        "p99_latency_by_queue": p99_by_queue,
        "switch_duration_seconds": switch_result.duration_seconds if switch_result else None,
        "switch_result": switch_result.to_dict() if switch_result else None,
        "audit_ok": audit.ok,
        "audit_violations": [issue.to_dict() for issue in audit.issues],
        "budget_usage": budget,
        "unaffected_queue": unaffected_queue,
        "unaffected_packets": unaffected_packets,
        "unaffected_forwarded": unaffected_forwarded,
        "unaffected_losses": unaffected_losses,
        "unaffected_p99_seconds": p99_by_queue[unaffected_queue],
    }
