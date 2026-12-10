"""Thread-safe AF_XDP UMEM ownership plane and generation switch transaction."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Tuple

from .errors import GenerationFenced, InvariantViolation, MemoryLimitExceeded, RingFull
from .memory import MemoryBudget, MemoryLimits
from .models import (
    Decision,
    FrameState,
    GenerationStatus,
    Packet,
    ProcessResult,
    QueueConfig,
    RedirectRule,
    ProgramSpec,
    RingLease,
    SwitchResult,
    TxSubmission,
)
from .ownership import FrameRegistry
from .rings import BoundedRing
from .trace import TraceAuditor, TraceRecorder, AuditReport


@dataclass
class QueueRuntime:
    config: QueueConfig
    fill: BoundedRing[RingLease]
    rx: BoundedRing[RingLease]
    tx: BoundedRing[RingLease]
    completion: BoundedRing[RingLease]


@dataclass
class GenerationRuntime:
    generation: int
    program_version: str
    rules: Tuple[RedirectRule, ...]
    configs: Dict[str, QueueConfig]
    queues: Dict[str, QueueRuntime]
    ring_bytes: int
    status: str = GenerationStatus.ACTIVE


class UmemPlane:
    """Deterministic reference model for shared UMEM and queue generations."""

    def __init__(
        self,
        frame_count: Optional[int] = None,
        queues: Optional[List[QueueConfig]] = None,
        program: Optional[ProgramSpec] = None,
        limits: Optional[MemoryLimits] = None,
        trace: Optional[TraceRecorder] = None,
        record_events: bool = True,
        max_events: int = 20000,
        clock: Callable[[], float] = time.perf_counter,
    ) -> None:
        self._lock = threading.RLock()
        if limits is None:
            limits = MemoryLimits(frame_count=frame_count or 64)
        if frame_count is not None and frame_count != limits.frame_count:
            raise ValueError("frame_count must match MemoryLimits.frame_count")
        self.frame_count = limits.frame_count
        self.limits = limits
        self.budget = MemoryBudget(limits)
        self.registry = FrameRegistry(limits.frame_count, limits.frame_size)
        self.trace = trace or TraceRecorder(max_events=max_events)
        self.record_events = record_events
        self._clock = clock
        self._event_seq = 0
        self._open_rx: Dict[int, ProcessResult] = {}
        self._switch_count = 0

        queue_configs = list(queues or [])
        program_spec = program or ProgramSpec(version="v1", rules=())
        self.active = self._build_generation(
            generation=0,
            program_version=program_spec.version,
            rules=tuple(program_spec.rules),
            queues=tuple(queue_configs),
            switch_id="initial",
        )
        self.budget.reserve_ring(self.active.ring_bytes)
        self._record(
            "GENERATION_COMMIT",
            generation=0,
            switch_id="initial",
            program_version=self.active.program_version,
            ring_capacities=self._ring_capacity_map(self.active),
        )
        self._refill_all_locked(self.active)
        self.registry.assert_single_owner()

    def _record(self, event_type: str, **fields: Any) -> Optional[Dict[str, Any]]:
        if not self.record_events:
            return None
        self._event_seq += 1
        event = {"seq": self._event_seq, "time": self._clock(), "type": event_type, **fields}
        return self.trace.record(event)

    @staticmethod
    def _ring_capacity_map(generation: GenerationRuntime) -> Dict[str, int]:
        result: Dict[str, int] = {}
        for queue_id, runtime in generation.queues.items():
            for ring_name, ring in (
                ("fill", runtime.fill),
                ("rx", runtime.rx),
                ("tx", runtime.tx),
                ("completion", runtime.completion),
            ):
                result[f"{generation.generation}|{queue_id}|{ring_name}"] = ring.capacity
        return result

    def _build_generation(
        self,
        generation: int,
        program_version: str,
        rules: Tuple[RedirectRule, ...],
        queues: Tuple[QueueConfig, ...],
        switch_id: str,
    ) -> GenerationRuntime:
        queue_ids = [queue.queue_id for queue in queues]
        if len(set(queue_ids)) != len(queue_ids):
            raise InvariantViolation("queue ids must be unique within a generation")
        queue_map = {queue.queue_id: queue for queue in queues}
        for rule in rules:
            if rule.queue_id not in queue_map:
                raise InvariantViolation(
                    f"rule {rule.rule_id} references unknown queue {rule.queue_id}"
                )

        runtimes: Dict[str, QueueRuntime] = {}
        total_ring_bytes = 0
        for config in queues:
            rings = {
                name: BoundedRing[RingLease](
                    f"{config.queue_id}:{name}",
                    capacity,
                    config.slot_bytes,
                    config.header_bytes,
                )
                for name, capacity in config.capacities().items()
            }
            runtime = QueueRuntime(config=config, **rings)
            runtimes[config.queue_id] = runtime
            total_ring_bytes += config.ring_memory_bytes()
            for ring_name, ring in rings.items():
                self._record(
                    "RING_CREATE",
                    generation=generation,
                    queue_id=config.queue_id,
                    ring=ring_name,
                    capacity=ring.capacity,
                    reserved_bytes=ring.memory_bytes,
                    switch_id=switch_id,
                )
        return GenerationRuntime(
            generation=generation,
            program_version=program_version,
            rules=tuple(rules),
            configs=dict(queue_map),
            queues=runtimes,
            ring_bytes=total_ring_bytes,
        )

    def _select_rule(
        self, generation: GenerationRuntime, queue_id: str, vni: int
    ) -> Optional[RedirectRule]:
        for rule in generation.rules:
            if rule.queue_id == queue_id and rule.matches(vni, queue_id):
                return rule
        return None

    def select_rule(self, queue_id: str, vni: int) -> Optional[RedirectRule]:
        with self._lock:
            return self._select_rule(self.active, queue_id, vni)

    def _post_frame_to_fill_locked(
        self,
        generation: GenerationRuntime,
        runtime: QueueRuntime,
        frame_id: int,
        packet_id: str = "",
    ) -> RingLease:
        token = self.registry.post_fill(frame_id, generation.generation, runtime.config.queue_id)
        lease = RingLease(
            frame_id=frame_id,
            generation=generation.generation,
            queue_id=runtime.config.queue_id,
            token=token,
            kind="fill",
            packet_id=packet_id,
        )
        runtime.fill.push(lease)
        self._record(
            "FILL_POST",
            generation=generation.generation,
            queue_id=runtime.config.queue_id,
            ring="fill",
            frame_id=frame_id,
            token=token,
            packet_id=packet_id,
        )
        return lease

    def _refill_queue_locked(
        self, generation: GenerationRuntime, runtime: QueueRuntime
    ) -> int:
        posted = 0
        target = runtime.config.fill_capacity
        while len(runtime.fill) < target:
            try:
                frame = self.registry.allocate_free()
            except InvariantViolation:
                break
            self._post_frame_to_fill_locked(generation, runtime, frame.frame_id)
            posted += 1
        return posted

    def _refill_all_locked(self, generation: GenerationRuntime) -> int:
        return sum(
            self._refill_queue_locked(generation, runtime)
            for runtime in generation.queues.values()
        )

    def frame_counts(self) -> Dict[str, int]:
        with self._lock:
            return self.registry.counts()

    def ring_lengths(self) -> Dict[str, int]:
        with self._lock:
            result: Dict[str, int] = {}
            for queue_id, runtime in self.active.queues.items():
                result[queue_id] = {
                    "fill": len(runtime.fill),
                    "rx": len(runtime.rx),
                    "tx": len(runtime.tx),
                    "completion": len(runtime.completion),
                }
            return result

    def process_ingress(
        self,
        queue_id: str,
        packet: Optional[Packet] = None,
        *,
        recycle: bool = True,
        ingress_vni: Optional[int] = None,
        tenant: Optional[str] = None,
    ) -> ProcessResult:
        with self._lock:
            generation = self.active
            runtime = generation.queues.get(queue_id)
            if runtime is None:
                raise InvariantViolation(f"unknown queue generation {generation.generation}: {queue_id}")
            if packet is None:
                packet = Packet(
                    packet_id=f"auto-{queue_id}-{self._event_seq + 1}",
                    ingress_vni=ingress_vni if ingress_vni is not None else runtime.config.vni,
                    tenant=tenant or runtime.config.tenant,
                )
            try:
                fill_lease = runtime.fill.pop()
            except Exception as exc:
                raise InvariantViolation(f"queue {queue_id} has no fill frame") from exc

            self.registry.take_fill(fill_lease)
            self.budget.reserve_pending_reference()
            self._record(
                "INGRESS",
                generation=generation.generation,
                queue_id=queue_id,
                ring="fill",
                frame_id=fill_lease.frame_id,
                token=fill_lease.token,
                packet_id=packet.packet_id,
                ingress_vni=packet.ingress_vni,
            )

            rule = self._select_rule(generation, queue_id, packet.ingress_vni)
            if rule is not None:
                decision = Decision(
                    action=rule.action,
                    target_vni=rule.target_vni,
                    rule_id=rule.rule_id,
                    rule_version=rule.version,
                    generation=generation.generation,
                    queue_id=queue_id,
                    frame_id=fill_lease.frame_id,
                    lease_token=fill_lease.token,
                )
                delivered = True
            else:
                decision = Decision(
                    action="pass",
                    target_vni=None,
                    rule_id=None,
                    rule_version=generation.program_version,
                    generation=generation.generation,
                    queue_id=queue_id,
                    frame_id=fill_lease.frame_id,
                    lease_token=fill_lease.token,
                    reason="no matching redirect rule",
                )
                delivered = True
            self._record("DECISION", **decision.to_dict())

            result = ProcessResult(
                packet=packet,
                frame_id=fill_lease.frame_id,
                decision=decision,
                queue_id=queue_id,
                generation=generation.generation,
                lease=fill_lease,
                delivered=delivered,
            )
            if recycle:
                self._recycle_ingress_locked(result)
            else:
                self._open_rx[fill_lease.token] = result
            return result

    def _recycle_ingress_locked(self, result: ProcessResult) -> RingLease:
        lease = result.lease
        assert lease is not None
        generation = self.active if result.generation == self.active.generation else None
        if generation is None:
            raise GenerationFenced(
                f"cannot recycle ingress from generation {result.generation} after commit"
            )
        runtime = generation.queues[result.queue_id]
        token = self.registry.recycle_rx_to_fill(lease)
        new_lease = RingLease(
            frame_id=lease.frame_id,
            generation=generation.generation,
            queue_id=result.queue_id,
            token=token,
            kind="fill",
            packet_id=result.packet.packet_id,
        )
        runtime.fill.push(new_lease)
        self.budget.release_pending_reference()
        self._record(
            "FILL_POST",
            generation=generation.generation,
            queue_id=result.queue_id,
            ring="fill",
            frame_id=lease.frame_id,
            token=token,
            packet_id=result.packet.packet_id,
            recycle_from="rx",
        )
        result.lease = new_lease
        return new_lease

    def recycle_ingress(self, result: ProcessResult) -> RingLease:
        with self._lock:
            self._open_rx.pop(result.decision.lease_token, None)
            return self._recycle_ingress_locked(result)

    def submit_tx(
        self,
        queue_id: str,
        packet: Optional[Packet] = None,
        *,
        frame_id: Optional[int] = None,
    ) -> TxSubmission:
        with self._lock:
            generation = self.active
            runtime = generation.queues.get(queue_id)
            if runtime is None:
                raise InvariantViolation(f"unknown TX queue {queue_id}")
            if len(runtime.tx) >= runtime.tx.capacity:
                raise RingFull(f"TX ring {queue_id} is full")
            if packet is None:
                packet = Packet(
                    packet_id=f"tx-{queue_id}-{self._event_seq + 1}",
                    ingress_vni=runtime.config.vni,
                    tenant=runtime.config.tenant,
                )
            if frame_id is None:
                frame = self.registry.allocate_free()
                frame_id = frame.frame_id
            self.budget.reserve_pending_reference()
            token = self.registry.begin_tx(frame_id, generation.generation, queue_id)
            lease = RingLease(
                frame_id=frame_id,
                generation=generation.generation,
                queue_id=queue_id,
                token=token,
                kind="tx",
                packet_id=packet.packet_id,
            )
            runtime.tx.push(lease)
            self._record(
                "TX_SUBMIT",
                generation=generation.generation,
                queue_id=queue_id,
                ring="tx",
                frame_id=frame_id,
                token=token,
                packet_id=packet.packet_id,
                source="free",
            )
            return TxSubmission(
                packet=packet,
                frame_id=frame_id,
                generation=generation.generation,
                queue_id=queue_id,
                lease=lease,
            )

    def submit_ingress_as_tx(self, result: ProcessResult) -> TxSubmission:
        with self._lock:
            generation = self.active
            if result.generation != generation.generation:
                raise GenerationFenced(
                    f"ingress generation {result.generation} is not active {generation.generation}"
                )
            runtime = generation.queues[result.queue_id]
            lease = result.lease
            assert lease is not None
            if len(runtime.tx) >= runtime.tx.capacity:
                raise RingFull(f"TX ring {result.queue_id} is full")
            self._open_rx.pop(lease.token, None)
            self.registry.convert_rx_to_tx(lease)
            tx_lease = RingLease(
                frame_id=lease.frame_id,
                generation=generation.generation,
                queue_id=result.queue_id,
                token=lease.token,
                kind="tx",
                packet_id=result.packet.packet_id,
            )
            runtime.tx.push(tx_lease)
            self._record(
                "TX_SUBMIT",
                generation=generation.generation,
                queue_id=result.queue_id,
                ring="tx",
                frame_id=lease.frame_id,
                token=lease.token,
                packet_id=result.packet.packet_id,
                source="ingress",
            )
            return TxSubmission(
                packet=result.packet,
                frame_id=lease.frame_id,
                generation=generation.generation,
                queue_id=result.queue_id,
                lease=tx_lease,
            )

    def post_completions(self, queue_id: str, count: Optional[int] = None) -> List[RingLease]:
        with self._lock:
            generation = self.active
            runtime = generation.queues[queue_id]
            requested = len(runtime.tx) if count is None else min(count, len(runtime.tx))
            if len(runtime.completion) + requested > runtime.completion.capacity:
                raise RingFull(
                    f"completion ring {queue_id} cannot accept {requested} completions"
                )
            completions: List[RingLease] = []
            for _ in range(requested):
                tx_lease = runtime.tx.pop()
                self._record(
                    "TX_POP",
                    generation=generation.generation,
                    queue_id=queue_id,
                    ring="tx",
                    frame_id=tx_lease.frame_id,
                    token=tx_lease.token,
                )
                self.registry.mark_completion(tx_lease)
                completion_lease = RingLease(
                    frame_id=tx_lease.frame_id,
                    generation=generation.generation,
                    queue_id=queue_id,
                    token=tx_lease.token,
                    kind="completion",
                    packet_id=tx_lease.packet_id,
                )
                runtime.completion.push(completion_lease)
                self._record(
                    "COMPLETION_POST",
                    generation=generation.generation,
                    queue_id=queue_id,
                    ring="completion",
                    frame_id=completion_lease.frame_id,
                    token=completion_lease.token,
                    packet_id=completion_lease.packet_id,
                )
                completions.append(completion_lease)
            return completions

    def reap_completions(
        self,
        queue_id: str,
        count: Optional[int] = None,
        *,
        recycle: bool = False,
    ) -> List[int]:
        with self._lock:
            generation = self.active
            runtime = generation.queues[queue_id]
            requested = len(runtime.completion) if count is None else min(count, len(runtime.completion))
            reaped: List[int] = []
            for _ in range(requested):
                completion_lease = runtime.completion.pop()
                self.registry.reap_completion(completion_lease)
                self.budget.release_pending_reference()
                self._record(
                    "COMPLETION_REAP",
                    generation=generation.generation,
                    queue_id=queue_id,
                    ring="completion",
                    frame_id=completion_lease.frame_id,
                    token=completion_lease.token,
                )
                reaped.append(completion_lease.frame_id)
                if recycle and len(runtime.fill) < runtime.fill.capacity:
                    self._post_frame_to_fill_locked(
                        generation, runtime, completion_lease.frame_id,
                        completion_lease.packet_id,
                    )
            return reaped

    def _drain_generation_locked(self, generation: GenerationRuntime) -> Dict[str, int]:
        drained_rx = 0
        drained_tx = 0
        reaped_completions = 0

        for token, result in list(self._open_rx.items()):
            if result.generation != generation.generation:
                continue
            runtime = generation.queues[result.queue_id]
            lease = result.lease
            assert lease is not None
            self._open_rx.pop(token, None)
            new_token = self.registry.recycle_rx_to_fill(lease)
            self.budget.release_pending_reference()
            fill_lease = RingLease(
                frame_id=lease.frame_id,
                generation=generation.generation,
                queue_id=result.queue_id,
                token=new_token,
                kind="fill",
                packet_id=result.packet.packet_id,
            )
            if len(runtime.fill) < runtime.fill.capacity:
                runtime.fill.push(fill_lease)
                self._record(
                    "FILL_POST",
                    generation=generation.generation,
                    queue_id=result.queue_id,
                    ring="fill",
                    frame_id=lease.frame_id,
                    token=new_token,
                    packet_id=result.packet.packet_id,
                    drain="rx",
                )
            else:
                self.registry.reclaim_fill(fill_lease)
                self._record(
                    "FILL_RECLAIM",
                    generation=generation.generation,
                    queue_id=result.queue_id,
                    ring="fill",
                    frame_id=lease.frame_id,
                    token=new_token,
                    drain="rx-full",
                )
            drained_rx += 1

        for runtime in generation.queues.values():
            while runtime.tx:
                tx_lease = runtime.tx.pop()
                self._record(
                    "TX_POP",
                    generation=generation.generation,
                    queue_id=runtime.config.queue_id,
                    ring="tx",
                    frame_id=tx_lease.frame_id,
                    token=tx_lease.token,
                    drain="tx",
                )
                self.registry.mark_completion(tx_lease)
                completion_lease = RingLease(
                    frame_id=tx_lease.frame_id,
                    generation=generation.generation,
                    queue_id=runtime.config.queue_id,
                    token=tx_lease.token,
                    kind="completion",
                    packet_id=tx_lease.packet_id,
                )
                if len(runtime.completion) >= runtime.completion.capacity:
                    raise InvariantViolation(
                        f"completion ring {runtime.config.queue_id} full during generation drain"
                    )
                runtime.completion.push(completion_lease)
                self._record(
                    "COMPLETION_POST",
                    generation=generation.generation,
                    queue_id=runtime.config.queue_id,
                    ring="completion",
                    frame_id=completion_lease.frame_id,
                    token=completion_lease.token,
                    drain="tx",
                )
                drained_tx += 1

        for runtime in generation.queues.values():
            while runtime.completion:
                completion_lease = runtime.completion.pop()
                self.registry.reap_completion(completion_lease)
                self.budget.release_pending_reference()
                reaped_completions += 1
                self._record(
                    "COMPLETION_REAP",
                    generation=generation.generation,
                    queue_id=runtime.config.queue_id,
                    ring="completion",
                    frame_id=completion_lease.frame_id,
                    token=completion_lease.token,
                    drain="completion",
                )
                if len(runtime.fill) < runtime.fill.capacity:
                    self._post_frame_to_fill_locked(
                        generation,
                        runtime,
                        completion_lease.frame_id,
                        completion_lease.packet_id,
                    )
        return {
            "drained_rx": drained_rx,
            "drained_tx": drained_tx,
            "reaped_completions": reaped_completions,
        }

    def switch_generation(
        self,
        program_version: str,
        rules: Tuple[RedirectRule, ...] | List[RedirectRule],
        queues: Tuple[QueueConfig, ...] | List[QueueConfig],
        switch_id: str = "generation-switch",
        new_generation: Optional[int] = None,
    ) -> SwitchResult:
        started = self._clock()
        with self._lock:
            old = self.active
            new_id = old.generation + 1 if new_generation is None else new_generation
            if new_id <= old.generation:
                raise InvariantViolation(
                    f"generation ids must advance: old={old.generation} new={new_id}"
                )
            try:
                staged = self._build_generation(
                    generation=new_id,
                    program_version=program_version,
                    rules=tuple(rules),
                    queues=tuple(queues),
                    switch_id=switch_id,
                )
                self.budget.reserve_ring(staged.ring_bytes)
            except Exception as exc:
                duration = self._clock() - started
                reason = f"{type(exc).__name__}: {exc}"
                result = SwitchResult(
                    switch_id=switch_id,
                    old_generation=old.generation,
                    new_generation=new_id,
                    committed=False,
                    duration_seconds=duration,
                    rollback_reason=reason,
                )
                self._record(
                    "GENERATION_ROLLBACK",
                    generation=new_id,
                    switch_id=switch_id,
                    reason=reason,
                )
                return result

            drain_stats = self._drain_generation_locked(old)
            reclaimed_fill = 0
            for runtime in old.queues.values():
                while runtime.fill:
                    lease = runtime.fill.pop()
                    self.registry.reclaim_fill(lease)
                    reclaimed_fill += 1
                    self._record(
                        "FILL_RECLAIM",
                        generation=old.generation,
                        queue_id=runtime.config.queue_id,
                        ring="fill",
                        frame_id=lease.frame_id,
                        token=lease.token,
                        switch_id=switch_id,
                    )

            self.registry.assert_single_owner()
            old.status = GenerationStatus.RETIRED
            staged.status = GenerationStatus.ACTIVE
            self.active = staged
            self._switch_count += 1
            self._record(
                "GENERATION_COMMIT",
                generation=new_id,
                switch_id=switch_id,
                program_version=program_version,
                ring_capacities=self._ring_capacity_map(staged),
            )
            refilled = self._refill_all_locked(staged)
            self.budget.release_ring(old.ring_bytes)
            self.registry.assert_single_owner()

            result = SwitchResult(
                switch_id=switch_id,
                old_generation=old.generation,
                new_generation=new_id,
                committed=True,
                duration_seconds=self._clock() - started,
                drained_rx=drain_stats["drained_rx"],
                drained_tx=drain_stats["drained_tx"],
                reaped_completions=drain_stats["reaped_completions"],
                reclaimed_fill=reclaimed_fill,
                refilled=refilled,
            )
            self._record("SWITCH_COMMIT_RESULT", **result.to_dict())
            return result

    def audit_trace(self) -> AuditReport:
        with self._lock:
            return TraceAuditor().audit(self.trace.events)

    def audit_state(self) -> AuditReport:
        with self._lock:
            self.registry.assert_single_owner()
            for runtime in self.active.queues.values():
                for ring, expected_state in (
                    (runtime.fill, FrameState.FILL),
                    (runtime.tx, FrameState.TX),
                    (runtime.completion, FrameState.COMPLETION),
                ):
                    for lease in ring.snapshot():
                        frame = self.registry.get(lease.frame_id)
                        if frame.state != expected_state:
                            raise InvariantViolation(
                                f"ring {ring.name} contains frame in state {frame.state}"
                            )
                        if frame.token != lease.token:
                            raise InvariantViolation(f"ring {ring.name} stale token")
            usage = self.budget.usage()
            if usage["ring_bytes"] > usage["limit_ring_bytes"]:
                raise MemoryLimitExceeded("ring budget exceeded")
            if usage["total_bytes"] > usage["limit_total_bytes"]:
                raise MemoryLimitExceeded("total budget exceeded")
            if usage["pending_reference_count"] > usage["limit_pending_references"]:
                raise MemoryLimitExceeded("pending reference budget exceeded")
            return self.audit_trace()
