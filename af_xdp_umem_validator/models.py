"""Immutable domain objects and deterministic report shapes."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

FRAME_SIZE = 4096
DESCRIPTOR_SLOT_BYTES = 64
RING_HEADER_BYTES = 64
PENDING_REFERENCE_BYTES = 64


class FrameState:
    FREE = "free"
    FILL = "fill"
    RX = "rx"
    TX = "tx"
    COMPLETION = "completion"


class GenerationStatus:
    ACTIVE = "active"
    STAGING = "staging"
    RETIRED = "retired"


@dataclass(frozen=True)
class QueueConfig:
    """Capacity of the four AF_XDP rings owned by one receive queue."""

    queue_id: str
    vni: int
    tenant: str
    fill_capacity: int = 64
    rx_capacity: int = 64
    tx_capacity: int = 64
    completion_capacity: int = 64
    slot_bytes: int = DESCRIPTOR_SLOT_BYTES
    header_bytes: int = RING_HEADER_BYTES

    def __post_init__(self) -> None:
        if not self.queue_id:
            raise ValueError("queue_id is required")
        if self.vni < 0:
            raise ValueError("vni must be non-negative")
        for name, value in (
            ("fill_capacity", self.fill_capacity),
            ("rx_capacity", self.rx_capacity),
            ("tx_capacity", self.tx_capacity),
            ("completion_capacity", self.completion_capacity),
        ):
            if not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be positive")
        if self.slot_bytes <= 0 or self.header_bytes < 0:
            raise ValueError("ring byte accounting must be positive")

    def capacities(self) -> Dict[str, int]:
        return {
            "fill": self.fill_capacity,
            "rx": self.rx_capacity,
            "tx": self.tx_capacity,
            "completion": self.completion_capacity,
        }

    def ring_memory_bytes(self) -> int:
        return sum(self.capacities().values()) * self.slot_bytes + 4 * self.header_bytes

    def to_dict(self) -> Dict[str, Any]:
        return {
            "queue_id": self.queue_id,
            "vni": self.vni,
            "tenant": self.tenant,
            **self.capacities(),
            "ring_memory_bytes": self.ring_memory_bytes(),
        }


@dataclass(frozen=True)
class RedirectRule:
    """One generation-scoped XDP redirect rule."""

    rule_id: str
    source_vni: int
    target_vni: int
    queue_id: str
    version: str = "v1"
    action: str = "redirect"

    def matches(self, vni: int, queue_id: Optional[str] = None) -> bool:
        if self.source_vni != vni:
            return False
        return queue_id is None or self.queue_id == queue_id

    def to_dict(self) -> Dict[str, Any]:
        return {
            "rule_id": self.rule_id,
            "source_vni": self.source_vni,
            "target_vni": self.target_vni,
            "queue_id": self.queue_id,
            "version": self.version,
            "action": self.action,
        }


@dataclass(frozen=True)
class ProgramSpec:
    version: str
    rules: Tuple[RedirectRule, ...] = ()

    def __post_init__(self) -> None:
        if not self.version:
            raise ValueError("program version is required")


@dataclass(frozen=True)
class Packet:
    packet_id: str
    ingress_vni: int
    tenant: str
    size: int = 128
    sequence: int = 0


@dataclass
class RingLease:
    """A descriptor/frame lease carried by one ring."""

    frame_id: int
    generation: int
    queue_id: str
    token: int
    kind: str
    packet_id: str = ""
    sequence: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "frame_id": self.frame_id,
            "generation": self.generation,
            "queue_id": self.queue_id,
            "token": self.token,
            "kind": self.kind,
            "packet_id": self.packet_id,
            "sequence": self.sequence,
        }


@dataclass(frozen=True)
class Decision:
    action: str
    target_vni: Optional[int]
    rule_id: Optional[str]
    rule_version: str
    generation: int
    queue_id: str
    frame_id: int
    lease_token: int
    reason: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class ProcessResult:
    packet: Packet
    frame_id: int
    decision: Decision
    queue_id: str
    generation: int
    lease: Optional[RingLease] = None
    delivered: bool = True

    @property
    def target_vni(self) -> Optional[int]:
        return self.decision.target_vni


@dataclass
class TxSubmission:
    packet: Packet
    frame_id: int
    generation: int
    queue_id: str
    lease: RingLease


@dataclass
class SwitchResult:
    switch_id: str
    old_generation: int
    new_generation: int
    committed: bool
    duration_seconds: float
    drained_rx: int = 0
    drained_tx: int = 0
    reaped_completions: int = 0
    reclaimed_fill: int = 0
    refilled: int = 0
    rollback_reason: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "switch_id": self.switch_id,
            "old_generation": self.old_generation,
            "new_generation": self.new_generation,
            "committed": self.committed,
            "duration_seconds": self.duration_seconds,
            "drained_rx": self.drained_rx,
            "drained_tx": self.drained_tx,
            "reaped_completions": self.reaped_completions,
            "reclaimed_fill": self.reclaimed_fill,
            "refilled": self.refilled,
            "rollback_reason": self.rollback_reason,
        }


@dataclass(frozen=True)
class AuditIssue:
    code: str
    message: str
    event_index: int = -1
    frame_id: Optional[int] = None
    queue_id: Optional[str] = None
    generation: Optional[int] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "event_index": self.event_index,
            "frame_id": self.frame_id,
            "queue_id": self.queue_id,
            "generation": self.generation,
        }


@dataclass
class AuditReport:
    ok: bool
    violations: List[Dict[str, Any]] = field(default_factory=list)
    issues: List[AuditIssue] = field(default_factory=list)
    checked_entries: int = 0
    active_generation: Optional[int] = None
    event_count: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "ok": self.ok,
            "violations": [issue.to_dict() for issue in self.issues],
            "issues": [issue.code for issue in self.issues],
            "checked_entries": self.checked_entries,
            "active_generation": self.active_generation,
            "event_count": self.event_count,
        }
