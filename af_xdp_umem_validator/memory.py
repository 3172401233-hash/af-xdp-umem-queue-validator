"""Hard accounting for UMEM, descriptor rings, completions, and references."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict

from .errors import MemoryLimitExceeded
from .models import FRAME_SIZE, PENDING_REFERENCE_BYTES


@dataclass(frozen=True)
class MemoryLimits:
    frame_count: int
    frame_size: int = FRAME_SIZE
    ring_bytes: int = 64 * 1024 * 1024
    total_bytes: int = 256 * 1024 * 1024
    pending_references: int = 1024
    pending_reference_bytes: int = PENDING_REFERENCE_BYTES

    def __post_init__(self) -> None:
        if self.frame_count <= 0:
            raise ValueError("frame_count must be positive")
        if self.frame_size <= 0:
            raise ValueError("frame_size must be positive")
        if self.ring_bytes <= 0 or self.total_bytes <= 0:
            raise ValueError("memory limits must be positive")
        if self.pending_references <= 0:
            raise ValueError("pending_references must be positive")


class MemoryBudget:
    """Tracks live reservations and peak usage for all four memory classes."""

    def __init__(self, limits: MemoryLimits) -> None:
        self.limits = limits
        self.umem_bytes = limits.frame_count * limits.frame_size
        self.ring_bytes = 0
        self.pending_reference_count = 0
        self.pending_release_bytes = 0
        self.peak_ring_bytes = 0
        self.peak_pending_references = 0
        self.peak_total_bytes = self.umem_bytes

    @property
    def total_bytes(self) -> int:
        return self.umem_bytes + self.ring_bytes + self.pending_release_bytes

    def _check_total(self, additional: int = 0) -> None:
        projected = self.total_bytes + additional
        if projected > self.limits.total_bytes:
            raise MemoryLimitExceeded(
                f"total memory limit exceeded: used={self.total_bytes} "
                f"additional={additional} limit={self.limits.total_bytes}"
            )

    def reserve_ring(self, record_bytes: int) -> None:
        if record_bytes < 0:
            raise ValueError("ring reservation cannot be negative")
        if self.ring_bytes + record_bytes > self.limits.ring_bytes:
            raise MemoryLimitExceeded(
                f"ring memory limit exceeded: used={self.ring_bytes} "
                f"additional={record_bytes} limit={self.limits.ring_bytes}"
            )
        self._check_total(record_bytes)
        self.ring_bytes += record_bytes
        self.peak_ring_bytes = max(self.peak_ring_bytes, self.ring_bytes)
        self.peak_total_bytes = max(self.peak_total_bytes, self.total_bytes)

    def release_ring(self, record_bytes: int) -> None:
        self.ring_bytes = max(0, self.ring_bytes - record_bytes)

    def reserve_pending_reference(self, count: int = 1) -> None:
        if count <= 0:
            raise ValueError("pending reference count must be positive")
        if self.pending_reference_count + count > self.limits.pending_references:
            raise MemoryLimitExceeded(
                f"pending reference limit exceeded: used={self.pending_reference_count} "
                f"additional={count} limit={self.limits.pending_references}"
            )
        record_bytes = count * self.limits.pending_reference_bytes
        self._check_total(record_bytes)
        self.pending_reference_count += count
        self.pending_release_bytes += record_bytes
        self.peak_pending_references = max(
            self.peak_pending_references, self.pending_reference_count
        )
        self.peak_total_bytes = max(self.peak_total_bytes, self.total_bytes)

    def release_pending_reference(self, count: int = 1) -> None:
        count = min(count, self.pending_reference_count)
        if count == 0:
            return
        self.pending_reference_count -= count
        self.pending_release_bytes = max(
            0,
            self.pending_release_bytes
            - count * self.limits.pending_reference_bytes,
        )

    def usage(self) -> Dict[str, Any]:
        return {
            "umem_bytes": self.umem_bytes,
            "ring_bytes": self.ring_bytes,
            "pending_reference_count": self.pending_reference_count,
            "pending_release_bytes": self.pending_release_bytes,
            "total_bytes": self.total_bytes,
            "peak_ring_bytes": self.peak_ring_bytes,
            "peak_pending_references": self.peak_pending_references,
            "peak_total_bytes": self.peak_total_bytes,
            "limit_ring_bytes": self.limits.ring_bytes,
            "limit_total_bytes": self.limits.total_bytes,
            "limit_pending_references": self.limits.pending_references,
        }
