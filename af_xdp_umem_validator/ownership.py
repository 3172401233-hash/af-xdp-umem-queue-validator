"""Frame ownership registry: every UMEM frame has exactly one owner."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Deque, Dict, List, Optional

from .errors import InvariantViolation
from .models import FRAME_SIZE, FrameState, RingLease


@dataclass
class Frame:
    frame_id: int
    address: int
    state: str = FrameState.FREE
    generation: Optional[int] = None
    queue_id: Optional[str] = None
    token: Optional[int] = None
    lifecycle: int = 0


class FrameRegistry:
    """Central authority for frame state and lease tokens."""

    def __init__(self, frame_count: int, frame_size: int = FRAME_SIZE) -> None:
        if frame_count <= 0:
            raise ValueError("frame_count must be positive")
        self.frame_count = frame_count
        self.frame_size = frame_size
        self.frames: List[Frame] = [
            Frame(frame_id=index, address=index * frame_size)
            for index in range(frame_count)
        ]
        self._free_ids: Deque[int] = deque(range(frame_count))
        self._token_serial = 0

    def new_token(self) -> int:
        self._token_serial += 1
        return self._token_serial

    def _remove_free_id(self, frame_id: int) -> None:
        try:
            self._free_ids.remove(frame_id)
        except ValueError:
            pass

    def get(self, frame_id: int) -> Frame:
        if not isinstance(frame_id, int) or not 0 <= frame_id < self.frame_count:
            raise InvariantViolation(f"unknown UMEM frame id: {frame_id!r}")
        return self.frames[frame_id]

    def allocate_free(self) -> Frame:
        if not self._free_ids:
            raise InvariantViolation("no free UMEM frame available")
        frame_id = self._free_ids.popleft()
        frame = self.frames[frame_id]
        if frame.state != FrameState.FREE:
            raise InvariantViolation(
                f"frame {frame_id} was allocated while state={frame.state}"
            )
        frame.state = FrameState.FREE
        frame.generation = None
        frame.queue_id = None
        frame.token = None
        frame.lifecycle += 1
        return frame

    def counts(self) -> Dict[str, int]:
        result = {state: 0 for state in (
            FrameState.FREE,
            FrameState.FILL,
            FrameState.RX,
            FrameState.TX,
            FrameState.COMPLETION,
        )}
        for frame in self.frames:
            result[frame.state] += 1
        return result

    def post_fill(self, frame_id: int, generation: int, queue_id: str) -> int:
        frame = self.get(frame_id)
        if frame.state != FrameState.FREE:
            raise InvariantViolation(
                f"frame {frame_id} cannot enter fill ring from state {frame.state}"
            )
        self._remove_free_id(frame_id)
        token = self.new_token()
        frame.state = FrameState.FILL
        frame.generation = generation
        frame.queue_id = queue_id
        frame.token = token
        frame.lifecycle += 1
        return token

    def _require_lease(
        self,
        lease: RingLease,
        expected_state: str,
        *,
        check_token: bool = True,
    ) -> Frame:
        frame = self.get(lease.frame_id)
        if frame.state != expected_state:
            raise InvariantViolation(
                f"frame {lease.frame_id} expected {expected_state}, actual {frame.state}"
            )
        if frame.generation != lease.generation:
            raise InvariantViolation(
                f"frame {lease.frame_id} generation mismatch: "
                f"registry={frame.generation} lease={lease.generation}"
            )
        if frame.queue_id != lease.queue_id:
            raise InvariantViolation(
                f"frame {lease.frame_id} queue mismatch: "
                f"registry={frame.queue_id} lease={lease.queue_id}"
            )
        if check_token and frame.token != lease.token:
            raise InvariantViolation(
                f"frame {lease.frame_id} lease token mismatch: "
                f"registry={frame.token} lease={lease.token}"
            )
        return frame

    def take_fill(self, lease: RingLease) -> Frame:
        frame = self._require_lease(lease, FrameState.FILL)
        frame.state = FrameState.RX
        return frame

    def begin_tx(self, frame_id: int, generation: int, queue_id: str) -> int:
        frame = self.get(frame_id)
        if frame.state != FrameState.FREE:
            raise InvariantViolation(
                f"frame {frame_id} cannot be allocated for TX from state {frame.state}"
            )
        self._remove_free_id(frame_id)
        token = self.new_token()
        frame.state = FrameState.TX
        frame.generation = generation
        frame.queue_id = queue_id
        frame.token = token
        frame.lifecycle += 1
        return token

    def convert_rx_to_tx(self, lease: RingLease) -> Frame:
        frame = self._require_lease(lease, FrameState.RX)
        frame.state = FrameState.TX
        return frame

    def mark_completion(self, lease: RingLease) -> Frame:
        frame = self._require_lease(lease, FrameState.TX)
        frame.state = FrameState.COMPLETION
        return frame

    def reap_completion(self, lease: RingLease) -> Frame:
        frame = self._require_lease(lease, FrameState.COMPLETION)
        frame.state = FrameState.FREE
        frame.generation = None
        frame.queue_id = None
        frame.token = None
        self._free_ids.append(frame.frame_id)
        return frame

    def recycle_rx_to_fill(self, lease: RingLease) -> int:
        frame = self._require_lease(lease, FrameState.RX)
        token = self.new_token()
        frame.state = FrameState.FILL
        frame.token = token
        frame.lifecycle += 1
        return token

    def reclaim_fill(self, lease: RingLease) -> Frame:
        frame = self._require_lease(lease, FrameState.FILL)
        frame.state = FrameState.FREE
        frame.generation = None
        frame.queue_id = None
        frame.token = None
        self._free_ids.append(frame.frame_id)
        return frame

    def force_free_for_rollback_test(self, frame_id: int) -> None:
        frame = self.get(frame_id)
        frame.state = FrameState.FREE
        frame.generation = None
        frame.queue_id = None
        frame.token = None
        if frame_id not in self._free_ids:
            self._free_ids.append(frame_id)

    def assert_single_owner(self) -> None:
        seen_free = set(self._free_ids)
        if len(seen_free) != len(self._free_ids):
            raise InvariantViolation("free frame queue contains duplicate frame ids")
        for frame in self.frames:
            if frame.state == FrameState.FREE:
                if frame.frame_id not in seen_free:
                    raise InvariantViolation(f"free frame {frame.frame_id} missing from free queue")
            elif frame.frame_id in seen_free:
                raise InvariantViolation(f"frame {frame.frame_id} is both free and owned")
            if frame.state not in (FrameState.FREE,):
                if frame.generation is None or frame.queue_id is None or frame.token is None:
                    raise InvariantViolation(
                        f"owned frame {frame.frame_id} has incomplete ownership metadata"
                    )
