"""Bounded FIFO descriptor rings with explicit memory reservations."""

from __future__ import annotations

from collections import deque
from typing import Deque, Generic, Iterator, List, Optional, TypeVar

from .errors import RingEmpty, RingFull

T = TypeVar("T")


class BoundedRing(Generic[T]):
    """A power-of-two-style bounded ring used as a deterministic AF_XDP model."""

    def __init__(
        self,
        name: str,
        capacity: int,
        slot_bytes: int = 64,
        header_bytes: int = 64,
    ) -> None:
        if capacity <= 0:
            raise ValueError("ring capacity must be positive")
        self.name = name
        self.capacity = capacity
        self.slot_bytes = slot_bytes
        self.header_bytes = header_bytes
        self._items: Deque[T] = deque()
        self.sequence = 0
        self.high_water = 0
        self.reserved_bytes = capacity * slot_bytes + header_bytes

    @property
    def memory_bytes(self) -> int:
        return self.reserved_bytes

    def push(self, item: T) -> T:
        if len(self._items) >= self.capacity:
            raise RingFull(f"ring {self.name} is full: capacity={self.capacity}")
        self.sequence += 1
        if hasattr(item, "sequence") and not getattr(item, "sequence", 0):
            try:
                object.__setattr__(item, "sequence", self.sequence)
            except (AttributeError, TypeError):
                pass
        self._items.append(item)
        self.high_water = max(self.high_water, len(self._items))
        return item

    def pop(self) -> T:
        if not self._items:
            raise RingEmpty(f"ring {self.name} is empty")
        return self._items.popleft()

    def peek(self) -> Optional[T]:
        return self._items[0] if self._items else None

    def drain(self) -> List[T]:
        items = list(self._items)
        self._items.clear()
        return items

    def __len__(self) -> int:
        return len(self._items)

    def __bool__(self) -> bool:
        return bool(self._items)

    def __iter__(self) -> Iterator[T]:
        return iter(self._items)

    def snapshot(self) -> List[T]:
        return list(self._items)
