"""Event recording and independent trace auditing."""

from __future__ import annotations

from typing import Any, Dict, Iterable, List, Optional

from .models import AuditIssue, AuditReport


class TraceRecorder:
    def __init__(self, max_events: int = 20000) -> None:
        if max_events < 0:
            raise ValueError("max_events must be non-negative")
        self.max_events = max_events
        self.events: List[Dict[str, Any]] = []
        self.dropped_events = 0

    def record(self, event: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        if len(self.events) >= self.max_events:
            self.dropped_events += 1
            return None
        self.events.append(event)
        return event

    def __len__(self) -> int:
        return len(self.events)


class TraceAuditor:
    """Replays a trace and detects ownership, fencing, and ring-capacity faults."""

    def audit(self, events: Iterable[Dict[str, Any]]) -> AuditReport:
        event_list = list(events)
        issues: List[AuditIssue] = []
        owner: Dict[int, Dict[str, Any]] = {}
        capacities: Dict[tuple, int] = {}
        ring_lengths: Dict[tuple, int] = {}
        active_generation: Optional[int] = None
        checked_entries = 0

        def add(code: str, message: str, index: int, event: Dict[str, Any]) -> None:
            issues.append(
                AuditIssue(
                    code=code,
                    message=message,
                    event_index=index,
                    frame_id=event.get("frame_id"),
                    queue_id=event.get("queue_id"),
                    generation=event.get("generation"),
                )
            )

        for index, event in enumerate(event_list):
            event_type = event.get("type", "")
            frame_id = event.get("frame_id")
            generation = event.get("generation")
            queue_id = event.get("queue_id")
            ring_name = event.get("ring", event_type)
            ring_key = (generation, queue_id, ring_name)

            if event_type == "RING_CREATE":
                capacity = int(event.get("capacity", 0))
                capacities[ring_key] = capacity
                ring_lengths[ring_key] = 0
                continue

            if event_type == "GENERATION_COMMIT":
                active_generation = generation
                for ring_key_text, capacity in (event.get("ring_capacities") or {}).items():
                    if isinstance(ring_key_text, str) and "|" in ring_key_text:
                        gid_text, queue, ring = ring_key_text.split("|", 2)
                        try:
                            gid = int(gid_text)
                        except ValueError:
                            gid = gid_text
                        capacities[(gid, queue, ring)] = int(capacity)
                        ring_lengths.setdefault((gid, queue, ring), 0)
                continue

            if event_type == "DECISION":
                checked_entries += 1
                if active_generation is not None and generation is not None:
                    if int(generation) < int(active_generation):
                        add(
                            "STALE_GENERATION_DECISION",
                            f"decision from generation {generation} after commit {active_generation}",
                            index,
                            event,
                        )
                continue

            if frame_id is None:
                continue
            checked_entries += 1
            current = owner.get(frame_id)

            if event_type in {"FILL_POST", "FILL_RETURN", "RX_RECYCLE"}:
                if event_type == "FILL_POST":
                    ring_lengths[ring_key] = ring_lengths.get(ring_key, 0) + 1
                    capacity = capacities.get(ring_key)
                    if capacity is not None and ring_lengths[ring_key] > capacity:
                        add(
                            "RING_CAPACITY_EXCEEDED",
                            f"{ring_name} capacity {capacity} exceeded at event {index}",
                            index,
                            event,
                        )
                if current is not None and current["state"] != "free":
                    expected_queue = current.get("queue_id")
                    if expected_queue != queue_id:
                        add(
                            "WRONG_FILL_QUEUE",
                            f"frame {frame_id} returned to {queue_id} while owned by {expected_queue}",
                            index,
                            event,
                        )
                    elif current["state"] == "fill" and event_type == "FILL_POST":
                        add(
                            "FRAME_REUSE",
                            f"frame {frame_id} was posted to fill twice without release",
                            index,
                            event,
                        )
                    elif current["state"] not in {"rx", "completion"}:
                        add(
                            "FRAME_REUSE",
                            f"frame {frame_id} reused from state {current['state']}",
                            index,
                            event,
                        )
                owner[frame_id] = {
                    "state": "fill",
                    "generation": generation,
                    "queue_id": queue_id,
                    "token": event.get("token"),
                }

            elif event_type in {"FILL_TAKE", "INGRESS"}:
                if current is None or current["state"] != "fill":
                    add(
                        "FRAME_OWNERSHIP_FAULT",
                        f"frame {frame_id} consumed from fill in state {None if current is None else current['state']}",
                        index,
                        event,
                    )
                elif current.get("queue_id") != queue_id or current.get("generation") != generation:
                    add(
                        "WRONG_FILL_QUEUE",
                        f"frame {frame_id} consumed by {generation}/{queue_id} from {current}",
                        index,
                        event,
                    )
                owner[frame_id] = {
                    "state": "rx",
                    "generation": generation,
                    "queue_id": queue_id,
                    "token": event.get("token"),
                }
                ring_lengths[ring_key] = max(0, ring_lengths.get(ring_key, 1) - 1)

            elif event_type == "TX_SUBMIT":
                if current is not None and current["state"] not in {"free", "rx"}:
                    add(
                        "FRAME_REUSE",
                        f"frame {frame_id} submitted to TX from state {current['state']}",
                        index,
                        event,
                    )
                owner[frame_id] = {
                    "state": "tx",
                    "generation": generation,
                    "queue_id": queue_id,
                    "token": event.get("token"),
                }
                ring_lengths[ring_key] = ring_lengths.get(ring_key, 0) + 1
                capacity = capacities.get(ring_key)
                if capacity is not None and ring_lengths[ring_key] > capacity:
                    add(
                        "RING_CAPACITY_EXCEEDED",
                        f"TX ring {ring_name} capacity {capacity} exceeded",
                        index,
                        event,
                    )

            elif event_type == "COMPLETION_POST":
                if current is None or current["state"] != "tx":
                    add(
                        "COMPLETION_OWNERSHIP_FAULT",
                        f"frame {frame_id} completion posted from state {None if current is None else current['state']}",
                        index,
                        event,
                    )
                owner[frame_id] = {
                    "state": "completion",
                    "generation": generation,
                    "queue_id": queue_id,
                    "token": event.get("token"),
                }
                ring_lengths[ring_key] = ring_lengths.get(ring_key, 0) + 1
                capacity = capacities.get(ring_key)
                if capacity is not None and ring_lengths[ring_key] > capacity:
                    add(
                        "RING_CAPACITY_EXCEEDED",
                        f"completion ring {ring_name} capacity {capacity} exceeded",
                        index,
                        event,
                    )

            elif event_type == "COMPLETION_REAP":
                if current is None or current["state"] != "completion":
                    add(
                        "COMPLETION_STALL",
                        f"frame {frame_id} completion reaped from state {None if current is None else current['state']}",
                        index,
                        event,
                    )
                owner[frame_id] = {"state": "free", "generation": None, "queue_id": None, "token": None}
                ring_lengths[ring_key] = max(0, ring_lengths.get(ring_key, 1) - 1)

            elif event_type in {"TX_POP", "RING_POP"}:
                ring_lengths[ring_key] = max(0, ring_lengths.get(ring_key, 1) - 1)

            elif event_type == "FILL_RECLAIM":
                if current is None or current["state"] != "fill":
                    add(
                        "FRAME_OWNERSHIP_FAULT",
                        f"frame {frame_id} reclaim from state {None if current is None else current['state']}",
                        index,
                        event,
                    )
                owner[frame_id] = {"state": "free", "generation": None, "queue_id": None, "token": None}
                ring_lengths[ring_key] = max(0, ring_lengths.get(ring_key, 1) - 1)

        return AuditReport(
            ok=not issues,
            issues=issues,
            violations=[issue.to_dict() for issue in issues],
            checked_entries=checked_entries,
            active_generation=active_generation,
            event_count=len(event_list),
        )
