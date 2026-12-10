"""AF_XDP shared UMEM queue generation ownership validator."""

from .acceptance import build_report, run_acceptance_report
from .errors import (
    AfXdpValidatorError,
    GenerationFenced,
    InvariantViolation,
    MemoryLimitExceeded,
    RingEmpty,
    RingFull,
)
from .memory import MemoryBudget, MemoryLimits
from .models import (
    AuditIssue,
    AuditReport,
    Decision,
    FrameState,
    Packet,
    ProcessResult,
    QueueConfig,
    RedirectRule,
    RingLease,
    ProgramSpec,
    SwitchResult,
)
from .plane import UmemPlane
from .scenarios import run_backpressure_drill, run_ownership_drill
from .simulation import SloConfig, run_slo_scenario
from .trace import TraceAuditor, TraceRecorder

__version__ = "1.0.0"

__all__ = [
    "AfXdpValidatorError",
    "AuditIssue",
    "AuditReport",
    "Decision",
    "FrameState",
    "GenerationFenced",
    "InvariantViolation",
    "MemoryBudget",
    "MemoryLimitExceeded",
    "MemoryLimits",
    "Packet",
    "ProcessResult",
    "QueueConfig",
    "RedirectRule",
    "RingLease",
    "ProgramSpec",
    "RingEmpty",
    "RingFull",
    "SwitchResult",
    "TraceAuditor",
    "TraceRecorder",
    "UmemPlane",
    "SloConfig",
    "build_report",
    "run_acceptance_report",
    "run_backpressure_drill",
    "run_ownership_drill",
    "run_slo_scenario",
]
