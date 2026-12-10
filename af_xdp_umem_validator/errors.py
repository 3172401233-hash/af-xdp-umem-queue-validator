"""Domain errors for the AF_XDP UMEM generation validator."""

from __future__ import annotations


class AfXdpValidatorError(Exception):
    """Base class for all validator failures."""


class InvariantViolation(AfXdpValidatorError):
    """A frame, ring, generation, or trace invariant was violated."""


class MemoryLimitExceeded(AfXdpValidatorError):
    """A configured hard memory or reference ceiling was exceeded."""


class RingFull(AfXdpValidatorError):
    """A bounded descriptor ring cannot accept another entry."""


class RingEmpty(AfXdpValidatorError):
    """A bounded descriptor ring has no entry to consume."""


class GenerationFenced(AfXdpValidatorError):
    """An operation used a stale generation, queue, or lease token."""


class SwitchRollback(AfXdpValidatorError):
    """A switch could not be staged and the previous generation remains active."""
