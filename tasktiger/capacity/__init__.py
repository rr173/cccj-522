"""
Cross-Redis capacity pool for TaskTiger.

This package adds a global per-inspection-line quota on top of several
independent TaskTiger backend Redis instances. The quota state lives in a
separate coordinator Redis; backends store and execute tasks with the
unmodified TaskTiger machinery.
"""

from .backends import Backend, BackendRegistry
from .exceptions import (
    BackendNotFound,
    CapacityError,
    NoActiveBackend,
    QuotaExhausted,
    QuotaNotConfigured,
)
from .pool import (
    ACCEPTED,
    DUPLICATE,
    REJECTED,
    CapacityPool,
    CapacityStatus,
    RegistrationResult,
)
from .reconcile import ReconcileReport, Reconciler
from .worker import CapacityWorker

__all__ = [
    "ACCEPTED",
    "DUPLICATE",
    "REJECTED",
    "Backend",
    "BackendRegistry",
    "BackendNotFound",
    "CapacityError",
    "CapacityPool",
    "CapacityStatus",
    "CapacityWorker",
    "NoActiveBackend",
    "QuotaExhausted",
    "QuotaNotConfigured",
    "ReconcileReport",
    "Reconciler",
    "RegistrationResult",
]
