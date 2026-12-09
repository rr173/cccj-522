"""
Online migration of scheduled TaskTiger tasks between two Redis instances.

This package moves one-time reservations (tasks in the SCHEDULED state) per
queue from an old Redis to a new Redis while submitters, workers and
customer service keep running:

* :class:`~tasktiger.migration.migrator.QueueMigrator` drains the SCHEDULED
  queue on the old side and installs every reservation on the new side with
  its original id (or a deterministically remapped id when the new side
  already has a *different* task with the same id) and its exact confirmed
  execution time. Reservations expiring mid-migration may be claimed by
  either side, but exactly once.
* :class:`~tasktiger.migration.router.ReservationRouter` lets customer
  service reschedule or cancel by the *original* task id, regardless of
  which side currently holds the reservation, and returns distinguishable
  business results (rescheduled / cancelled / already claimed / not found).
* The status report tells operations when the old Redis can be
  decommissioned: once every queue is sealed and drained, the old Redis can
  go offline immediately -- all pending reservations already live on the new
  Redis, so there is no need to wait for the latest reservation's scheduled
  time.
"""

from .migrator import (
    ALREADY_MIGRATED,
    CLAIMED_ON_OLD,
    DROPPED_ORPHAN,
    MIGRATED,
    MigrationError,
    MigrationStats,
    QueueMigrationStatus,
    QueueMigrator,
)
from .router import (
    ALREADY_CLAIMED,
    CANCELLED,
    NOT_FOUND,
    RESCHEDULED,
    OperationResult,
    ReservationRouter,
    ReservationView,
)

__all__ = [
    "QueueMigrator",
    "MigrationStats",
    "QueueMigrationStatus",
    "MigrationError",
    "MIGRATED",
    "ALREADY_MIGRATED",
    "CLAIMED_ON_OLD",
    "DROPPED_ORPHAN",
    "ReservationRouter",
    "ReservationView",
    "OperationResult",
    "RESCHEDULED",
    "CANCELLED",
    "ALREADY_CLAIMED",
    "NOT_FOUND",
]
