"""
Customer-service router for reservations during and after a Redis migration.

While a queue is being migrated (and after the old Redis is gone), customer
service keeps using the *original* task id it received when the reservation
was created. :class:`ReservationRouter` resolves that id to wherever the
reservation currently lives -- the old Redis, the new Redis, or in flight
between the two -- and applies reschedule/cancel there with TaskTiger's
native atomic operations.

Result codes are distinguishable business results:

* ``RESCHEDULED`` / ``CANCELLED`` -- the operation was applied; a successful
  reschedule means the new time governs, a successful cancel means the
  reservation will never execute.
* ``ALREADY_CLAIMED`` -- a worker already claimed the reservation (it is in
  the QUEUED or ACTIVE state); the operation was not applied.
* ``NOT_FOUND`` -- no such reservation (unknown id, already executed or
  already cancelled).

Lookups follow this order:

1. migration directory on the new Redis (covers every migrated reservation,
   including ones whose id had to be remapped because the new Redis already
   had a different task with the same id);
2. the new Redis directly (reservations submitted after the cutover);
3. the old Redis SCHEDULED queue (not migrated yet);
4. forwarding markers on the old Redis (migration in flight -- the router
   completes the activation via the reconciler instead of failing);
5. QUEUED/ACTIVE on both sides (already claimed).
"""

import datetime
import json
import time
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Optional,
    Union,
    cast,
)

import redis as redis_lib

from .._internal import ACTIVE, ERROR, QUEUED, SCHEDULED, get_timestamp
from ..exceptions import TaskNotFound
from ..task import Task
from .migrator import DEFAULT_KEY_PREFIX, QueueMigrator

if TYPE_CHECKING:
    from ..tasktiger import TaskTiger

RESCHEDULED = "rescheduled"
CANCELLED = "cancelled"
ALREADY_CLAIMED = "already_claimed"
NOT_FOUND = "not_found"

_STATE_SCHEDULED = "scheduled"
_STATE_DISPATCHED = "dispatched"
_STATE_ACTIVATING = "activating"
_STATE_ERROR = "error"
_STATE_GONE = "gone"


@dataclass
class Location:
    """Where a reservation currently lives."""

    side: Optional[str]  # "old" | "new" | None
    nid: str  # effective id on that side
    state: str  # one of the _STATE_* constants
    score: Optional[float] = None


@dataclass
class OperationResult:
    """
    Result of a reschedule/cancel. ``status`` is the distinguishable
    business result; the remaining fields give context for logging/display.
    """

    status: str
    queue: str
    task_id: str  # the original id the caller used
    effective_id: Optional[str] = None  # id on the side it was applied to
    side: Optional[str] = None
    when: Optional[float] = None
    detail: Optional[str] = None

    @property
    def ok(self) -> bool:
        return self.status in (RESCHEDULED, CANCELLED)

    def as_dict(self) -> Dict[str, Any]:
        return {
            "status": self.status,
            "ok": self.ok,
            "queue": self.queue,
            "task_id": self.task_id,
            "effective_id": self.effective_id,
            "side": self.side,
            "when": self.when,
            "detail": self.detail,
        }


@dataclass
class ReservationView:
    """Customer-service view of a reservation, wherever it currently lives."""

    task_id: str
    effective_id: str
    queue: str
    state: str
    side: Optional[str]
    when: Optional[float]
    data: Optional[Dict[str, Any]]

    def as_dict(self) -> Dict[str, Any]:
        return {
            "task_id": self.task_id,
            "effective_id": self.effective_id,
            "queue": self.queue,
            "state": self.state,
            "side": self.side,
            "when": self.when,
            "data": self.data,
        }


class ReservationRouter:
    """
    Routes reschedule/cancel/get operations by original task id to the Redis
    that currently holds the reservation.

    ``old_required`` should be set to False once the old Redis is
    decommissioned: old-side lookups are then skipped instead of raising
    connection errors.
    """

    def __init__(
        self,
        old_tiger: Optional["TaskTiger"],
        new_tiger: "TaskTiger",
        *,
        key_prefix: str = DEFAULT_KEY_PREFIX,
        old_required: bool = True,
        attempts: int = 4,
        retry_sleep: float = 0.05,
        time_func: Callable[[], float] = time.time,
    ) -> None:
        self.old_tiger = old_tiger
        self.new_tiger = new_tiger
        self.key_prefix = key_prefix
        self.old_required = old_required
        self.attempts = attempts
        self.retry_sleep = retry_sleep
        self._time_func = time_func
        self._migrator: Optional[QueueMigrator] = None

    # ------------------------------------------------------------------ keys
    def _mkey(self, *parts: str) -> str:
        return ":".join([self.key_prefix] + list(parts))

    def _dir_key(self, queue: str) -> str:
        return self._mkey("dir", queue)

    def _fwd_key(self, queue: str) -> str:
        return self._mkey("fwd", queue)

    def _pending_key(self, queue: str) -> str:
        return self._mkey("pending", queue)

    # -------------------------------------------------------------- old side
    def _old_zscore(self, state: str, queue: str, task_id: str) -> Optional[float]:
        if self.old_tiger is None:
            return None
        try:
            return self.old_tiger.connection.zscore(
                self.old_tiger._key(state, queue), task_id
            )
        except redis_lib.ConnectionError:
            if self.old_required:
                raise
            return None

    def _old_fwd(self, queue: str, oid: str) -> Optional[Dict[str, Any]]:
        if self.old_tiger is None:
            return None
        try:
            raw = self.old_tiger.connection.hget(self._fwd_key(queue), oid)
        except redis_lib.ConnectionError:
            if self.old_required:
                raise
            return None
        if not raw:
            return None
        try:
            return json.loads(raw)
        except ValueError:
            return None

    # --------------------------------------------------------------- locate
    def _locate_once(self, queue: str, oid: str) -> Location:
        new = self.new_tiger
        conn = new.connection

        # 1. Migration directory: every migrated reservation has an entry.
        nid = cast(Optional[str], conn.hget(self._dir_key(queue), oid))
        if nid is not None:
            score = conn.zscore(new._key(SCHEDULED, queue), nid)
            if score is not None:
                return Location("new", nid, _STATE_SCHEDULED, float(score))
            pipe = conn.pipeline()
            pipe.zscore(new._key(QUEUED, queue), nid)
            pipe.zscore(new._key(ACTIVE, queue), nid)
            pipe.zscore(new._key(ERROR, queue), nid)
            queued, active, error = pipe.execute()
            if queued is not None or active is not None:
                return Location("new", nid, _STATE_DISPATCHED)
            if error is not None:
                return Location("new", nid, _STATE_ERROR)
            return Location(None, nid, _STATE_GONE)

        # 2. Directly on the new Redis (submitted after the cutover).
        score = conn.zscore(new._key(SCHEDULED, queue), oid)
        if score is not None:
            return Location("new", oid, _STATE_SCHEDULED, float(score))

        # 3. Still scheduled on the old Redis (not migrated yet).
        score = self._old_zscore(SCHEDULED, queue, oid)
        if score is not None:
            return Location("old", oid, _STATE_SCHEDULED, float(score))

        # 4. Forwarding marker: migration in flight (or crashed mid-flight).
        fwd = self._old_fwd(queue, oid)
        if fwd is not None:
            nid = str(fwd.get("nid", oid))
            score = conn.zscore(new._key(SCHEDULED, queue), nid)
            if score is not None:
                return Location("new", nid, _STATE_SCHEDULED, float(score))
            pipe = conn.pipeline()
            pipe.zscore(self._pending_key(queue), nid)
            pipe.zscore(new._key(QUEUED, queue), nid)
            pipe.zscore(new._key(ACTIVE, queue), nid)
            pending, queued, active = pipe.execute()
            if pending is not None:
                return Location("new", nid, _STATE_ACTIVATING)
            if queued is not None or active is not None:
                return Location("new", nid, _STATE_DISPATCHED)
            return Location(None, nid, _STATE_GONE)

        # 5. Claimed on either side.
        if (
            conn.zscore(new._key(QUEUED, queue), oid) is not None
            or conn.zscore(new._key(ACTIVE, queue), oid) is not None
        ):
            return Location("new", oid, _STATE_DISPATCHED)
        if (
            self._old_zscore(QUEUED, queue, oid) is not None
            or self._old_zscore(ACTIVE, queue, oid) is not None
        ):
            return Location("old", oid, _STATE_DISPATCHED)

        return Location(None, oid, _STATE_GONE)

    def locate(self, queue: str, oid: str) -> Location:
        """
        Resolve the original task id to its current location, completing any
        in-flight migration activation instead of failing on it.
        """
        for attempt in range(self.attempts):
            location = self._locate_once(queue, oid)
            if location.state != _STATE_ACTIVATING:
                return location
            # The task was committed on the old side but is not visible on
            # the new side yet. Finish the activation via the reconciler
            # rather than reporting a spurious failure.
            self._reconciler().reconcile_pending(queue)
            if attempt + 1 < self.attempts:
                time.sleep(self.retry_sleep)
        return Location(None, oid, _STATE_GONE)

    def _reconciler(self) -> QueueMigrator:
        if self._migrator is None:
            if self.old_tiger is None:
                raise RuntimeError(
                    "cannot reconcile in-flight migrations without the old "
                    "TaskTiger instance"
                )
            self._migrator = QueueMigrator(
                self.old_tiger, self.new_tiger, key_prefix=self.key_prefix
            )
        return self._migrator

    # ------------------------------------------------------------------ get
    def get(self, queue: str, oid: str) -> Optional[ReservationView]:
        """Look up a reservation by its original id, wherever it lives."""
        location = self.locate(queue, oid)
        if location.state == _STATE_GONE:
            return None
        data = None
        if location.side is not None:
            tiger = self._tiger(location.side)
            raw = tiger.connection.get(tiger._key("task", location.nid))
            if raw:
                try:
                    data = json.loads(raw)
                except ValueError:
                    data = None
        return ReservationView(
            task_id=oid,
            effective_id=location.nid,
            queue=queue,
            state=location.state,
            side=location.side,
            when=location.score,
            data=data,
        )

    def _tiger(self, side: str) -> "TaskTiger":
        if side == "new":
            return self.new_tiger
        assert self.old_tiger is not None
        return self.old_tiger

    # ------------------------------------------------------------ reschedule
    def reschedule(
        self,
        queue: str,
        oid: str,
        when: Union[datetime.timedelta, datetime.datetime, float, int],
    ) -> OperationResult:
        """
        Reschedule a reservation by its original id. On success the new time
        governs (the zset score and the payload's scheduled_at are updated
        atomically). Returns ALREADY_CLAIMED if a worker already claimed the
        reservation.
        """
        if isinstance(when, (int, float)):
            ts = float(when)
        else:
            converted = get_timestamp(when)
            assert converted is not None
            ts = converted

        for attempt in range(self.attempts):
            location = self.locate(queue, oid)
            if location.state == _STATE_DISPATCHED:
                return OperationResult(
                    ALREADY_CLAIMED,
                    queue,
                    oid,
                    location.nid,
                    location.side,
                    detail="task already claimed by a worker",
                )
            if location.state != _STATE_SCHEDULED or location.side is None:
                return OperationResult(
                    NOT_FOUND,
                    queue,
                    oid,
                    location.nid,
                    location.side,
                    detail="task not found (state: %s)" % location.state,
                )
            tiger = self._tiger(location.side)
            found = tiger.scripts.update_scheduled_time(
                scheduled_zset_key=tiger._key(SCHEDULED, queue),
                task_data_key=tiger._key("task", location.nid),
                score=ts,
                member=location.nid,
            )
            if found:
                return OperationResult(
                    RESCHEDULED, queue, oid, location.nid, location.side, when=ts
                )
            # Lost a race with the migrator or a worker; re-locate and retry.
            if attempt + 1 < self.attempts:
                time.sleep(self.retry_sleep)
        return OperationResult(
            NOT_FOUND, queue, oid, detail="task moved during the operation"
        )

    # --------------------------------------------------------------- cancel
    def cancel(self, queue: str, oid: str) -> OperationResult:
        """
        Cancel a reservation by its original id. A successfully cancelled
        reservation never executes. Returns ALREADY_CLAIMED if a worker
        already claimed it.
        """
        for attempt in range(self.attempts):
            location = self.locate(queue, oid)
            if location.state == _STATE_DISPATCHED:
                return OperationResult(
                    ALREADY_CLAIMED,
                    queue,
                    oid,
                    location.nid,
                    location.side,
                    detail="task already claimed by a worker",
                )
            if location.state != _STATE_SCHEDULED or location.side is None:
                return OperationResult(
                    NOT_FOUND,
                    queue,
                    oid,
                    location.nid,
                    location.side,
                    detail="task not found (state: %s)" % location.state,
                )
            tiger = self._tiger(location.side)
            try:
                task = Task.from_id(tiger, queue, SCHEDULED, location.nid)
                task.cancel()
            except TaskNotFound:
                if attempt + 1 < self.attempts:
                    time.sleep(self.retry_sleep)
                continue
            if location.side == "new":
                # Drop the directory entry so future lookups report NOT_FOUND
                # instead of following a stale mapping.
                self.new_tiger.connection.hdel(self._dir_key(queue), oid)
            return OperationResult(CANCELLED, queue, oid, location.nid, location.side)
        return OperationResult(
            NOT_FOUND, queue, oid, detail="task moved during the operation"
        )
