"""
Reconciler for the cross-Redis capacity pool.

The regular slot release happens when a task reaches a terminal state. The
reconciler is the safety net that guarantees quota can never get stuck
forever. It reclaims a slot whenever one of these holds:

* the slot is newer than ``grace_period`` is not touched (a registrar crashed
  between acquiring the slot and binding/enqueuing the task);
* the task no longer exists in any TaskTiger state on its backend (it
  completed/was deleted but the immediate release was lost, e.g. a worker was
  killed);
* the backend was removed (status ``gone``) and either the task is gone or the
  slot is older than the grace period. While a backend is merely ``draining``
  its in-flight tasks keep their slots until they finish normally.

Task state inspection only uses standard TaskTiger keys, so a backend running
an older worker keeps working unchanged.
"""

import json
import logging
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, cast

import redis as redis_lib

if TYPE_CHECKING:
    from .backends import Backend
    from .pool import CapacityPool

# TaskTiger states that mean a task still occupies its slot. A task in the
# ERROR queue is only terminal when TaskTiger will no longer retry it; callers
# decide that by inspecting the task payload (see _task_is_terminal_error).
_LIVE_STATES = ("queued", "active", "scheduled")

_log = logging.getLogger("tasktiger.capacity.reconcile")


@dataclass
class ReconcileReport:
    """What a single reconciler pass did."""

    released: List[str] = field(default_factory=list)
    skipped: List[str] = field(default_factory=list)
    unreachable_backends: List[str] = field(default_factory=list)

    @property
    def changed(self) -> bool:
        return bool(self.released)


class Reconciler:
    def __init__(
        self,
        pool: "CapacityPool",
        *,
        grace_period: float = 300.0,
        redis_prefix: str = "t",
        connection_factory: Optional[Callable[["Backend"], redis_lib.Redis]] = None,
    ) -> None:
        """
        Arguments:
            pool: The capacity pool to reconcile.
            grace_period: Seconds to wait before force-reclaiming slots whose
                task cannot be inspected (crashed registrar or removed
                backend).
            redis_prefix: The ``REDIS_PREFIX`` used by TaskTiger on the
                backends (default ``t``).
            connection_factory: Optional callable
                ``(Backend) -> redis.Redis`` for opening backend connections.
                Defaults to ``BackendRegistry.connect``.
        """
        self.pool = pool
        self.grace_period = grace_period
        self.redis_prefix = redis_prefix
        self.connection_factory = connection_factory or pool.backends.connect
        self._connections: Dict[str, redis_lib.Redis] = {}

    # ------------------------------------------------------------ backend I/O
    def _backend_connection(self, backend: "Backend") -> redis_lib.Redis:
        if backend.id not in self._connections:
            self._connections[backend.id] = self.connection_factory(backend)
        return self._connections[backend.id]

    def close(self) -> None:
        for conn in self._connections.values():
            conn.close()
        self._connections.clear()

    def _task_exists(self, backend: "Backend", queue: str, task_id: str) -> bool:
        """
        Check whether the task still legitimately occupies its slot.

        Tasks in QUEUED / ACTIVE / SCHEDULED always occupy their slot. A task
        in the ERROR queue occupies its slot only while TaskTiger could still
        retry it; once retries are exhausted the error is terminal and the
        slot must be reclaimed.
        """
        conn = self._backend_connection(backend)
        pipe = conn.pipeline()
        for state in _LIVE_STATES:
            pipe.zscore(
                f"{self.redis_prefix}:{state}:{queue}",
                task_id,
            )
        pipe.zscore(f"{self.redis_prefix}:error:{queue}", task_id)
        pipe.get(f"{self.redis_prefix}:task:{task_id}")
        results = pipe.execute()

        if any(result is not None for result in results[:3]):
            return True
        in_error = results[3] is not None
        payload = results[4]
        if not in_error:
            # No queue membership at all. A transient payload (registrar still
            # enqueuing) is handled by the grace-period logic in the caller.
            return payload is not None
        return not self._error_is_terminal(conn, task_id, payload)

    def _error_is_terminal(
        self, conn: "redis_lib.Redis", task_id: str, payload: Optional[str]
    ) -> bool:
        """
        Decide whether an ERROR-queue task will be retried automatically.

        TaskTiger retries at most ``retry_method[1]`` times. Once the number
        of stored executions reaches that bound, the failure is terminal.
        Tasks without a retry method never retry and are terminal immediately.
        """
        if not payload:
            # Nothing left to inspect: treat as terminal so the slot is
            # reclaimed (subject to the grace period in the caller).
            return True
        try:
            data = json.loads(payload)
        except (ValueError, TypeError):
            return True

        retry_method = data.get("retry_method")
        if not retry_method:
            return True
        try:
            max_retries = int(retry_method[1][1])
        except (IndexError, TypeError, ValueError):
            return True

        count_raw = cast(
            Optional[str],
            conn.get(f"{self.redis_prefix}:task:{task_id}:executions_count"),
        )
        executions = int(count_raw) if count_raw is not None else 0
        return executions >= max_retries

    # ------------------------------------------------------------------ logic
    def _slot_is_orphaned(
        self,
        slot: Dict[str, Any],
        backend: Optional["Backend"],
        now: float,
        report: ReconcileReport,
    ) -> bool:
        """Decide whether one slot must be reclaimed."""
        task_id = str(slot["task_id"])
        acquired_raw = slot.get("acquired_at") or slot.get("acquired_score") or 0
        acquired_at = float(acquired_raw)
        age = now - acquired_at
        grace_expired = age >= self.grace_period

        # A registrar crashed before binding the slot to a backend.
        if backend is None:
            if grace_expired:
                return True
            report.skipped.append(task_id)
            return False

        if backend.status == "gone":
            # Operators asserted this backend is out of rotation. If it can
            # still be reached, reclaim finished tasks immediately and wait out
            # the grace period for in-flight ones. If it is unreachable, only
            # reclaim once the grace period expired: the operator already
            # declared the backend gone, so holding the slots forever would
            # strand quota permanently.
            try:
                exists = self._task_exists(backend, backend.queue, task_id)
            except redis_lib.RedisError:
                if grace_expired:
                    return True
                report.unreachable_backends.append(backend.id)
                report.skipped.append(task_id)
                return False
            return not exists or grace_expired

        if backend.status != "active" and backend.status != "draining":
            # Unknown future status: be conservative until grace expires.
            if grace_expired:
                return True
            report.skipped.append(task_id)
            return False

        try:
            exists = self._task_exists(backend, backend.queue, task_id)
        except redis_lib.RedisError:
            # The backend is temporarily unreachable but still in rotation.
            # Never release on suspicion, even past the grace period: the
            # task may still be running there and reclaiming now would
            # over-sell the quota once the backend recovers. Try again later,
            # or after an explicit operator removal (status "gone").
            report.unreachable_backends.append(backend.id)
            report.skipped.append(task_id)
            return False

        if not exists:
            # The task vanished from every TaskTiger state. Wait out the
            # grace period so a registrar that is still mid-enqueue, or a
            # backend doing a fail-over, is never cut off. Once the grace
            # period expires the slot is reclaimed.
            if grace_expired:
                return True
            report.skipped.append(task_id)
            return False

        report.skipped.append(task_id)
        return False

    def reconcile_line(
        self, line_id: str, *, now: Optional[float] = None
    ) -> ReconcileReport:
        report = ReconcileReport()
        now = self.pool.now() if now is None else now

        # Cache backend lookups for the whole pass.
        backends = {backend.id: backend for backend in self.pool.backends.list()}

        for slot in self.pool.list_slots(line_id):
            task_id = str(slot["task_id"])
            backend_id = slot.get("backend")
            backend = backends.get(str(backend_id)) if backend_id else None
            if self._slot_is_orphaned(slot, backend, now, report):
                if self.pool._release_task_id(task_id, line_id):
                    report.released.append(task_id)
                    _log.info(
                        "reclaimed capacity slot",
                        extra={
                            "line_id": line_id,
                            "task_id": task_id,
                            "backend_id": backend_id,
                        },
                    )
        # De-duplicate unreachable backend list while preserving order.
        report.unreachable_backends = list(dict.fromkeys(report.unreachable_backends))
        return report

    def reconcile(self, *, now: Optional[float] = None) -> ReconcileReport:
        """Reconcile every line that currently holds or held quota state."""
        combined = ReconcileReport()
        line_ids = set(self.pool.configured_lines())
        for key in self.pool.coordinator.scan_iter(
            match=self.pool.key("line", "*", "slots")
        ):
            line_ids.add(key.split(":")[2])
        for line_id in sorted(line_ids):
            report = self.reconcile_line(line_id, now=now)
            combined.released.extend(report.released)
            combined.skipped.extend(report.skipped)
            combined.unreachable_backends.extend(report.unreachable_backends)
        combined.unreachable_backends = list(
            dict.fromkeys(combined.unreachable_backends)
        )
        return combined

    def run_forever(self, interval: float = 30.0) -> None:
        """Simple maintenance loop (run it in a sidecar container)."""
        while True:
            try:
                self.reconcile()
            except Exception:
                _log.exception("capacity reconciliation pass failed")
            time.sleep(interval)
