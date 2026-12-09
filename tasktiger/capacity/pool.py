"""
Cross-Redis capacity pool for TaskTiger inspection lines.

A :class:`CapacityPool` enforces one global quota per inspection line even
when tasks are spread across several independent TaskTiger backend Redis
instances. All quota state lives in a separate *coordinator* Redis; the
backends keep storing and executing the tasks exactly as before.

Lifecycle of one slot:

1. :meth:`CapacityPool.register` atomically acquires a slot on the
   coordinator (Lua) before the task is enqueued. Duplicate registrations of
   unique materials return ``DUPLICATE`` without touching the slot count.
2. The task is enqueued in the chosen backend using the *existing*
   TaskTiger ``delay`` mechanism (unique mode, retries, scheduling, workers
   are all unchanged).
3. The slot stays occupied through QUEUED, SCHEDULED (delayed), ACTIVE
   (running) and automatic retries.
4. The slot is released only once the task reaches a terminal state, i.e. it
   completed successfully or was terminated without further retries. A
   :class:`~tasktiger.capacity.reconcile.Reconciler` reclaims slots of crashed
   registrars, vanished tasks and removed backends so quota can never leak
   permanently.
"""

import datetime
import random
import time
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    List,
    Optional,
    Type,
    Union,
    cast,
)

import redis as redis_lib

from . import lua_scripts
from .backends import Backend, BackendRegistry
from .exceptions import NoActiveBackend, QuotaExhausted, QuotaNotConfigured

if TYPE_CHECKING:
    from tasktiger.tasktiger import TaskTiger

#: Registration was accepted and a new slot was occupied.
ACCEPTED = "accepted"
#: An identical unique registration was already in flight; no slot consumed.
DUPLICATE = "duplicate"
#: No free slot available; the registration was rejected, nothing was enqueued.
REJECTED = "rejected"


@dataclass(frozen=True)
class CapacityStatus:
    """Quota view for one inspection line."""

    line_id: str
    quota: Optional[int]
    used: int
    remaining: int
    configured: bool

    def as_dict(self) -> Dict[str, Any]:
        return {
            "line_id": self.line_id,
            "quota": self.quota,
            "used": self.used,
            "remaining": self.remaining,
            "configured": self.configured,
        }


@dataclass(frozen=True)
class RegistrationResult:
    """
    Result of :meth:`CapacityPool.register`.

    ``status`` lets the front-desk registrar tell from the response whether
    the material batch was accepted.
    """

    status: str
    line_id: str
    task_id: str
    backend_id: Optional[str]
    used: int
    quota: Optional[int]
    remaining: int

    @property
    def accepted(self) -> bool:
        return self.status == ACCEPTED

    @property
    def duplicate(self) -> bool:
        return self.status == DUPLICATE

    def as_dict(self) -> Dict[str, Any]:
        return {
            "status": self.status,
            "accepted": self.accepted,
            "line_id": self.line_id,
            "task_id": self.task_id,
            "backend_id": self.backend_id,
            "used": self.used,
            "quota": self.quota,
            "remaining": self.remaining,
        }


class CapacityPool:
    """Global per-line slot manager backed by a coordinator Redis."""

    def __init__(
        self,
        coordinator: redis_lib.Redis,
        *,
        key_prefix: str = "tcap",
        time_func: Callable[[], float] = time.time,
    ) -> None:
        self.coordinator = coordinator
        self.key_prefix = key_prefix
        self._time_func = time_func
        self.backends = BackendRegistry(self)

        self.scripts: Dict[str, Any] = {
            "acquire_slot": coordinator.register_script(lua_scripts.ACQUIRE_SLOT),
            "bind_slot": coordinator.register_script(lua_scripts.BIND_SLOT),
            "release_slot": coordinator.register_script(lua_scripts.RELEASE_SLOT),
            "set_quota": coordinator.register_script(lua_scripts.SET_QUOTA),
            "get_capacity": coordinator.register_script(lua_scripts.GET_CAPACITY),
            "register_backend": coordinator.register_script(
                lua_scripts.REGISTER_BACKEND
            ),
            "set_backend_status": coordinator.register_script(
                lua_scripts.SET_BACKEND_STATUS
            ),
        }

    def now(self) -> float:
        return self._time_func()

    def _now_str(self) -> str:
        # Redis Lua only accepts string/integer script arguments.
        return repr(self._time_func())

    # ------------------------------------------------------------------ keys
    def key(self, *parts: str) -> str:
        return ":".join([self.key_prefix] + list(parts))

    def _line_keys(self, line_id: str) -> Dict[str, str]:
        return {
            "quota": self.key("line", line_id, "quota"),
            "slots": self.key("line", line_id, "slots"),
            "dedup": self.key("line", line_id, "dedup"),
            "dedup_idx": self.key("line", line_id, "dedupidx"),
            "taskidx": self.key("line", line_id, "taskidx"),
        }

    def _global_taskidx_key(self) -> str:
        return self.key("taskidx")

    def _slot_key(self, task_id: str) -> str:
        return self.key("slot", task_id)

    # ----------------------------------------------------------------- quota
    def set_quota(self, line_id: str, quota: int) -> None:
        """
        Set the total quota for an inspection line.

        Lowering the quota never touches already accepted materials: they keep
        executing as planned. New registrations are rejected while the used
        count is at or above the new quota and allowed again once enough slots
        have been released.
        """
        if not isinstance(quota, int) or quota < 0:
            raise ValueError("quota must be a non-negative integer")
        self.scripts["set_quota"](
            keys=[self._line_keys(line_id)["quota"]], args=[quota]
        )

    def get_quota(self, line_id: str) -> Optional[int]:
        value = cast(Optional[str], self.coordinator.get(self._line_keys(line_id)["quota"]))
        return None if value is None else int(value)

    def capacity(self, line_id: str) -> CapacityStatus:
        """Return quota, occupied count and remaining free slots."""
        keys = self._line_keys(line_id)
        quota, used, remaining = self.scripts["get_capacity"](
            keys=[keys["slots"], keys["quota"]]
        )
        if quota == -1:
            return CapacityStatus(line_id, None, used, 0, configured=False)
        used = int(used)
        # When the quota was lowered below the current usage the remaining
        # count is reported as zero rather than a negative number; the slots
        # in excess of the new quota are released naturally as tasks finish.
        remaining = max(0, int(quota) - used)
        return CapacityStatus(line_id, int(quota), used, remaining, True)

    # ----------------------------------------------------------- slot helpers
    def _release_task_id(self, task_id: str, line_id: Optional[str] = None) -> bool:
        """
        Release the slot held by ``task_id``. Idempotent.

        The line is looked up via the per-line task index when not given.
        Returns True if an actual slot was removed.
        """
        if line_id is None:
            # Search the index of the line is impossible without the line;
            # callers that only know the task id use release_by_task_id which
            # scans the (small, coordinator-only) task indexes.
            raise ValueError("line_id is required")
        keys = self._line_keys(line_id)
        removed = self.scripts["release_slot"](
            keys=[
                self._slot_key(task_id),
                keys["slots"],
                keys["dedup"],
                keys["dedup_idx"],
                keys["taskidx"],
                self._global_taskidx_key(),
            ],
            args=[task_id],
        )
        return bool(removed)

    def release_by_task_id(self, task_id: str) -> bool:
        """
        Release a slot knowing only the task id (used by workers).

        Uses the global task -> line index for an O(1) lookup and falls back
        to scanning the per-line indexes for slots created by older versions.
        Idempotent and safe to call from multiple workers.
        """
        line_id = cast(
            Optional[str], self.coordinator.hget(self._global_taskidx_key(), task_id)
        )
        if line_id is not None:
            return self._release_task_id(task_id, line_id)

        for fallback_line_id in self._lines_with_task(task_id):
            if self._release_task_id(task_id, fallback_line_id):
                return True
        return False

    def _lines_with_task(self, task_id: str) -> List[str]:
        # The coordinator only stores metadata about registered lines/backends,
        # so this scan is bounded by the number of inspection lines, not by
        # the number of tasks.
        line_ids = set()
        for key in self.coordinator.scan_iter(match=self.key("line", "*", "taskidx")):
            if self.coordinator.hexists(key, task_id):
                # key layout: <prefix>:line:<line_id>:taskidx
                parts = key.split(":")
                line_ids.add(parts[2])
        return list(line_ids)

    def slot_details(self, task_id: str) -> Optional[Dict[str, str]]:
        return (
            cast(Dict[str, str], self.coordinator.hgetall(self._slot_key(task_id)))
            or None
        )

    # ------------------------------------------------------------- registering
    def _choose_backend(self, line_id: str) -> Backend:
        """
        Pick an active backend for a new registration.

        The backend currently holding the fewest slots of this line is
        preferred so new samples spread across backends; ties are random.
        """
        active = self.backends.active()
        if not active:
            raise NoActiveBackend("no active backend is registered")

        # The slots ZSET doesn't store the backend, so count via the slot
        # hashes (one small pipeline, coordinator-only).
        task_ids = cast(
            List[str],
            self.coordinator.zrange(self._line_keys(line_id)["slots"], 0, -1),
        )
        per_backend: Dict[str, int] = {backend.id: 0 for backend in active}
        if task_ids:
            pipe = self.coordinator.pipeline()
            for task_id in task_ids:
                pipe.hget(self._slot_key(task_id), "backend")
            for backend_id in pipe.execute():
                if backend_id in per_backend:
                    per_backend[backend_id] += 1

        min_count = min(per_backend.values())
        candidates = [
            backend
            for backend in active
            if per_backend[backend.id] == min_count
        ]
        return random.choice(candidates)

    def register(
        self,
        line_id: str,
        func: Callable[..., Any],
        *,
        tiger_by_backend: Dict[str, "TaskTiger"],
        args: Optional[List[Any]] = None,
        kwargs: Optional[Dict[str, Any]] = None,
        queue: Optional[str] = None,
        unique: Optional[bool] = None,
        unique_key: Optional[List[str]] = None,
        when: Optional[Union[datetime.datetime, datetime.timedelta]] = None,
        retry: Optional[bool] = None,
        retry_on: Optional[List[Type[BaseException]]] = None,
        retry_method: Any = None,
        hard_timeout: Optional[float] = None,
        lock: Optional[bool] = None,
        lock_key: Optional[List[str]] = None,
        max_stored_executions: Optional[int] = None,
        runner_class: Optional[Type[Any]] = None,
        delay_kwargs: Optional[Dict[str, Any]] = None,
        raise_on_reject: bool = False,
    ) -> RegistrationResult:
        """
        Register one material batch against the line's global quota.

        The existing TaskTiger execution path is reused unchanged: after the
        coordinator hands out a slot, the task is enqueued with
        ``tiger.delay`` on the selected backend. If enqueuing fails, the slot
        is rolled back and the original exception is raised.

        Unique tasks keep their existing dedup meaning: a repeated
        registration of an in-flight unique batch returns
        :data:`DUPLICATE`, is not enqueued again and does not consume a slot.
        """
        # Import lazily so the package can be imported without tasktiger's
        # runtime dependencies being fully configured.
        from tasktiger.task import Task

        # Resolve the unique flag the same way Task does, so the coordinator
        # dedup identity matches the backend's unique semantics.
        is_unique = unique
        if is_unique is None:
            is_unique = getattr(func, "_task_unique", False)
        if unique_key is None:
            unique_key = getattr(func, "_task_unique_key", None)

        # Build the Task just to derive its (deterministic) id. Nothing is
        # sent to a backend at this point.
        probe = Task(
            tiger=next(iter(tiger_by_backend.values())),
            func=func,
            args=args,
            kwargs=kwargs,
            queue=queue,
            unique=unique,
            unique_key=unique_key,
        )
        task_id = probe.id
        dedup_identity = task_id if is_unique else ""
        keys = self._line_keys(line_id)

        result = self.scripts["acquire_slot"](
            keys=[keys["slots"], keys["quota"], keys["dedup"], keys["dedup_idx"]],
            args=[task_id, self._now_str(), dedup_identity],
        )
        code = int(result[0])

        if code == -1:
            raise QuotaNotConfigured(
                f"inspection line {line_id!r} has no configured quota"
            )

        used = int(result[1])
        capacity = self.capacity(line_id)

        if code == 0:
            result = RegistrationResult(
                REJECTED, line_id, task_id, None, used, capacity.quota,
                capacity.remaining,
            )
            if raise_on_reject:
                raise QuotaExhausted(
                    f"line {line_id!r} quota exhausted "
                    f"({used}/{capacity.quota} slots used)"
                )
            return result

        if code == 2:
            existing_task_id = result[2]
            details = self.slot_details(existing_task_id) or {}
            return RegistrationResult(
                DUPLICATE,
                line_id,
                existing_task_id,
                details.get("backend"),
                used,
                capacity.quota,
                capacity.remaining,
            )

        # code == 1: a new slot was acquired. Pick a backend and enqueue.
        try:
            backend = self._choose_backend(line_id)
        except Exception:
            self._release_task_id(task_id, line_id)
            raise

        bound = self.scripts["bind_slot"](
            keys=[
                self._slot_key(task_id),
                keys["slots"],
                keys["taskidx"],
                self._global_taskidx_key(),
            ],
            args=[task_id, line_id, backend.id, dedup_identity, self._now_str()],
        )
        if not bound:
            # The slot was reclaimed (e.g. by a concurrent reconciliation
            # pass) between acquisition and binding. Do not enqueue a task
            # that would no longer have a slot.
            raise QuotaExhausted(
                f"line {line_id!r} slot was reclaimed before the task could "
                "be bound; please retry the registration"
            )

        tiger = tiger_by_backend.get(backend.id)
        if tiger is None:
            # Misconfiguration: roll back so the slot is not stranded.
            self._release_task_id(task_id, line_id)
            raise NoActiveBackend(
                f"no TaskTiger instance configured for backend {backend.id!r}"
            )

        delay_kwargs = dict(delay_kwargs or {})
        try:
            tiger.delay(
                func,
                args=args,
                kwargs=kwargs,
                queue=queue or backend.queue,
                unique=unique,
                unique_key=unique_key,
                when=when,
                retry=retry,
                retry_on=retry_on,
                retry_method=retry_method,
                hard_timeout=hard_timeout,
                lock=lock,
                lock_key=lock_key,
                max_stored_executions=max_stored_executions,
                runner_class=runner_class,
                **delay_kwargs,
            )
        except Exception:
            # Enqueue failed (backend down, serialization error, ...): give
            # the slot back immediately and surface the original failure.
            self._release_task_id(task_id, line_id)
            raise

        capacity = self.capacity(line_id)
        return RegistrationResult(
            ACCEPTED,
            line_id,
            task_id,
            backend.id,
            capacity.used,
            capacity.quota,
            capacity.remaining,
        )

    # ------------------------------------------------------------- diagnostics
    def list_slots(self, line_id: str) -> List[Dict[str, Any]]:
        """Return the occupied slots of a line (diagnostics/reconciliation)."""
        task_ids = cast(
            List[Any],
            self.coordinator.zrange(
                self._line_keys(line_id)["slots"], 0, -1, withscores=True
            ),
        )
        if not task_ids:
            return []
        pipe = self.coordinator.pipeline()
        for task_id, _ in task_ids:
            pipe.hgetall(self._slot_key(task_id))
        rows = pipe.execute()
        slots: List[Dict[str, Any]] = []
        for (task_id, score), details in zip(task_ids, rows):
            details = dict(cast(Dict[str, Any], details))
            details["task_id"] = task_id
            details["acquired_score"] = score
            slots.append(details)
        return slots

    def configured_lines(self) -> List[str]:
        lines = set()
        for key in self.coordinator.scan_iter(match=self.key("line", "*", "quota")):
            lines.add(key.split(":")[2])
        return sorted(lines)
