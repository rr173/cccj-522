"""
Online migration of scheduled TaskTiger tasks between two Redis instances.

:class:`QueueMigrator` moves one-time reservations (tasks in the SCHEDULED
state) per queue from an old Redis to a new Redis while both sides keep
running:

* Submitters may still write new reservations to either side. Re-run
  :meth:`QueueMigrator.migrate_queue` (or use ``follow=True``) until the old
  side stays empty, then call :meth:`QueueMigrator.finalize_queue`.
* Workers on both sides keep claiming due tasks. A reservation that becomes
  due while it is being migrated may be claimed by either side, but exactly
  once: the commit step removes it from the old side atomically, and only
  committed tasks are activated on the new side.
* Customer service keeps using the *original* task id through
  :class:`tasktiger.migration.router.ReservationRouter`, which follows the
  migration directory/forwarding markers.

The new Redis may already contain another business's tasks in the same queue
names, possibly with the same task ids. A migrated task never disturbs a
pre-existing different task with the same id: it is installed under a
deterministically remapped id and the directory records the mapping, so both
reservations keep their own payload and execution time. If the pre-existing
task is the *same* logical task (identical func/args/kwargs, e.g. a unique
task submitted to both sides during the cutover), the migration merges into
the existing entry instead, mirroring TaskTiger's unique semantics so the
reservation still executes exactly once.
"""

import hashlib
import json
import time
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    List,
    Optional,
    Set,
    Tuple,
    cast,
)

from .._internal import ACTIVE, ERROR, QUEUED, SCHEDULED
from . import lua_scripts

if TYPE_CHECKING:
    from ..tasktiger import TaskTiger

#: Default key prefix of the migration metadata namespace.
DEFAULT_KEY_PREFIX = "tmig"

# Outcomes of migrating a single task (see QueueMigrator.migrate_task).
MIGRATED = "migrated"
ALREADY_MIGRATED = "already_migrated"
CLAIMED_ON_OLD = "claimed_on_old"
NOT_FOUND = "not_found"
DROPPED_ORPHAN = "dropped_orphan"

# Planning modes for the target identity on the new side.
_MODE_FRESH = "fresh"
_MODE_MERGE = "merge"
_MODE_REMAP = "remap"

_STATE_MIGRATING = "migrating"
_STATE_SEALED = "sealed"


class MigrationError(Exception):
    """A migration step failed in a way that needs operator attention."""


@dataclass
class MigrationStats:
    """Aggregate result of a migration pass over a queue."""

    migrated: int = 0
    already_migrated: int = 0
    claimed_on_old: int = 0
    not_found: int = 0
    dropped_orphan: int = 0
    failed: List[Tuple[str, str]] = field(default_factory=list)

    @property
    def total(self) -> int:
        return (
            self.migrated
            + self.already_migrated
            + self.claimed_on_old
            + self.not_found
            + self.dropped_orphan
            + len(self.failed)
        )

    def as_dict(self) -> Dict[str, Any]:
        return {
            "migrated": self.migrated,
            "already_migrated": self.already_migrated,
            "claimed_on_old": self.claimed_on_old,
            "not_found": self.not_found,
            "dropped_orphan": self.dropped_orphan,
            "failed": [
                {"task_id": task_id, "error": err} for task_id, err in self.failed
            ],
            "total": self.total,
        }


@dataclass
class QueueMigrationStatus:
    """Per-queue view used to decide when the old Redis can be shut down."""

    queue: str
    state: str
    old_scheduled: int
    old_queued: int
    old_active: int
    old_error: int
    in_flight: int
    migrated: int
    latest_old_scheduled: Optional[float]

    @property
    def scheduled_drained(self) -> bool:
        """No pending reservation still needs the old Redis."""
        return self.old_scheduled == 0 and self.in_flight == 0

    @property
    def fully_drained(self) -> bool:
        """No work of any kind still needs the old Redis."""
        return self.scheduled_drained and self.old_queued == 0 and self.old_active == 0

    @property
    def sealed(self) -> bool:
        return self.state == _STATE_SEALED

    def as_dict(self) -> Dict[str, Any]:
        return {
            "queue": self.queue,
            "state": self.state,
            "old_scheduled": self.old_scheduled,
            "old_queued": self.old_queued,
            "old_active": self.old_active,
            "old_error": self.old_error,
            "in_flight": self.in_flight,
            "migrated": self.migrated,
            "latest_old_scheduled": self.latest_old_scheduled,
            "scheduled_drained": self.scheduled_drained,
            "fully_drained": self.fully_drained,
            "sealed": self.sealed,
        }


def payload_identity(payload: str) -> Optional[str]:
    """
    Canonical identity of a serialized task payload: its logical content
    (func/args/kwargs), ignoring bookkeeping fields such as the id,
    ``scheduled_at`` or ``time_last_queued``. Returns None for payloads that
    cannot be parsed.
    """
    try:
        data = json.loads(payload)
    except (ValueError, TypeError):
        return None
    if not isinstance(data, dict) or "func" not in data:
        return None
    identity = {
        "func": data.get("func"),
        "args": data.get("args", []),
        "kwargs": data.get("kwargs", {}),
    }
    return json.dumps(identity, sort_keys=True)


def remap_id(oid: str, payload: str) -> str:
    """
    Deterministic target id for a migrated task whose original id is already
    taken by a different task on the new side. Determinism makes repeated
    migration attempts of the same task converge on the same id.
    """
    basis = payload_identity(payload)
    if basis is None:
        basis = payload
    digest = hashlib.sha256(basis.encode("utf8")).hexdigest()[:16]
    return "{}~mig~{}".format(oid, digest)


def rewrite_payload_id(payload: str, nid: str) -> str:
    """
    Return the payload with its embedded task id replaced by ``nid``.

    TaskTiger's worker refuses to execute a task whose payload id does not
    match the queue member, so a remapped id must be written into the payload.
    Unparseable payloads are returned unchanged (the worker treats them as
    undecodable either way, same as on the old side).
    """
    try:
        data = json.loads(payload)
    except (ValueError, TypeError):
        return payload
    if not isinstance(data, dict):
        return payload
    data["id"] = nid
    return json.dumps(data)


class QueueMigrator:
    """
    Migrates scheduled tasks of one or more queues from an old TaskTiger
    Redis to a new one, online and per queue.

    Both tigers may use different ``REDIS_PREFIX`` configurations; migration
    metadata lives in its own namespace (``key_prefix``) on both sides.
    """

    def __init__(
        self,
        old_tiger: "TaskTiger",
        new_tiger: "TaskTiger",
        *,
        key_prefix: str = DEFAULT_KEY_PREFIX,
        batch_size: int = 500,
        time_func: Callable[[], float] = time.time,
    ) -> None:
        self.old_tiger = old_tiger
        self.new_tiger = new_tiger
        self.key_prefix = key_prefix
        self.batch_size = batch_size
        self._time_func = time_func

        old_conn = old_tiger.connection
        new_conn = new_tiger.connection
        self._prepare_script = new_conn.register_script(lua_scripts.MIGRATE_PREPARE)
        self._commit_script = old_conn.register_script(lua_scripts.MIGRATE_COMMIT)
        self._activate_script = new_conn.register_script(lua_scripts.MIGRATE_ACTIVATE)
        self._rollback_script = new_conn.register_script(lua_scripts.MIGRATE_ROLLBACK)

    # ------------------------------------------------------------- key space
    def _mkey(self, *parts: str) -> str:
        return ":".join([self.key_prefix] + list(parts))

    def _pending_key(self, queue: str) -> str:
        return self._mkey("pending", queue)

    def _pending_meta_key(self, queue: str) -> str:
        return self._mkey("pending", queue, "meta")

    def _dir_key(self, queue: str) -> str:
        return self._mkey("dir", queue)

    def _fwd_key(self, queue: str) -> str:
        return self._mkey("fwd", queue)

    def _queue_state_key(self, queue: str) -> str:
        return self._mkey("queue", queue)

    # --------------------------------------------------------- plan (Python)
    def _plan(self, queue: str, oid: str, payload: str) -> Tuple[str, str, str, str]:
        """
        Decide the target identity for a task.

        Returns (mode, nid, rewritten_payload, expected_existing). The
        expectation is validated atomically by the prepare script.
        """
        new = self.new_tiger
        task_key = new._key("task", oid)
        pipe = new.connection.pipeline()
        pipe.get(task_key)
        for state in (SCHEDULED, QUEUED, ACTIVE, ERROR):
            pipe.zscore(new._key(state, queue), oid)
        results = pipe.execute()
        existing = cast(Optional[str], results[0])
        member_somewhere = any(score is not None for score in results[1:])

        if existing is None and not member_somewhere:
            return _MODE_FRESH, oid, rewrite_payload_id(payload, oid), ""

        if existing is not None and payload_identity(existing) == payload_identity(
            payload
        ):
            # The same logical task already exists on the new side (e.g. a
            # unique reservation submitted to both sides during the cutover).
            # Merge into it instead of creating a second execution.
            return _MODE_MERGE, oid, payload, cast(str, existing)

        # A different task owns this id on the new side. Keep both
        # reservations independent by moving ours to a derived id.
        nid = remap_id(oid, payload)
        return _MODE_REMAP, nid, rewrite_payload_id(payload, nid), existing or ""

    # ------------------------------------------------------- primitive steps
    def _prepare(
        self,
        queue: str,
        oid: str,
        nid: str,
        score: float,
        mode: str,
        expected_existing: str,
    ) -> str:
        meta_json = json.dumps({"oid": oid, "mode": mode}, sort_keys=True)
        new = self.new_tiger
        return cast(
            str,
            self._prepare_script(
                keys=[
                    self._pending_key(queue),
                    self._pending_meta_key(queue),
                    new._key("task", oid),
                    new._key(SCHEDULED, queue),
                    new._key(QUEUED, queue),
                    new._key(ACTIVE, queue),
                    new._key(ERROR, queue),
                ],
                args=[oid, nid, repr(score), mode, expected_existing, meta_json],
            ),
        )

    def _commit(
        self, queue: str, oid: str, nid: str, mode: str
    ) -> Tuple[bool, Optional[float], Optional[str], List[str], Optional[int], str]:
        """
        Claim the task on the old side. Returns (committed, score, payload,
        executions, executions_count, hint).
        """
        old = self.old_tiger
        result = self._commit_script(
            keys=[
                old._key(SCHEDULED, queue),
                old._key(SCHEDULED),
                old._key(QUEUED, queue),
                old._key(ACTIVE, queue),
                old._key("task", oid),
                old._key("task", oid, "executions"),
                old._key("task", oid, "executions_count"),
                self._fwd_key(queue),
            ],
            args=[oid, queue, nid, repr(self._time_func()), mode],
        )
        if str(result[0]) != "1":
            return False, None, None, [], None, str(result[1])
        score = float(result[1])
        payload = cast(Optional[str], result[2])
        executions = [str(e) for e in (result[3] or [])]
        executions_count = result[4]
        return (
            True,
            score,
            payload,
            executions,
            int(executions_count) if executions_count else None,
            "",
        )

    def _activate(
        self,
        queue: str,
        oid: str,
        nid: str,
        score: float,
        payload: str,
        mode: str,
        executions: List[str],
        executions_count: Optional[int],
    ) -> str:
        new = self.new_tiger
        args: List[Any] = [
            nid,
            oid,
            queue,
            repr(score),
            payload,
            mode,
            str(executions_count) if executions_count else "",
        ]
        args.extend(executions)
        return cast(
            str,
            self._activate_script(
                keys=[
                    self._pending_key(queue),
                    self._pending_meta_key(queue),
                    self._dir_key(queue),
                    new._key(SCHEDULED, queue),
                    new._key(SCHEDULED),
                    new._key("task", nid),
                    new._key("task", nid, "executions"),
                    new._key("task", nid, "executions_count"),
                ],
                args=args,
            ),
        )

    def _rollback(self, queue: str, oid: str, nid: str, mode: str) -> str:
        meta_json = json.dumps({"oid": oid, "mode": mode}, sort_keys=True)
        return cast(
            str,
            self._rollback_script(
                keys=[self._pending_key(queue), self._pending_meta_key(queue)],
                args=[nid, meta_json],
            ),
        )

    # ----------------------------------------------------------- single task
    def _install(
        self,
        queue: str,
        oid: str,
        payload: str,
        score: float,
        executions: List[str],
        executions_count: Optional[int],
        first_plan: Optional[Tuple[str, str]] = None,
        attempts: int = 6,
    ) -> str:
        """
        Install a task on the new side after it was committed on the old side
        (prepare + activate, no commit). Re-plans the target identity if the
        new side changed underneath us, rolling back the stale journal entry
        first so a later reconcile cannot revive a superseded plan.
        """
        old_fwd_key = self._fwd_key(queue)
        plan: Optional[Tuple[str, str, str, str]] = None
        if first_plan is not None:
            mode, nid = first_plan
            plan = (mode, nid, rewrite_payload_id(payload, nid), "")
        for _ in range(attempts):
            if plan is None:
                plan = self._plan(queue, oid, payload)
            mode, nid, rewritten, expected = plan
            status = self._prepare(queue, oid, nid, score, mode, expected)
            if status == "conflict":
                plan = None
                continue
            result = self._activate(
                queue,
                oid,
                nid,
                score,
                rewritten,
                mode,
                executions,
                executions_count,
            )
            if result in ("ok", "already"):
                # Keep the forwarding record truthful if the id changed after
                # the commit (extremely rare; only possible when a same-id
                # task appeared on the new side mid-migration).
                fwd_raw = self.old_tiger.connection.hget(old_fwd_key, oid)
                if fwd_raw:
                    try:
                        fwd = json.loads(fwd_raw)
                    except ValueError:
                        fwd = None
                    if fwd and fwd.get("nid") != nid:
                        fwd["nid"] = nid
                        self.old_tiger.connection.hset(
                            old_fwd_key, oid, json.dumps(fwd)
                        )
                return MIGRATED
            if result == "member_exists":
                self._rollback(queue, oid, nid, mode)
                plan = None
                continue
            raise MigrationError(
                "unexpected activate result %r for task %s" % (result, oid)
            )
        raise MigrationError(
            "could not install task %s on the new side (plan keeps conflicting)" % oid
        )

    def migrate_task(self, queue: str, oid: str) -> str:
        """
        Migrate one scheduled task. Returns one of MIGRATED,
        ALREADY_MIGRATED, CLAIMED_ON_OLD, NOT_FOUND or DROPPED_ORPHAN.
        """
        old = self.old_tiger
        score = old.connection.zscore(old._key(SCHEDULED, queue), oid)
        if score is None:
            # Not scheduled on the old side: either never existed, cancelled,
            # claimed by an old worker, or already migrated.
            if old.connection.hget(self._fwd_key(queue), oid):
                return ALREADY_MIGRATED
            if (
                old.connection.zscore(old._key(QUEUED, queue), oid) is not None
                or old.connection.zscore(old._key(ACTIVE, queue), oid) is not None
            ):
                return CLAIMED_ON_OLD
            return NOT_FOUND

        payload = cast(Optional[str], old.connection.get(old._key("task", oid)))

        for _ in range(5):
            if payload is None:
                # Orphan zset member without a payload: commit removes it and
                # there is nothing to install.
                mode, nid, rewritten, expected = _MODE_FRESH, oid, "", ""
            else:
                mode, nid, rewritten, expected = self._plan(queue, oid, payload)
            status = self._prepare(queue, oid, nid, score, mode, expected)
            if status == "conflict":
                continue
            break
        else:
            raise MigrationError(
                "could not prepare migration of task %s (plan keeps conflicting)" % oid
            )

        committed, cscore, cpayload, executions, executions_count, hint = self._commit(
            queue, oid, nid, mode
        )

        if not committed:
            # The task left the old SCHEDULED queue concurrently. If another
            # migrator committed it, the forwarding marker exists and we must
            # not touch the shared journal entry.
            if old.connection.hget(self._fwd_key(queue), oid):
                return ALREADY_MIGRATED
            self._rollback(queue, oid, nid, mode)
            if hint in ("queued", "active"):
                # An old-side worker claimed it; it will run there.
                return CLAIMED_ON_OLD
            return NOT_FOUND

        assert cscore is not None
        if cpayload is None:
            # Member without payload: committed removal only.
            self._rollback(queue, oid, nid, mode)
            return DROPPED_ORPHAN

        return self._install(
            queue,
            oid,
            cpayload,
            cscore,
            executions,
            executions_count,
            first_plan=(mode, nid),
        )

    # -------------------------------------------------------------- recovery
    def reconcile_pending(self, queue: str) -> MigrationStats:
        """
        Finish or roll back interrupted migrations of a queue.

        * committed (forwarding marker exists) but not activated -> activate
        * prepared but never committed and the task is gone from the old
          SCHEDULED queue -> roll the journal entry back
        * prepared but still scheduled on the old side -> leave it; the
          regular migration flow will pick it up
        """
        stats = MigrationStats()
        new = self.new_tiger
        old = self.old_tiger
        pending = new.connection.zrange(
            self._pending_key(queue), 0, -1, withscores=True
        )
        for nid, _score in pending:
            meta_raw = new.connection.hget(self._pending_meta_key(queue), nid)
            if not meta_raw:
                # Inconsistent journal entry; drop it.
                new.connection.zrem(self._pending_key(queue), nid)
                continue
            try:
                meta = json.loads(meta_raw)
                oid = meta["oid"]
                mode = meta["mode"]
            except (ValueError, KeyError):
                new.connection.zrem(self._pending_key(queue), nid)
                new.connection.hdel(self._pending_meta_key(queue), nid)
                continue

            fwd_raw = old.connection.hget(self._fwd_key(queue), oid)
            if fwd_raw:
                # Committed on the old side: finish the activation from the
                # forwarding record, which holds the authoritative payload
                # and score.
                existing_dir = new.connection.hget(self._dir_key(queue), oid)
                if existing_dir is not None and existing_dir != nid:
                    # The task was already installed under a different id
                    # (the plan changed after a conflict); this journal entry
                    # is superseded.
                    self._rollback(queue, oid, nid, mode)
                    continue
                fwd = json.loads(fwd_raw)
                payload = fwd.get("payload")
                if not payload:
                    self._rollback(queue, oid, nid, mode)
                    stats.dropped_orphan += 1
                    continue
                rewritten = rewrite_payload_id(str(payload), nid)
                executions = [str(e) for e in fwd.get("executions") or []]
                exec_count = fwd.get("executions_count") or None
                result = self._activate(
                    queue,
                    oid,
                    nid,
                    float(fwd["ts"]),
                    rewritten,
                    mode,
                    executions,
                    int(exec_count) if exec_count else None,
                )
                if result in ("ok", "already"):
                    stats.migrated += 1
                elif result == "member_exists":
                    # Re-plan from scratch; the task stays committed.
                    self._rollback(queue, oid, nid, mode)
                    self._install(
                        queue,
                        oid,
                        str(payload),
                        float(fwd["ts"]),
                        executions,
                        int(exec_count) if exec_count else None,
                    )
                    stats.migrated += 1
                else:
                    stats.failed.append((oid, "activate: %s" % result))
                continue

            if old.connection.zscore(old._key(SCHEDULED, queue), oid) is not None:
                # Still scheduled on the old side; the regular flow migrates
                # it (the journal entry makes the prepare idempotent).
                continue

            # Never committed and no longer scheduled on the old side
            # (cancelled or claimed by an old-side worker).
            self._rollback(queue, oid, nid, mode)
            stats.not_found += 1
        return stats

    # ------------------------------------------------------------- main flow
    def migrate_queue(
        self,
        queue: str,
        *,
        follow: bool = False,
        idle_rounds: int = 3,
        idle_sleep: float = 1.0,
        limit: Optional[int] = None,
    ) -> MigrationStats:
        """
        Migrate every scheduled task of ``queue`` from the old to the new
        Redis. Resumable and safe to run concurrently with workers,
        submitters and customer-service operations.

        With ``follow=True`` the pass keeps draining the queue until no new
        scheduled tasks appear for ``idle_rounds`` consecutive rounds
        (sleeping ``idle_sleep`` seconds in between), which covers submitters
        that are still being reconfigured to the new Redis. Use
        :meth:`finalize_queue` afterwards to seal the queue.
        """
        stats = MigrationStats()
        state_key = self._queue_state_key(queue)
        new_conn = self.new_tiger.connection
        new_conn.hset(state_key, "state", _STATE_MIGRATING)
        new_conn.hsetnx(state_key, "started_at", repr(self._time_func()))
        # Re-running a migration reopens a previously sealed queue.
        new_conn.hdel(state_key, "sealed_at")

        processed = 0
        idle = 0
        failed_ids: Set[str] = set()
        old = self.old_tiger
        while True:
            stats_reconciled = self.reconcile_pending(queue)
            stats.migrated += stats_reconciled.migrated
            stats.not_found += stats_reconciled.not_found
            stats.dropped_orphan += stats_reconciled.dropped_orphan
            stats.failed.extend(stats_reconciled.failed)

            did_work = False
            while True:
                # The window includes every task that failed in this run so
                # that an all-failed result reliably means "nothing
                # migratable left" rather than hiding tasks behind them.
                batch = old.connection.zrange(
                    old._key(SCHEDULED, queue),
                    0,
                    self.batch_size + len(failed_ids) - 1,
                )
                if not batch:
                    break
                # Tasks that already failed in this run are skipped so a
                # permanently failing task cannot stall the pass; the next
                # run retries them.
                remaining = [oid for oid in batch if oid not in failed_ids]
                if not remaining:
                    break
                for oid in remaining:
                    try:
                        outcome = self.migrate_task(queue, oid)
                    except Exception as exc:  # keep going, report at the end
                        stats.failed.append((oid, repr(exc)))
                        failed_ids.add(oid)
                        continue
                    processed += 1
                    did_work = True
                    if outcome == MIGRATED:
                        stats.migrated += 1
                    elif outcome == ALREADY_MIGRATED:
                        stats.already_migrated += 1
                    elif outcome == CLAIMED_ON_OLD:
                        stats.claimed_on_old += 1
                    elif outcome == DROPPED_ORPHAN:
                        stats.dropped_orphan += 1
                    else:
                        stats.not_found += 1
                    if limit is not None and processed >= limit:
                        return stats

            if did_work:
                idle = 0
            if not follow:
                break
            if did_work:
                continue
            idle += 1
            if idle >= idle_rounds:
                break
            time.sleep(idle_sleep)
        return stats

    # --------------------------------------------------------- finalization
    def finalize_queue(self, queue: str) -> bool:
        """
        Seal a queue's migration: reconcile in-flight tasks, verify nothing
        scheduled remains on the old side, and record the seal. Returns True
        when the queue is fully migrated. A sealed, fully drained queue no
        longer needs the old Redis at all.
        """
        self.reconcile_pending(queue)
        old = self.old_tiger
        new = self.new_tiger
        remaining = old.connection.zcard(old._key(SCHEDULED, queue))
        in_flight = new.connection.zcard(self._pending_key(queue))
        if remaining or in_flight:
            return False
        self.prune_directory(queue)
        new.connection.hset(
            self._queue_state_key(queue),
            mapping={
                "state": _STATE_SEALED,
                "sealed_at": repr(self._time_func()),
            },
        )
        return True

    def prune_directory(self, queue: str) -> int:
        """
        Remove directory entries whose task no longer exists anywhere on the
        new side (executed or cancelled). Keeps the directory bounded; safe
        to run at any time. Returns the number of pruned entries.
        """
        new = self.new_tiger
        entries = cast(Dict[str, str], new.connection.hgetall(self._dir_key(queue)))
        pruned = 0
        for oid, nid in entries.items():
            pipe = new.connection.pipeline()
            for state in (SCHEDULED, QUEUED, ACTIVE, ERROR):
                pipe.zscore(new._key(state, queue), nid)
            pipe.exists(new._key("task", nid))
            results = pipe.execute()
            if not any(r for r in results):
                new.connection.hdel(self._dir_key(queue), oid)
                pruned += 1
        return pruned

    # ---------------------------------------------------------------- status
    def queue_status(self, queue: str) -> QueueMigrationStatus:
        old = self.old_tiger
        new = self.new_tiger
        pipe = old.connection.pipeline()
        for state in (SCHEDULED, QUEUED, ACTIVE, ERROR):
            pipe.zcard(old._key(state, queue))
        (
            old_scheduled,
            old_queued,
            old_active,
            old_error,
        ) = pipe.execute()

        latest = old.connection.zrange(
            old._key(SCHEDULED, queue), -1, -1, withscores=True
        )
        latest_ts = float(latest[0][1]) if latest else None

        state_info = cast(
            Dict[str, str], new.connection.hgetall(self._queue_state_key(queue))
        )
        return QueueMigrationStatus(
            queue=queue,
            state=state_info.get("state", "not_started"),
            old_scheduled=int(old_scheduled),
            old_queued=int(old_queued),
            old_active=int(old_active),
            old_error=int(old_error),
            in_flight=int(new.connection.zcard(self._pending_key(queue))),
            migrated=int(new.connection.hlen(self._dir_key(queue))),
            latest_old_scheduled=latest_ts,
        )

    def known_queues(self) -> List[str]:
        """
        All queues that have migration metadata or any remaining work on the
        old side.
        """
        old = self.old_tiger
        new = self.new_tiger
        queues = set()
        for state in (SCHEDULED, QUEUED, ACTIVE, ERROR):
            queues.update(old.connection.smembers(old._key(state)))
        for pattern in (
            self._mkey("queue", "*"),
            self._mkey("pending", "*"),
            self._mkey("dir", "*"),
        ):
            for key in new.connection.scan_iter(match=pattern):
                # <mp>:<kind>:<queue> -- TaskTiger queue names never contain
                # colons, so the queue is always the third part (this also
                # covers the <mp>:pending:<queue>:meta journal key).
                queues.add(key.split(":")[2])
        return sorted(queues)

    def status(self, queues: Optional[List[str]] = None) -> Dict[str, Any]:
        """
        Decommission report. ``old_redis_decommissionable`` is True once
        every queue is sealed and fully drained -- at that point the old
        Redis can be shut down immediately; there is no need to wait for the
        latest reservation's scheduled time because every pending reservation
        already lives on the new Redis.
        """
        if queues is None:
            queues = self.known_queues()
        per_queue = [self.queue_status(queue) for queue in queues]
        scheduled_drained = bool(per_queue) and all(
            s.scheduled_drained for s in per_queue
        )
        fully_drained = bool(per_queue) and all(s.fully_drained for s in per_queue)
        sealed = bool(per_queue) and all(s.sealed for s in per_queue)
        return {
            "queues": [s.as_dict() for s in per_queue],
            "all_scheduled_drained": scheduled_drained,
            "all_fully_drained": fully_drained,
            "all_sealed": sealed,
            "old_redis_decommissionable": sealed and fully_drained,
        }
