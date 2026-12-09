"""
Tests for the cross-Redis capacity pool.

Uses three independent Redis instances:
* 6379 / 6380: two TaskTiger backends (separate registration/worker containers)
* 6381:        the capacity coordinator

Set REDIS_HOST/REDIS_PORT_* environment variables to point elsewhere.
"""

import datetime
import os
import threading

import pytest
import redis as redis_lib

from tasktiger import TaskTiger, Worker
from tasktiger.capacity import (
    ACCEPTED,
    DUPLICATE,
    REJECTED,
    CapacityPool,
    CapacityWorker,
    NoActiveBackend,
    QuotaExhausted,
    QuotaNotConfigured,
    Reconciler,
)
from tasktiger.capacity.backends import Backend

from .capacity_tasks import (
    failing_retry_task,
    inspection_task,
    permanent_failure_task,
    silent_failure_task,
    unique_inspection_task,
    unique_key_inspection_task,
)

REDIS_HOST = os.environ.get("REDIS_HOST", "localhost")
BACKEND_PORTS = [
    int(p) for p in os.environ.get("CAPACITY_BACKEND_PORTS", "6379,6380").split(",")
]
COORDINATOR_PORT = int(os.environ.get("CAPACITY_COORDINATOR_PORT", "6381"))
TEST_DB = int(os.environ.get("REDIS_DB", "7"))


def _redis(port: int) -> redis_lib.Redis:
    return redis_lib.Redis(
        host=REDIS_HOST, port=port, db=TEST_DB, decode_responses=True
    )


@pytest.fixture
def backends():
    conns = {f"redis-{i+1}": _redis(port) for i, port in enumerate(BACKEND_PORTS)}
    for conn in conns.values():
        conn.flushdb()
    yield conns
    for conn in conns.values():
        conn.flushdb()
        conn.close()


@pytest.fixture
def coordinator():
    conn = _redis(COORDINATOR_PORT)
    conn.flushdb()
    yield conn
    conn.flushdb()
    conn.close()


@pytest.fixture
def tigers(backends):
    import logging

    import structlog

    structlog.configure(
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
    )
    logging.basicConfig(format="%(message)s")
    from tasktiger.retry import fixed

    config = {
        "ALWAYS_EAGER": False,
        # Maintenance (scheduled -> queued) runs every loop, like in the
        # project's own test config.
        "SELECT_TIMEOUT": 0,
        # Don't let the short-lived maintenance lock stretch across the fast
        # back-to-back worker runs in the retry-lifetime test.
        "QUEUE_SCHEDULED_TASKS_TIME": 0,
        # Fast retries for the retry-lifetime test (mirrors tests/utils.py).
        "DEFAULT_RETRY_METHOD": fixed(0.05, 3),
    }
    return {
        backend_id: TaskTiger(connection=conn, config=config)
        for backend_id, conn in backends.items()
    }


@pytest.fixture
def pool(coordinator):
    p = CapacityPool(coordinator)
    for i, port in enumerate(BACKEND_PORTS):
        p.backends.register(
            f"redis-{i+1}",
            f"redis://{REDIS_HOST}:{port}/{TEST_DB}",
            "inspection",
        )
    p.set_quota("line-a", 40)
    p.set_quota("line-b", 5)
    return p


@pytest.fixture
def other_line_on_backends(backends):
    """
    Simulate another, unrelated inspection line that happens to reuse the
    same queue name / local identifiers inside the backend Redis.
    """
    for conn in backends.values():
        # Same queue name as our line, different task ids (foreign system).
        conn.sadd("t:queued", "inspection")
        conn.zadd("t:queued:inspection", {"foreign-task-1": 1.0, "foreign-task-2": 2.0})
        conn.set("t:task:foreign-task-1", '{"id": "foreign-task-1"}')
        conn.set("t:task:foreign-task-2", '{"id": "foreign-task-2"}')


def _register(pool, tigers, line_id="line-a", batch_id=None, **kwargs):
    kwargs.setdefault("unique", True)
    return pool.register(
        line_id,
        unique_inspection_task,
        kwargs={"batch_id": batch_id} if batch_id is not None else None,
        tiger_by_backend=tigers,
        **kwargs,
    )


# --------------------------------------------------------------------------- #
# Basic quota enforcement
# --------------------------------------------------------------------------- #
class TestQuota:
    def test_capacity_view(self, pool):
        status = pool.capacity("line-a")
        assert status.quota == 40
        assert status.used == 0
        assert status.remaining == 40
        assert status.configured

    def test_unconfigured_line(self, pool, tigers):
        with pytest.raises(QuotaNotConfigured):
            pool.register(
                "unknown-line",
                inspection_task,
                tiger_by_backend=tigers,
            )
        status = pool.capacity("unknown-line")
        assert not status.configured

    def test_register_accepts_until_quota(self, pool, tigers):
        for i in range(5):
            result = _register(pool, tigers, "line-b", batch_id=f"B{i}")
            assert result.status == ACCEPTED
            assert result.accepted
        status = pool.capacity("line-b")
        assert status.used == 5
        assert status.remaining == 0

        rejected = _register(pool, tigers, "line-b", batch_id="B-overflow")
        assert rejected.status == REJECTED
        assert not rejected.accepted
        assert rejected.remaining == 0

    def test_raise_on_reject(self, pool, tigers):
        for i in range(5):
            _register(pool, tigers, "line-b", batch_id=f"B{i}")
        with pytest.raises(QuotaExhausted):
            pool.register(
                "line-b",
                unique_inspection_task,
                kwargs={"batch_id": "B-overflow"},
                unique=True,
                tiger_by_backend=tigers,
                raise_on_reject=True,
            )

    def test_response_identifies_acceptance_and_backend(self, pool, tigers):
        result = _register(pool, tigers, batch_id="B1")
        body = result.as_dict()
        assert body == {
            "status": ACCEPTED,
            "accepted": True,
            "line_id": "line-a",
            "task_id": result.task_id,
            "backend_id": result.backend_id,
            "used": 1,
            "quota": 40,
            "remaining": 39,
        }
        assert result.backend_id in tigers

    def test_quota_is_global_not_per_backend(self, pool, tigers):
        # Quota 5 shared across two backends: total registrations must be 5,
        # never 5 per backend.
        for i in range(5):
            assert _register(pool, tigers, "line-b", batch_id=f"B{i}").accepted
        assert pool.capacity("line-b").used == 5
        total_enqueued = sum(
            conn.zcard("t:queued:inspection") for conn in tigers_connection(tigers)
        )
        assert total_enqueued == 5

    def test_lowering_quota_keeps_existing_slots(self, pool, tigers):
        for i in range(5):
            _register(pool, tigers, "line-b", batch_id=f"B{i}")
        # Lower below current usage.
        pool.set_quota("line-b", 2)
        status = pool.capacity("line-b")
        assert status.quota == 2
        assert status.used == 5  # accepted materials untouched
        assert status.remaining == 0
        assert _register(pool, tigers, "line-b", batch_id="B-new").status == REJECTED

    def test_reregister_after_release(self, pool, tigers):
        for i in range(5):
            _register(pool, tigers, "line-b", batch_id=f"B{i}")
        assert _register(pool, tigers, "line-b", batch_id="B6").status == REJECTED

        slot = pool.list_slots("line-b")[0]
        assert pool._release_task_id(slot["task_id"], "line-b")
        assert pool.capacity("line-b").remaining == 1

        again = _register(pool, tigers, "line-b", batch_id="B6")
        assert again.status == ACCEPTED

    def test_zero_quota_rejects_everything(self, pool, tigers):
        pool.set_quota("line-b", 0)
        result = _register(pool, tigers, "line-b", batch_id="ZERO")
        assert result.status == REJECTED
        assert result.remaining == 0
        assert pool.capacity("line-b").used == 0

    def test_set_quota_validates_input(self, pool):
        with pytest.raises(ValueError):
            pool.set_quota("line-b", -1)
        with pytest.raises(ValueError):
            pool.set_quota("line-b", 1.5)  # type: ignore[arg-type]

    def test_backend_reregister_rotates_metadata(self, pool):
        pool.backends.deactivate("redis-1")
        # Re-adding the same id reactivates it and points at a new URL.
        record = pool.backends.register(
            "redis-1", "redis://new-host:6379/7", "inspection"
        )
        assert record.status == "active"
        assert record.url == "redis://new-host:6379/7"
        assert len(pool.backends.list()) == 2  # no duplicate entry

    def test_remove_unknown_backend_raises(self, pool):
        from tasktiger.capacity import BackendNotFound

        with pytest.raises(BackendNotFound):
            pool.backends.remove("does-not-exist")


def tigers_connection(tigers):
    return [t.connection for t in tigers.values()]


# --------------------------------------------------------------------------- #
# Unique semantics
# --------------------------------------------------------------------------- #
class TestUnique:
    def test_duplicate_unique_registration_uses_no_slot(self, pool, tigers):
        first = _register(pool, tigers, batch_id="DUP")
        assert first.status == ACCEPTED
        used_after_first = pool.capacity("line-a").used

        second = _register(pool, tigers, batch_id="DUP")
        assert second.status == DUPLICATE
        assert second.duplicate
        assert second.task_id == first.task_id
        assert second.backend_id == first.backend_id
        # No additional slot consumed.
        assert pool.capacity("line-a").used == used_after_first
        # Only one task got enqueued on the backends.
        total = sum(
            conn.zcard("t:queued:inspection") for conn in tigers_connection(tigers)
        )
        assert total == 1

    def test_duplicate_under_full_quota_still_duplicate(self, pool, tigers):
        for i in range(5):
            _register(pool, tigers, "line-b", batch_id=f"B{i}")
        # Re-registering an existing batch must report DUPLICATE, not REJECTED,
        # and must not consume a slot.
        dup = _register(pool, tigers, "line-b", batch_id="B0")
        assert dup.status == DUPLICATE
        assert pool.capacity("line-b").used == 5

    def test_unique_key_dedup(self, pool, tigers):
        r1 = pool.register(
            "line-a",
            unique_key_inspection_task,
            kwargs={"batch_id": "K1", "lab": "north"},
            unique=True,
            unique_key=["batch_id"],
            tiger_by_backend=tigers,
        )
        r2 = pool.register(
            "line-a",
            unique_key_inspection_task,
            kwargs={"batch_id": "K1", "lab": "south"},
            unique=True,
            unique_key=["batch_id"],
            tiger_by_backend=tigers,
        )
        assert r1.accepted and r2.duplicate and r2.task_id == r1.task_id

    def test_non_unique_tasks_each_get_a_slot(self, pool, tigers):
        r1 = pool.register(
            "line-a", inspection_task, tiger_by_backend=tigers, unique=False
        )
        r2 = pool.register(
            "line-a", inspection_task, tiger_by_backend=tigers, unique=False
        )
        assert r1.accepted and r2.accepted
        assert r1.task_id != r2.task_id
        assert pool.capacity("line-a").used == 2

    def test_duplicate_allowed_after_slot_released(self, pool, tigers):
        first = _register(pool, tigers, batch_id="DUP")
        pool._release_task_id(first.task_id, "line-a")
        second = _register(pool, tigers, batch_id="DUP")
        assert second.status == ACCEPTED
        assert second.task_id == first.task_id  # same deterministic unique id


# --------------------------------------------------------------------------- #
# Slot lifetime across states and retries
# --------------------------------------------------------------------------- #
class TestSlotLifetime:
    def test_slot_survives_worker_run_on_success(self, pool, tigers, backends):
        result = _register(pool, tigers, batch_id="L1")
        backend_id = result.backend_id
        tiger = tigers[backend_id]

        Worker(tiger).run(once=True, force_once=True)
        # Task finished; the slot itself is only released by the capacity
        # worker/reconciler, a plain worker leaves coordinator state intact.
        assert tiger.connection.zcard("t:queued:inspection") == 0
        assert pool.capacity("line-a").used == 1

    def test_capacity_worker_releases_on_success(self, pool, tigers):
        result = _register(pool, tigers, batch_id="L2")
        tiger = tigers[result.backend_id]
        CapacityWorker(tiger, pool).run(once=True, force_once=True)
        assert pool.capacity("line-a").used == 0

    def test_slot_held_through_scheduled_delay(self, pool, tigers):
        result = pool.register(
            "line-a",
            inspection_task,
            unique=True,
            kwargs={"batch_id": "SCHED"},
            when=datetime.timedelta(hours=1),
            tiger_by_backend=tigers,
        )
        assert result.accepted
        tiger = tigers[result.backend_id]
        assert tiger.connection.zcard("t:scheduled:inspection") == 1
        assert pool.capacity("line-a").used == 1

    def test_slot_held_through_retry(self, pool, tigers):
        import time

        result = pool.register(
            "line-a",
            failing_retry_task,
            unique=True,
            kwargs={"batch_id": "RETRY"},
            tiger_by_backend=tigers,
        )
        tiger = tigers[result.backend_id]
        # First execution fails and is moved to SCHEDULED for an automatic
        # retry. The slot must remain occupied.
        Worker(tiger).run(once=True, force_once=True)
        assert tiger.connection.zcard("t:scheduled:inspection") == 1
        assert pool.capacity("line-a").used == 1

        # Exhaust all retries: the task ends in ERROR, still occupying its
        # slot until the terminal state is reconciled.
        for _ in range(4):
            time.sleep(0.08)
            Worker(tiger).run(once=True, force_once=True)
        assert tiger.connection.zcard("t:error:inspection") == 1
        assert pool.capacity("line-a").used == 1

        # A terminal ERROR task is reclaimable by the reconciler.
        report = Reconciler(pool, grace_period=0.0).reconcile()
        assert result.task_id in report.released
        assert pool.capacity("line-a").used == 0

    def test_capacity_worker_releases_on_permanent_failure(self, pool, tigers):
        result = pool.register(
            "line-a",
            permanent_failure_task,
            unique=True,
            kwargs={"batch_id": "PERM"},
            tiger_by_backend=tigers,
        )
        tiger = tigers[result.backend_id]
        # No retry configured: the task ends in ERROR and its slot is
        # released immediately by the capacity worker.
        CapacityWorker(tiger, pool).run(once=True, force_once=True)
        assert tiger.connection.zcard("t:error:inspection") == 1
        assert pool.capacity("line-a").used == 0

    def test_capacity_worker_releases_silent_terminal_failure(
        self, pool, tigers
    ):
        import time

        result = pool.register(
            "line-a",
            silent_failure_task,
            unique=True,
            kwargs={"batch_id": "SILENT"},
            tiger_by_backend=tigers,
        )
        tiger = tigers[result.backend_id]
        # First run fails and schedules a retry (slot retained).
        CapacityWorker(tiger, pool).run(once=True, force_once=True)
        assert tiger.connection.zcard("t:scheduled:inspection") == 1
        assert pool.capacity("line-a").used == 1

        # Exhaust the single retry. With log_error=False the task is removed
        # without entering the ERROR queue, which is still terminal.
        for _ in range(3):
            time.sleep(0.08)
            CapacityWorker(tiger, pool).run(once=True, force_once=True)
        assert tiger.connection.zcard("t:error:inspection") == 0
        assert pool.capacity("line-a").used == 0


# --------------------------------------------------------------------------- #
# Backend management and the reconciler
# --------------------------------------------------------------------------- #
class TestBackendsAndReconciler:
    def test_no_active_backend(self, coordinator, tigers):
        fresh = CapacityPool(coordinator)
        fresh.set_quota("line-a", 3)
        with pytest.raises(NoActiveBackend):
            fresh.register(
                "line-a", inspection_task, tiger_by_backend=tigers
            )

    def test_draining_backend_gets_no_new_registrations(self, pool, tigers):
        pool.backends.deactivate("redis-1")
        for i in range(4):
            result = _register(pool, tigers, batch_id=f"R{i}")
            assert result.backend_id == "redis-2"
        pool.backends.activate("redis-1")
        result = _register(pool, tigers, batch_id="R4")
        assert result.backend_id == "redis-1"

    def test_reconciler_reclaims_vanished_task(self, pool, tigers, backends):
        result = _register(pool, tigers, batch_id="V1")
        task_id = result.task_id
        conn = backends[result.backend_id]
        # Simulate the task being completed and cleaned up on the backend
        # without an immediate slot release.
        conn.delete(f"t:task:{task_id}")
        conn.zrem("t:queued:inspection", task_id)

        report = Reconciler(pool, grace_period=0.0).reconcile()
        assert task_id in report.released
        assert pool.capacity("line-a").used == 0

    def test_reconciler_keeps_live_tasks(self, pool, tigers):
        result = _register(pool, tigers, batch_id="ALIVE")
        report = Reconciler(pool, grace_period=0.0).reconcile()
        assert result.task_id not in report.released
        assert pool.capacity("line-a").used == 1

    def test_reconciler_keeps_retryable_error_task(self, pool, tigers):
        from tasktiger._internal import ERROR, SCHEDULED
        from tasktiger.task import Task

        result = pool.register(
            "line-a",
            failing_retry_task,
            unique=True,
            kwargs={"batch_id": "ERR-RETRY"},
            tiger_by_backend=tigers,
        )
        tiger = tigers[result.backend_id]
        Worker(tiger).run(once=True, force_once=True)
        # After one failed execution the task waits in SCHEDULED and still
        # has retries left. Manually move it to the ERROR queue (e.g. for
        # operator inspection); the reconciler must keep its slot.
        task = Task.from_id(tiger, "inspection", SCHEDULED, result.task_id)
        task._move(from_state=SCHEDULED, to_state=ERROR)

        report = Reconciler(pool, grace_period=0.0).reconcile()
        assert result.task_id not in report.released
        assert pool.capacity("line-a").used == 1

        # Once the retry budget is exhausted the ERROR is terminal.
        tiger.connection.set(
            f"t:task:{result.task_id}:executions_count", 2
        )
        report = Reconciler(pool, grace_period=0.0).reconcile()
        assert result.task_id in report.released
        assert pool.capacity("line-a").used == 0

    def test_worker_survives_coordinator_outage(self, pool, tigers, monkeypatch):
        import redis as redis_lib

        result = _register(pool, tigers, batch_id="COORD-OUTAGE")
        tiger = tigers[result.backend_id]

        def broken_release(task_id):
            raise redis_lib.ConnectionError("coordinator is down")

        monkeypatch.setattr(pool, "release_by_task_id", broken_release)
        # The task still executes successfully; the failed release must not
        # bubble up out of the worker.
        CapacityWorker(tiger, pool).run(once=True, force_once=True)
        assert pool.capacity("line-a").used == 1  # not released yet

        # Coordinator comes back; the reconciler reclaims the finished slot.
        monkeypatch.undo()
        report = Reconciler(pool, grace_period=0.0).reconcile()
        assert result.task_id in report.released
        assert pool.capacity("line-a").used == 0

    def test_release_by_task_id_works_across_backends(self, pool, tigers):
        r1 = _register(pool, tigers, "line-a", batch_id="X1")
        r2 = _register(pool, tigers, "line-b", batch_id="Y1")
        assert r1.backend_id != r2.backend_id or True  # either backend is fine
        assert pool.release_by_task_id(r1.task_id)
        assert pool.release_by_task_id(r2.task_id)
        assert pool.capacity("line-a").used == 0
        assert pool.capacity("line-b").used == 0

    def test_reconciler_reclaims_crashed_registrar(self, pool):
        # Slot acquired but never bound to a backend (registrar crashed).
        keys = pool._line_keys("line-a")
        task_id = "crashed-registration"
        pool.coordinator.zadd(keys["slots"], {task_id: pool.now() - 1000})
        assert pool.capacity("line-a").used == 1
        report = Reconciler(pool, grace_period=60).reconcile()
        assert task_id in report.released
        assert pool.capacity("line-a").used == 0

    def test_reconciler_waits_within_grace_period(self, pool, tigers):
        result = _register(pool, tigers, batch_id="GRACE")
        conn = tigers[result.backend_id].connection
        conn.flushdb()  # backend lost its data
        report = Reconciler(pool, grace_period=3600).reconcile()
        # Within grace: don't reclaim yet (might be a transient blip).
        assert result.task_id in report.skipped
        assert pool.capacity("line-a").used == 1
        # After grace expiry the slot is reclaimed.
        report = Reconciler(pool, grace_period=0.0).reconcile()
        assert result.task_id in report.released

    def test_backend_removal_reclaims_all_its_slots(self, pool, tigers):
        ids = []
        for i in range(4):
            result = _register(pool, tigers, batch_id=f"RM{i}")
            ids.append((result.task_id, result.backend_id))
        removed_backend = ids[0][1]
        pool.backends.remove(removed_backend)  # status -> gone

        report = Reconciler(pool, grace_period=0.0).reconcile()
        removed_ids = {task_id for task_id, b in ids if b == removed_backend}
        assert removed_ids.issubset(set(report.released))
        # No quota remains stranded.
        remaining_backend = next(
            b for b in ("redis-1", "redis-2") if b != removed_backend
        )
        still_used = {
            slot["task_id"] for slot in pool.list_slots("line-a")
        }
        assert removed_ids.isdisjoint(still_used)
        assert all(
            pool.slot_details(task_id) is None for task_id in removed_ids
        )
        # The other backend's slots keep working.
        assert pool.capacity("line-a").used == len(
            [1 for _, b in ids if b == remaining_backend]
        )

    def test_reconciler_idempotent(self, pool, tigers):
        _register(pool, tigers, batch_id="IDEM")
        first = Reconciler(pool, grace_period=0.0).reconcile()
        second = Reconciler(pool, grace_period=0.0).reconcile()
        assert first.released == []  # live task, nothing to do
        assert second.released == []

    def test_unreachable_backend_does_not_release_slots(self, pool, tigers):
        result = _register(pool, tigers, batch_id="NET")

        def broken_factory(backend: Backend):
            conn = redis_lib.Redis(
                host="127.0.0.1", port=1, db=TEST_DB, decode_responses=True
            )
            conn.socket_connect_timeout = 0.2
            return conn

        # Even with an expired grace period, an active backend that is merely
        # unreachable must keep its slots (the task may still be running).
        reconciler = Reconciler(
            pool, grace_period=0.0, connection_factory=broken_factory
        )
        report = reconciler.reconcile()
        assert result.backend_id in report.unreachable_backends
        assert pool.capacity("line-a").used == 1
        reconciler.close()

    def test_gone_unreachable_backend_reclaims_after_grace(
        self, pool, tigers
    ):
        result = _register(pool, tigers, batch_id="GONE-NET")
        pool.backends.remove(result.backend_id)

        def broken_factory(backend: Backend):
            conn = redis_lib.Redis(
                host="127.0.0.1", port=1, db=TEST_DB, decode_responses=True
            )
            conn.socket_connect_timeout = 0.2
            return conn

        # Within the grace period nothing is reclaimed yet.
        reconciler = Reconciler(
            pool, grace_period=3600, connection_factory=broken_factory
        )
        report = reconciler.reconcile()
        assert result.task_id in report.skipped
        assert pool.capacity("line-a").used == 1

        # After the grace period the operator-declared removal wins, so the
        # quota is restored instead of being stranded forever.
        reconciler.grace_period = 0.0
        report = reconciler.reconcile()
        assert result.task_id in report.released
        assert pool.capacity("line-a").used == 0
        reconciler.close()


# --------------------------------------------------------------------------- #
# Isolation between lines and foreign data
# --------------------------------------------------------------------------- #
class TestIsolation:
    def test_lines_are_independent(self, pool, tigers):
        _register(pool, tigers, "line-a", batch_id="A1")
        for i in range(5):
            _register(pool, tigers, "line-b", batch_id=f"B{i}")
        assert pool.capacity("line-a").used == 1
        assert pool.capacity("line-b").used == 5
        # line-b is full, line-a still has room.
        assert _register(pool, tigers, "line-a", batch_id="A2").accepted

    def test_foreign_queue_data_ignored(
        self, pool, tigers, other_line_on_backends
    ):
        result = _register(pool, tigers, batch_id="OWN1")
        # Foreign entries share the backend queue keys but are not ours.
        report = Reconciler(pool, grace_period=0.0).reconcile()
        assert result.task_id not in report.released
        assert pool.capacity("line-a").used == 1

    def test_foreign_same_named_line_does_not_affect_stats(
        self, pool, tigers, coordinator, other_line_on_backends
    ):
        # A different system using the same coordinator with same line id but
        # a different key prefix must not influence our statistics.
        foreign_pool = CapacityPool(coordinator, key_prefix="foreign-tcap")
        foreign_pool.set_quota("line-a", 1)
        # Directly simulate foreign slot state.
        fkeys = foreign_pool._line_keys("line-a")
        coordinator.zadd(fkeys["slots"], {"foreign-slot": 1.0})

        status = pool.capacity("line-a")
        assert status.used == 0
        assert status.quota == 40


# --------------------------------------------------------------------------- #
# Concurrency: only one registrar wins the last slot
# --------------------------------------------------------------------------- #
class TestConcurrency:
    def test_race_for_last_slot(self, pool, tigers):
        pool.set_quota("line-b", 1)
        barrier = threading.Barrier(8)
        outcomes = []
        lock = threading.Lock()

        def worker(idx):
            barrier.wait()
            result = pool.register(
                "line-b",
                inspection_task,
                kwargs={"batch_id": f"race-{idx}"},
                unique=False,
                tiger_by_backend=tigers,
            )
            with lock:
                outcomes.append(result.status)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert outcomes.count(ACCEPTED) == 1
        assert outcomes.count(REJECTED) == 7
        assert pool.capacity("line-b").used == 1


# --------------------------------------------------------------------------- #
# Enqueue failure rolls the slot back
# --------------------------------------------------------------------------- #
class TestRollback:
    def test_slot_rolled_back_when_enqueue_fails(self, pool, tigers, monkeypatch):
        def boom(*args, **kwargs):
            raise RuntimeError("backend unavailable")

        # No matter which backend the pool picks, enqueuing fails.
        for tiger in tigers.values():
            monkeypatch.setattr(tiger, "delay", boom)
        with pytest.raises(RuntimeError):
            pool.register(
                "line-a",
                inspection_task,
                tiger_by_backend=tigers,
                unique=False,
            )
        assert pool.capacity("line-a").used == 0
        # No leftover slot hash / task index.
        assert not coordinator_keys_left(pool)

    def test_release_is_idempotent(self, pool, tigers):
        result = _register(pool, tigers, batch_id="IDEMREL")
        assert pool.release_by_task_id(result.task_id) is True
        assert pool.release_by_task_id(result.task_id) is False
        assert pool.capacity("line-a").used == 0


def coordinator_keys_left(pool: CapacityPool) -> bool:
    return bool(list(pool.coordinator.scan_iter(match=pool.key("slot", "*"))))
