"""
Tests for the online scheduled-task migration between two Redis instances.

The "old" and "new" sides use two logical databases (env-overridable); the
migration code only ever talks to them through separate connections, exactly
like two independently deployed Redis servers.
"""

import datetime
import json
import logging
import os
import threading
import time

import pytest
import redis

from tasktiger import TaskTiger, Worker
from tasktiger._internal import ACTIVE, QUEUED, SCHEDULED
from tasktiger.executor import SyncExecutor
from tasktiger.migration import (
    ALREADY_CLAIMED,
    CANCELLED,
    NOT_FOUND,
    RESCHEDULED,
    QueueMigrator,
    ReservationRouter,
)
from tasktiger.migration.migrator import (
    CLAIMED_ON_OLD,
    payload_identity,
    remap_id,
    rewrite_payload_id,
)

from .config import DELAY, REDIS_HOST, TEST_DB
from .utils import TEST_TIGER_CONFIG, setup_structlog

NEW_DB = int(os.environ.get("REDIS_NEW_DB", str(TEST_DB + 1)))

RECORD_KEY = "migration_records"
QUEUE = "inventory_release"

MIGRATION_CONFIG = dict(TEST_TIGER_CONFIG)
# Promote due scheduled tasks on every worker run, without a group lock.
MIGRATION_CONFIG["QUEUE_SCHEDULED_TASKS_TIME"] = 0
MIGRATION_CONFIG["STATS_INTERVAL"] = 0


def record_execution(value):
    """Task that records every execution in the *old* database."""
    with redis.Redis(host=REDIS_HOST, db=TEST_DB, decode_responses=True) as conn:
        conn.rpush(RECORD_KEY, value)


def record_bytes(value):
    """Task that records binary payloads base64-encoded."""
    import base64

    with redis.Redis(host=REDIS_HOST, db=TEST_DB, decode_responses=True) as conn:
        conn.rpush(RECORD_KEY, base64.b64encode(value).decode("ascii"))


_module_tiger = TaskTiger(
    connection=redis.Redis(host=REDIS_HOST, db=TEST_DB, decode_responses=True),
    config=dict(MIGRATION_CONFIG),
)


@_module_tiger.task(unique=True)
def unique_record(value):
    with redis.Redis(host=REDIS_HOST, db=TEST_DB, decode_responses=True) as conn:
        conn.rpush(RECORD_KEY, "unique:%s" % value)


def _make_tiger(db):
    setup_structlog()
    conn = redis.Redis(host=REDIS_HOST, db=db, decode_responses=True)
    tiger = TaskTiger(connection=conn, config=dict(MIGRATION_CONFIG))
    tiger.log.setLevel(logging.CRITICAL)
    return tiger


@pytest.fixture
def old_tiger():
    tiger = _make_tiger(TEST_DB)
    tiger.connection.flushdb()
    yield tiger
    tiger.connection.flushdb()
    tiger.connection.close()
    tiger.connection.connection_pool.disconnect()


@pytest.fixture
def new_tiger():
    tiger = _make_tiger(NEW_DB)
    tiger.connection.flushdb()
    yield tiger
    tiger.connection.flushdb()
    tiger.connection.close()
    tiger.connection.connection_pool.disconnect()


@pytest.fixture
def migrator(old_tiger, new_tiger):
    return QueueMigrator(old_tiger, new_tiger)


@pytest.fixture
def router(old_tiger, new_tiger):
    return ReservationRouter(old_tiger, new_tiger)


def run_worker(tiger, rounds=2):
    for _ in range(rounds):
        Worker(tiger, executor_class=SyncExecutor).run(once=True, force_once=True)


def future(seconds=DELAY):
    return datetime.datetime.utcnow() + datetime.timedelta(seconds=seconds)


def records(tiger):
    return tiger.connection.lrange(RECORD_KEY, 0, -1)


def scheduled_score(tiger, queue, task_id):
    return tiger.connection.zscore(tiger._key(SCHEDULED, queue), task_id)


def plant_foreign_task(tiger, queue, task_id, score, args):
    """Plant another business's task directly in the given Redis."""
    payload = json.dumps(
        {
            "id": task_id,
            "func": "tests.test_migration:record_execution",
            "args": args,
        }
    )
    tiger.connection.set(tiger._key("task", task_id), payload)
    tiger.connection.zadd(tiger._key(SCHEDULED, queue), {task_id: score})
    tiger.connection.sadd(tiger._key(SCHEDULED), queue)
    return payload


class TestBasicMigration:
    def test_migrate_scheduled_tasks(self, old_tiger, new_tiger, migrator):
        tasks = [
            old_tiger.delay(
                record_execution,
                args=["r%d" % i],
                kwargs=None,
                queue=QUEUE,
                when=future(3600),
            )
            for i in range(3)
        ]
        old_scores = {
            task.id: scheduled_score(old_tiger, QUEUE, task.id) for task in tasks
        }
        old_payloads = {
            task.id: old_tiger.connection.get(old_tiger._key("task", task.id))
            for task in tasks
        }

        stats = migrator.migrate_queue(QUEUE)
        assert stats.migrated == 3
        assert stats.failed == []

        # Old side is fully drained.
        assert old_tiger.connection.zcard(old_tiger._key(SCHEDULED, QUEUE)) == 0
        assert old_tiger.connection.smembers(old_tiger._key(SCHEDULED)) == set()
        for task in tasks:
            assert old_tiger.connection.get(old_tiger._key("task", task.id)) is None
            # Forwarding markers keep the original id routable.
            fwd = old_tiger.connection.hget(migrator._fwd_key(QUEUE), task.id)
            assert fwd is not None
            assert json.loads(fwd)["nid"] == task.id

        # New side holds the reservations with identical ids, scores, payloads.
        assert new_tiger.connection.zcard(new_tiger._key(SCHEDULED, QUEUE)) == 3
        assert new_tiger.connection.smembers(new_tiger._key(SCHEDULED)) == {QUEUE}
        for task in tasks:
            assert scheduled_score(new_tiger, QUEUE, task.id) == old_scores[task.id]
            new_payload = json.loads(
                new_tiger.connection.get(new_tiger._key("task", task.id))
            )
            assert new_payload == json.loads(old_payloads[task.id])
            # Directory maps the original id to itself (no collision).
            assert (
                new_tiger.connection.hget(migrator._dir_key(QUEUE), task.id) == task.id
            )

    def test_migrated_task_executes_on_new_side_at_confirmed_time(
        self, old_tiger, new_tiger, migrator
    ):
        task = old_tiger.delay(
            record_execution, args=["on-time"], queue=QUEUE, when=future()
        )
        migrator.migrate_queue(QUEUE)

        # Before the confirmed time the task must not run, on either side.
        run_worker(new_tiger)
        run_worker(old_tiger)
        assert records(old_tiger) == []
        assert scheduled_score(new_tiger, QUEUE, task.id) is not None

        time.sleep(DELAY)
        run_worker(new_tiger)
        assert records(old_tiger) == ["on-time"]
        assert new_tiger.connection.zcard(new_tiger._key(SCHEDULED, QUEUE)) == 0

    def test_execution_does_not_need_old_redis(self, old_tiger, new_tiger, migrator):
        old_tiger.delay(record_execution, args=["offline"], queue=QUEUE, when=future())
        migrator.migrate_queue(QUEUE)

        # Simulate the old Redis being decommissioned: nothing may reference
        # it anymore for the reservation to execute.
        old_tiger.connection.close()
        old_tiger.connection.connection_pool.disconnect()

        time.sleep(DELAY)
        run_worker(new_tiger)
        with redis.Redis(host=REDIS_HOST, db=TEST_DB, decode_responses=True) as c:
            assert c.lrange(RECORD_KEY, 0, -1) == ["offline"]

    def test_migrate_is_idempotent(self, old_tiger, new_tiger, migrator):
        old_tiger.delay(record_execution, args=["x"], queue=QUEUE, when=future())
        stats1 = migrator.migrate_queue(QUEUE)
        assert stats1.migrated == 1
        stats2 = migrator.migrate_queue(QUEUE)
        assert stats2.migrated == 0
        assert new_tiger.connection.zcard(new_tiger._key(SCHEDULED, QUEUE)) == 1

    def test_failing_task_does_not_stall_the_pass(self, old_tiger, new_tiger, migrator):
        bad = old_tiger.delay(
            record_execution, args=["bad"], queue=QUEUE, when=future()
        )
        old_tiger.delay(record_execution, args=["good"], queue=QUEUE, when=future())

        original_commit = migrator._commit

        def failing_commit(queue, oid, nid, mode):
            if oid == bad.id:
                raise RuntimeError("simulated failure")
            return original_commit(queue, oid, nid, mode)

        migrator._commit = failing_commit
        stats = migrator.migrate_queue(QUEUE)
        assert stats.migrated == 1
        assert len(stats.failed) == 1
        assert stats.failed[0][0] == bad.id
        # The next run retries the failed task.
        migrator._commit = original_commit
        stats = migrator.migrate_queue(QUEUE)
        assert stats.migrated == 1
        assert stats.failed == []

    def test_executions_history_is_migrated(self, old_tiger, new_tiger, migrator):
        task = old_tiger.delay(
            record_execution, args=["hist"], queue=QUEUE, when=future()
        )
        execution = json.dumps({"success": False, "time_failed": 123.0})
        old_tiger.connection.rpush(
            old_tiger._key("task", task.id, "executions"), execution
        )
        old_tiger.connection.set(old_tiger._key("task", task.id, "executions_count"), 1)

        migrator.migrate_queue(QUEUE)

        assert new_tiger.connection.lrange(
            new_tiger._key("task", task.id, "executions"), 0, -1
        ) == [execution]
        assert (
            new_tiger.connection.get(
                new_tiger._key("task", task.id, "executions_count")
            )
            == "1"
        )
        assert (
            old_tiger.connection.get(
                old_tiger._key("task", task.id, "executions_count")
            )
            is None
        )

    def test_binary_payload_survives_migration(self, old_tiger, new_tiger, migrator):
        sample = b"\x00\xffbinary\x00payload"
        old_tiger.delay(record_bytes, args=[sample], queue=QUEUE, when=future())
        migrator.migrate_queue(QUEUE)

        time.sleep(DELAY)
        run_worker(new_tiger)
        import base64

        assert records(old_tiger) == [base64.b64encode(sample).decode("ascii")]


class TestExactlyOnce:
    def test_task_claimed_by_old_side_before_migration(
        self, old_tiger, new_tiger, migrator
    ):
        """A reservation that expires before the migrator gets to it is
        claimed and finished by an old-side worker, exactly once."""
        old_tiger.delay(
            record_execution, args=["old-claim"], queue=QUEUE, when=future()
        )
        time.sleep(DELAY)
        # Old worker promotes and executes it before the migration.
        run_worker(old_tiger)
        assert records(old_tiger) == ["old-claim"]

        stats = migrator.migrate_queue(QUEUE)
        assert stats.migrated == 0

        run_worker(new_tiger)
        run_worker(old_tiger)
        assert records(old_tiger) == ["old-claim"]

    def test_task_promoted_on_old_during_migration(
        self, old_tiger, new_tiger, migrator
    ):
        """If the old side promotes the task to QUEUED first, the migrator
        leaves it alone and the old worker finishes it."""
        task = old_tiger.delay(
            record_execution, args=["promoted"], queue=QUEUE, when=future()
        )
        # Promote to QUEUED on the old side (what an old worker would do).
        old_tiger.scripts.zpoppush(
            old_tiger._key(SCHEDULED, QUEUE),
            old_tiger._key(QUEUED, QUEUE),
            1,
            None,
            time.time(),
            if_exists=("noupdate",),
            on_success=(
                "update_sets",
                QUEUE,
                old_tiger._key(SCHEDULED),
                old_tiger._key(QUEUED),
            ),
        )
        outcome = migrator.migrate_task(QUEUE, task.id)
        assert outcome == CLAIMED_ON_OLD
        assert scheduled_score(new_tiger, QUEUE, task.id) is None

        run_worker(old_tiger)
        run_worker(new_tiger)
        assert records(old_tiger) == ["promoted"]

    def test_concurrent_migration_and_workers_execute_exactly_once(
        self, old_tiger, new_tiger, migrator
    ):
        """Expiring reservations may be claimed by either side while the
        migration runs, but every reservation executes exactly once."""
        n = 20
        for i in range(n):
            old_tiger.delay(
                record_execution,
                args=["race-%02d" % i],
                queue=QUEUE,
                when=future(DELAY * (1 + (i % 3))),
            )

        migration_error = []

        def migrate():
            try:
                migrator.migrate_queue(
                    QUEUE, follow=True, idle_rounds=5, idle_sleep=0.05
                )
            except Exception as exc:  # pragma: no cover
                migration_error.append(exc)

        thread = threading.Thread(target=migrate)
        thread.start()
        deadline = time.time() + 15
        while thread.is_alive() and time.time() < deadline:
            run_worker(old_tiger, rounds=1)
            run_worker(new_tiger, rounds=1)
        thread.join(timeout=5)
        assert not migration_error

        # Drain anything left on either side.
        def pending_work():
            return any(
                tiger.connection.zcard(tiger._key(state, QUEUE))
                for tiger in (old_tiger, new_tiger)
                for state in (SCHEDULED, QUEUED, ACTIVE)
            )

        deadline = time.time() + 15
        while pending_work() and time.time() < deadline:
            run_worker(old_tiger, rounds=1)
            run_worker(new_tiger, rounds=1)
            time.sleep(0.1)

        got = records(old_tiger)
        assert sorted(got) == ["race-%02d" % i for i in range(n)]
        assert len(got) == len(set(got)) == n
        # Nothing is left anywhere.
        assert not pending_work()


class TestReschedule:
    def test_reschedule_on_old_before_migration(
        self, old_tiger, new_tiger, migrator, router
    ):
        task = old_tiger.delay(
            record_execution, args=["rs"], queue=QUEUE, when=future(3600)
        )
        new_time = time.time() + 7200
        result = router.reschedule(QUEUE, task.id, new_time)
        assert result.status == RESCHEDULED
        assert result.side == "old"
        assert scheduled_score(old_tiger, QUEUE, task.id) == new_time
        payload = json.loads(old_tiger.connection.get(old_tiger._key("task", task.id)))
        # The payload's scheduled_at round-trips through Redis cjson, which
        # limits the precision slightly.
        assert payload["scheduled_at"] == pytest.approx(new_time, abs=1e-3)

        # The rescheduled time survives the migration.
        migrator.migrate_queue(QUEUE)
        assert scheduled_score(new_tiger, QUEUE, task.id) == new_time

    def test_reschedule_on_new_after_migration(
        self, old_tiger, new_tiger, migrator, router
    ):
        task = old_tiger.delay(
            record_execution, args=["rs2"], queue=QUEUE, when=future()
        )
        migrator.migrate_queue(QUEUE)

        new_time = time.time() + 7200
        result = router.reschedule(QUEUE, task.id, new_time)
        assert result.status == RESCHEDULED
        assert result.side == "new"
        assert scheduled_score(new_tiger, QUEUE, task.id) == new_time

        # The new time governs: the task does not run at the old time.
        time.sleep(DELAY)
        run_worker(new_tiger)
        assert records(old_tiger) == []
        assert scheduled_score(new_tiger, QUEUE, task.id) == new_time

    def test_reschedule_while_migration_in_flight(
        self, old_tiger, new_tiger, migrator, router
    ):
        """A reschedule arriving between commit and activate is routed to the
        new side and completes the activation instead of failing."""
        task = old_tiger.delay(
            record_execution, args=["rs3"], queue=QUEUE, when=future(3600)
        )
        payload = old_tiger.connection.get(old_tiger._key("task", task.id))
        score = scheduled_score(old_tiger, QUEUE, task.id)
        mode, nid, _rewritten, expected = migrator._plan(QUEUE, task.id, payload)
        assert migrator._prepare(QUEUE, task.id, nid, score, mode, expected) == "ok"
        committed, cscore, cpayload, execs, exec_count, _ = migrator._commit(
            QUEUE, task.id, nid, mode
        )
        assert committed
        # The task is now committed on the old side but not yet activated on
        # the new side (in flight).

        new_time = time.time() + 5400
        result = router.reschedule(QUEUE, task.id, new_time)
        assert result.status == RESCHEDULED
        assert result.side == "new"
        assert scheduled_score(new_tiger, QUEUE, task.id) == new_time
        payload = json.loads(new_tiger.connection.get(new_tiger._key("task", task.id)))
        assert payload["scheduled_at"] == pytest.approx(new_time, abs=1e-3)

    def test_reschedule_between_prepare_and_commit_uses_new_time(
        self, old_tiger, new_tiger, migrator
    ):
        """A reschedule landing on the old side after the migrator read the
        task but before the atomic commit is captured by the commit: the new
        time is what gets migrated."""
        task = old_tiger.delay(
            record_execution, args=["rs5"], queue=QUEUE, when=future(3600)
        )
        payload = old_tiger.connection.get(old_tiger._key("task", task.id))
        score = scheduled_score(old_tiger, QUEUE, task.id)
        mode, nid, _rewritten, expected = migrator._plan(QUEUE, task.id, payload)
        assert migrator._prepare(QUEUE, task.id, nid, score, mode, expected) == "ok"

        # Customer service reschedules on the old side *after* the migrator
        # prepared but *before* it commits.
        new_time = time.time() + 7200
        assert old_tiger.scripts.update_scheduled_time(
            scheduled_zset_key=old_tiger._key(SCHEDULED, QUEUE),
            task_data_key=old_tiger._key("task", task.id),
            score=new_time,
            member=task.id,
        )

        committed, cscore, cpayload, execs, exec_count, _ = migrator._commit(
            QUEUE, task.id, nid, mode
        )
        assert committed
        assert cscore == new_time
        migrator._install(
            QUEUE,
            task.id,
            cpayload,
            cscore,
            execs,
            exec_count,
            first_plan=(mode, nid),
        )
        assert scheduled_score(new_tiger, QUEUE, task.id) == new_time

    def test_reschedule_after_claim_returns_already_claimed(self, old_tiger, router):
        task = old_tiger.delay(
            record_execution, args=["rs4"], queue=QUEUE, when=future()
        )
        # Promote to QUEUED (claimed by a worker).
        old_tiger.scripts.zpoppush(
            old_tiger._key(SCHEDULED, QUEUE),
            old_tiger._key(QUEUED, QUEUE),
            1,
            None,
            time.time(),
            if_exists=("noupdate",),
            on_success=(
                "update_sets",
                QUEUE,
                old_tiger._key(SCHEDULED),
                old_tiger._key(QUEUED),
            ),
        )
        result = router.reschedule(QUEUE, task.id, time.time() + 3600)
        assert result.status == ALREADY_CLAIMED
        assert result.ok is False

        # Move to ACTIVE (worker is running it): still ALREADY_CLAIMED.
        old_tiger.scripts.zpoppush(
            old_tiger._key(QUEUED, QUEUE),
            old_tiger._key(ACTIVE, QUEUE),
            1,
            None,
            time.time(),
            on_success=(
                "update_sets",
                QUEUE,
                old_tiger._key(QUEUED),
                old_tiger._key(ACTIVE),
            ),
        )
        result = router.reschedule(QUEUE, task.id, time.time() + 3600)
        assert result.status == ALREADY_CLAIMED

    def test_reschedule_unknown_task(self, router):
        result = router.reschedule(QUEUE, "no-such-task", time.time() + 60)
        assert result.status == NOT_FOUND


class TestCancel:
    def test_cancel_on_old_before_migration(self, old_tiger, new_tiger, router):
        task = old_tiger.delay(
            record_execution, args=["cx"], queue=QUEUE, when=future()
        )
        result = router.cancel(QUEUE, task.id)
        assert result.status == CANCELLED
        assert result.side == "old"

        time.sleep(DELAY)
        run_worker(old_tiger)
        run_worker(new_tiger)
        assert records(old_tiger) == []

        # Cancelling again reports NOT_FOUND.
        assert router.cancel(QUEUE, task.id).status == NOT_FOUND

    def test_cancel_on_new_after_migration(
        self, old_tiger, new_tiger, migrator, router
    ):
        task = old_tiger.delay(
            record_execution, args=["cx2"], queue=QUEUE, when=future()
        )
        migrator.migrate_queue(QUEUE)

        result = router.cancel(QUEUE, task.id)
        assert result.status == CANCELLED
        assert result.side == "new"
        assert scheduled_score(new_tiger, QUEUE, task.id) is None
        assert new_tiger.connection.get(new_tiger._key("task", task.id)) is None
        # The directory entry is removed as well.
        assert new_tiger.connection.hget(migrator._dir_key(QUEUE), task.id) is None

        time.sleep(DELAY)
        run_worker(new_tiger)
        assert records(old_tiger) == []

    def test_cancel_while_migration_in_flight(
        self, old_tiger, new_tiger, migrator, router
    ):
        task = old_tiger.delay(
            record_execution, args=["cx3"], queue=QUEUE, when=future()
        )
        payload = old_tiger.connection.get(old_tiger._key("task", task.id))
        score = scheduled_score(old_tiger, QUEUE, task.id)
        mode, nid, _rewritten, expected = migrator._plan(QUEUE, task.id, payload)
        assert migrator._prepare(QUEUE, task.id, nid, score, mode, expected) == "ok"
        committed = migrator._commit(QUEUE, task.id, nid, mode)[0]
        assert committed
        # The task is now committed on the old side but not yet activated on
        # the new side (in flight).

        result = router.cancel(QUEUE, task.id)
        assert result.status == CANCELLED

        time.sleep(DELAY)
        run_worker(new_tiger)
        run_worker(old_tiger)
        assert records(old_tiger) == []

    def test_cancel_after_claim_returns_already_claimed(self, old_tiger, router):
        task = old_tiger.delay(
            record_execution, args=["cx4"], queue=QUEUE, when=future()
        )
        old_tiger.scripts.zpoppush(
            old_tiger._key(SCHEDULED, QUEUE),
            old_tiger._key(QUEUED, QUEUE),
            1,
            None,
            time.time(),
            if_exists=("noupdate",),
            on_success=(
                "update_sets",
                QUEUE,
                old_tiger._key(SCHEDULED),
                old_tiger._key(QUEUED),
            ),
        )
        result = router.cancel(QUEUE, task.id)
        assert result.status == ALREADY_CLAIMED


class TestIdCollision:
    def test_same_id_different_task_stays_independent(
        self, old_tiger, new_tiger, migrator, router
    ):
        """The new Redis already has another business's task with the same
        queue name and the same task id. Both reservations keep their own
        payload and execution time."""
        ours = old_tiger.delay(
            record_execution, args=["ours"], queue=QUEUE, when=future()
        )
        foreign_score = time.time() + 2 * DELAY
        plant_foreign_task(new_tiger, QUEUE, ours.id, foreign_score, ["foreign"])

        stats = migrator.migrate_queue(QUEUE)
        assert stats.migrated == 1

        # Our reservation was remapped; the foreign task is untouched.
        nid = new_tiger.connection.hget(migrator._dir_key(QUEUE), ours.id)
        assert nid is not None
        assert nid != ours.id
        assert nid.startswith(ours.id + "~mig~")
        assert scheduled_score(new_tiger, QUEUE, ours.id) == foreign_score
        foreign_payload = json.loads(
            new_tiger.connection.get(new_tiger._key("task", ours.id))
        )
        assert foreign_payload["args"] == ["foreign"]

        # Our copy kept its payload and confirmed time.
        our_score = scheduled_score(new_tiger, QUEUE, nid)
        assert our_score is not None
        our_payload = json.loads(new_tiger.connection.get(new_tiger._key("task", nid)))
        assert our_payload["id"] == nid
        assert our_payload["args"] == ["ours"]

        # Both execute independently, each with its own parameters and time.
        time.sleep(DELAY)
        run_worker(new_tiger)
        assert records(old_tiger) == ["ours"]
        time.sleep(DELAY)
        run_worker(new_tiger)
        assert records(old_tiger) == ["ours", "foreign"]

    def test_operations_on_remapped_task_do_not_touch_the_other(
        self, old_tiger, new_tiger, migrator, router
    ):
        ours = old_tiger.delay(
            record_execution, args=["ours2"], queue=QUEUE, when=future(3600)
        )
        foreign_score = time.time() + 7200
        plant_foreign_task(new_tiger, QUEUE, ours.id, foreign_score, ["foreign2"])
        migrator.migrate_queue(QUEUE)
        nid = new_tiger.connection.hget(migrator._dir_key(QUEUE), ours.id)

        # Reschedule ours by the original id: only our copy moves.
        new_time = time.time() + 5400
        result = router.reschedule(QUEUE, ours.id, new_time)
        assert result.status == RESCHEDULED
        assert result.effective_id == nid
        assert scheduled_score(new_tiger, QUEUE, nid) == new_time
        assert scheduled_score(new_tiger, QUEUE, ours.id) == foreign_score

        # Cancel ours by the original id: the foreign reservation is intact.
        result = router.cancel(QUEUE, ours.id)
        assert result.status == CANCELLED
        assert scheduled_score(new_tiger, QUEUE, nid) is None
        assert scheduled_score(new_tiger, QUEUE, ours.id) == foreign_score
        foreign_payload = json.loads(
            new_tiger.connection.get(new_tiger._key("task", ours.id))
        )
        assert foreign_payload["args"] == ["foreign2"]

    def test_unique_task_submitted_to_both_sides_merges(
        self, old_tiger, new_tiger, migrator
    ):
        """The same unique reservation submitted to both sides during the
        cutover must still execute exactly once."""
        when_old = future(2 * DELAY)
        when_new = future(3 * DELAY)
        task_old = old_tiger.delay(unique_record, args=["u1"], when=when_old)
        task_new = new_tiger.delay(unique_record, args=["u1"], when=when_new)
        assert task_old.id == task_new.id

        stats = migrator.migrate_queue("default")
        assert stats.migrated == 1
        assert new_tiger.connection.zcard(new_tiger._key(SCHEDULED, "default")) == 1
        assert scheduled_score(new_tiger, "default", task_old.id) is not None

        time.sleep(3.5 * DELAY)
        run_worker(new_tiger, rounds=3)
        run_worker(old_tiger, rounds=3)
        assert records(old_tiger) == ["unique:u1"]


class TestRecovery:
    def test_prepared_but_not_committed_is_rolled_back(
        self, old_tiger, new_tiger, migrator
    ):
        task = old_tiger.delay(
            record_execution, args=["rec1"], queue=QUEUE, when=future()
        )
        payload = old_tiger.connection.get(old_tiger._key("task", task.id))
        score = scheduled_score(old_tiger, QUEUE, task.id)
        mode, nid, _rewritten, expected = migrator._plan(QUEUE, task.id, payload)
        assert migrator._prepare(QUEUE, task.id, nid, score, mode, expected) == "ok"
        # "Crash" before the commit. The task is still scheduled on the old
        # side, so the reconciler leaves the journal entry for the regular
        # migration flow (whose prepare is idempotent).
        stats = migrator.reconcile_pending(QUEUE)
        assert stats.not_found == 0
        assert scheduled_score(old_tiger, QUEUE, task.id) == score

        # A subsequent migration picks it up normally and cleans the journal.
        stats = migrator.migrate_queue(QUEUE)
        assert stats.migrated == 1
        assert scheduled_score(new_tiger, QUEUE, task.id) == score
        assert new_tiger.connection.zcard(migrator._pending_key(QUEUE)) == 0

    def test_prepared_but_task_gone_is_rolled_back(
        self, old_tiger, new_tiger, migrator
    ):
        task = old_tiger.delay(
            record_execution, args=["rec1b"], queue=QUEUE, when=future()
        )
        payload = old_tiger.connection.get(old_tiger._key("task", task.id))
        score = scheduled_score(old_tiger, QUEUE, task.id)
        mode, nid, _rewritten, expected = migrator._plan(QUEUE, task.id, payload)
        assert migrator._prepare(QUEUE, task.id, nid, score, mode, expected) == "ok"
        # "Crash" before the commit, and the reservation is cancelled on the
        # old side in the meantime.
        from tasktiger import Task
        from tasktiger._internal import SCHEDULED as _SCHEDULED

        Task.from_id(old_tiger, QUEUE, _SCHEDULED, task.id).cancel()

        stats = migrator.reconcile_pending(QUEUE)
        assert stats.not_found == 1
        # Journal cleaned, nothing installed on the new side.
        assert new_tiger.connection.zcard(migrator._pending_key(QUEUE)) == 0
        assert scheduled_score(new_tiger, QUEUE, task.id) is None

    def test_committed_but_not_activated_is_finished(
        self, old_tiger, new_tiger, migrator
    ):
        task = old_tiger.delay(
            record_execution, args=["rec2"], queue=QUEUE, when=future()
        )
        payload = old_tiger.connection.get(old_tiger._key("task", task.id))
        score = scheduled_score(old_tiger, QUEUE, task.id)
        mode, nid, _rewritten, expected = migrator._plan(QUEUE, task.id, payload)
        assert migrator._prepare(QUEUE, task.id, nid, score, mode, expected) == "ok"
        committed, cscore, _, _, _, _ = migrator._commit(QUEUE, task.id, nid, mode)
        assert committed
        # "Crash" before the activate.

        stats = migrator.reconcile_pending(QUEUE)
        assert stats.migrated == 1
        assert scheduled_score(new_tiger, QUEUE, task.id) == cscore
        assert json.loads(new_tiger.connection.get(new_tiger._key("task", task.id)))[
            "args"
        ] == ["rec2"]

        time.sleep(DELAY)
        run_worker(new_tiger)
        assert records(old_tiger) == ["rec2"]


class TestFinalizeAndStatus:
    def test_follow_mode_and_finalize(self, old_tiger, new_tiger, migrator):
        old_tiger.delay(record_execution, args=["f1"], queue=QUEUE, when=future())

        def keep_submitting():
            # Submitters that have not been reconfigured yet keep writing to
            # the old Redis for a while.
            for i in range(3):
                time.sleep(0.1)
                old_tiger.delay(
                    record_execution,
                    args=["f-late-%d" % i],
                    queue=QUEUE,
                    when=future(),
                )

        submitter = threading.Thread(target=keep_submitting)
        submitter.start()
        stats = migrator.migrate_queue(
            QUEUE, follow=True, idle_rounds=4, idle_sleep=0.1
        )
        submitter.join()
        assert stats.failed == []
        assert stats.migrated == 4

        assert migrator.finalize_queue(QUEUE) is True
        report = migrator.status()
        assert report["all_scheduled_drained"] is True
        assert report["all_fully_drained"] is True
        assert report["all_sealed"] is True
        assert report["old_redis_decommissionable"] is True

    def test_status_reports_remaining_work(self, old_tiger, new_tiger, migrator):
        old_tiger.delay(record_execution, args=["s1"], queue=QUEUE, when=future())
        old_tiger.delay(record_execution, args=["s2"], queue=QUEUE, when=future())

        report = migrator.status()
        assert report["all_scheduled_drained"] is False
        assert report["old_redis_decommissionable"] is False
        (queue_report,) = report["queues"]
        assert queue_report["queue"] == QUEUE
        assert queue_report["old_scheduled"] == 2
        assert queue_report["latest_old_scheduled"] is not None

        migrator.migrate_queue(QUEUE)
        # Work left in the old QUEUED state blocks full decommissioning.
        old_tiger.delay(record_execution, args=["s3"], queue=QUEUE)
        report = migrator.status()
        assert report["all_scheduled_drained"] is True
        assert report["all_fully_drained"] is False
        assert report["old_redis_decommissionable"] is False

        assert migrator.finalize_queue(QUEUE) is True
        run_worker(old_tiger)
        report = migrator.status()
        assert report["all_fully_drained"] is True
        assert report["old_redis_decommissionable"] is True

    def test_finalize_fails_while_scheduled_work_remains(self, old_tiger, migrator):
        old_tiger.delay(record_execution, args=["s4"], queue=QUEUE, when=future())
        assert migrator.finalize_queue(QUEUE) is False


class TestRouterAfterDecommission:
    def test_router_works_without_old_redis(self, old_tiger, new_tiger, migrator):
        task = old_tiger.delay(
            record_execution, args=["post"], queue=QUEUE, when=future(3600)
        )
        migrator.migrate_queue(QUEUE)
        migrator.finalize_queue(QUEUE)

        # Old Redis is gone.
        old_tiger.connection.close()
        old_tiger.connection.connection_pool.disconnect()

        router = ReservationRouter(None, new_tiger, old_required=False)
        view = router.get(QUEUE, task.id)
        assert view is not None
        assert view.state == "scheduled"
        assert view.side == "new"

        new_time = time.time() + 7200
        result = router.reschedule(QUEUE, task.id, new_time)
        assert result.status == RESCHEDULED
        assert scheduled_score(new_tiger, QUEUE, task.id) == new_time

        result = router.cancel(QUEUE, task.id)
        assert result.status == CANCELLED
        assert router.get(QUEUE, task.id) is None


class TestGet:
    def test_get_by_original_id_anywhere(self, old_tiger, new_tiger, migrator, router):
        task = old_tiger.delay(
            record_execution, args=["g1"], queue=QUEUE, when=future(3600)
        )
        # On the old side.
        view = router.get(QUEUE, task.id)
        assert view is not None
        assert view.side == "old"
        assert view.state == "scheduled"
        assert view.data["args"] == ["g1"]

        # On the new side after the migration, still by the original id.
        migrator.migrate_queue(QUEUE)
        view = router.get(QUEUE, task.id)
        assert view is not None
        assert view.side == "new"
        assert view.effective_id == task.id
        assert view.data["args"] == ["g1"]

        assert router.get(QUEUE, "no-such-task") is None


class TestHelpers:
    def test_payload_identity_ignores_bookkeeping(self):
        p1 = json.dumps({"id": "a", "func": "m:f", "args": [1], "scheduled_at": 1.0})
        p2 = json.dumps({"id": "b", "func": "m:f", "args": [1], "scheduled_at": 2.0})
        p3 = json.dumps({"id": "b", "func": "m:f", "args": [2]})
        assert payload_identity(p1) == payload_identity(p2)
        assert payload_identity(p1) != payload_identity(p3)
        assert payload_identity("not json") is None

    def test_rewrite_payload_id(self):
        payload = json.dumps(
            {"id": "a", "func": "m:f", "args": [b"\x00".decode("latin1")]}
        )
        rewritten = json.loads(rewrite_payload_id(payload, "b"))
        assert rewritten["id"] == "b"
        assert rewrite_payload_id("garbage", "b") == "garbage"

    def test_remap_id_is_deterministic(self):
        payload = json.dumps({"id": "a", "func": "m:f", "args": [1]})
        assert remap_id("a", payload) == remap_id("a", payload)
        assert remap_id("a", payload) != remap_id(
            "a", json.dumps({"id": "a", "func": "m:f", "args": [2]})
        )
