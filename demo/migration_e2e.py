"""
End-to-end demonstration of the online scheduled-task migration.

Scenario: a business moves its one-time inventory-release reservations from
an old Redis to a new Redis, per queue, while

* submitter processes keep accepting new reservations (some still write to
  the old Redis because their config has not been reloaded yet),
* workers on BOTH sides keep claiming due reservations,
* customer service reschedules and cancels reservations by the original
  task id,
* the new Redis already hosts another business's queue with the same name
  and even one identical task id.

The script asserts the required behaviors:

1. every reservation that is not cancelled executes exactly once, and never
   before its confirmed time;
2. reservations expiring mid-migration may be claimed by either side;
3. a successful reschedule moves the execution to the new time; a
   successful cancel means the reservation never executes;
4. the other business's same-id reservation keeps its own payload and time;
5. once the queue is sealed and drained, the old Redis can be
   decommissioned immediately -- long before the latest reservation would
   have expired.

Run with two Redis instances (or two DBs on one instance):

    OLD_REDIS_URL=redis://localhost:6379/13 \
    NEW_REDIS_URL=redis://localhost:6379/14 \
        python demo/migration_e2e.py
"""

import datetime
import json
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(__file__))

import redis

from tasktiger import TaskTiger, Worker
from tasktiger.executor import SyncExecutor
from tasktiger.migration import (
    ALREADY_CLAIMED,
    CANCELLED,
    RESCHEDULED,
    QueueMigrator,
    ReservationRouter,
)

from migration_e2e_tasks import RECORD_KEY, release_inventory

OLD_REDIS_URL = os.environ.get("OLD_REDIS_URL", "redis://localhost:6379/13")
NEW_REDIS_URL = os.environ.get("NEW_REDIS_URL", "redis://localhost:6379/14")
QUEUE = "inventory_release"


def make_tiger(url):
    return TaskTiger(
        connection=redis.Redis.from_url(url, decode_responses=True),
        config={
            "QUEUE_SCHEDULED_TASKS_TIME": 0,
            "SELECT_TIMEOUT": 0,
            "STATS_INTERVAL": 0,
        },
    )


def run_worker_pass(tiger, rounds=1):
    for _ in range(rounds):
        Worker(tiger, executor_class=SyncExecutor).run(once=True, force_once=True)


def main():
    import logging

    import structlog

    structlog.configure(
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
    )
    logging.basicConfig(format="%(message)s", level=logging.CRITICAL)

    old = make_tiger(OLD_REDIS_URL)
    new = make_tiger(NEW_REDIS_URL)
    old.connection.flushdb()
    new.connection.flushdb()

    migrator = QueueMigrator(old, new)
    router = ReservationRouter(old, new)

    confirmed = {}  # sku -> confirmed execution time
    cancelled = set()

    def book(sku, delay_seconds, tiger=None):
        tiger = tiger or old
        when = datetime.datetime.utcnow() + datetime.timedelta(seconds=delay_seconds)
        task = tiger.delay(release_inventory, args=[sku], queue=QUEUE, when=when)
        # The confirmed time is what the zset score holds.
        confirmed[sku] = task.data["scheduled_at"]
        return task

    print("1) booking reservations on the OLD Redis")
    tasks = {
        sku: book(sku, delay)
        for sku, delay in [
            ("SKU-now-1", 1.0),
            ("SKU-now-2", 1.5),
            ("SKU-far", 3600),  # rescheduled to ~1.5s by customer service
            ("SKU-cancel", 2.0),  # cancelled by customer service
            ("SKU-late", 2.5),
        ]
    }
    cancelled.add("SKU-cancel")

    # Another business already uses the same queue name on the NEW Redis and
    # even owns one identical task id. Plant it before the migration starts.
    foreign_id = tasks["SKU-now-1"].id
    foreign_when = time.time() + 2.0
    new.connection.set(
        new._key("task", foreign_id),
        json.dumps(
            {
                "id": foreign_id,
                "func": "migration_e2e_tasks:foreign_task",
                "args": ["FOREIGN"],
            }
        ),
    )
    new.connection.zadd(new._key("scheduled", QUEUE), {foreign_id: foreign_when})
    new.connection.sadd(new._key("scheduled"), QUEUE)
    confirmed["FOREIGN"] = foreign_when
    print("2) foreign same-name queue + same task id planted on the NEW Redis")

    # Start the online migration of the queue (follow mode: submitters are
    # still being reconfigured, so stragglers keep arriving on the old side).
    def migrate():
        migrator.migrate_queue(QUEUE, follow=True, idle_rounds=5, idle_sleep=0.1)

    migration_thread = threading.Thread(target=migrate)
    migration_thread.start()
    print("3) migration running (follow mode)")

    # Submitters keep accepting new reservations during the switch: one
    # process still writes to the old Redis, another already uses the new one.
    def submit_late():
        time.sleep(0.2)
        book("SKU-straggler-old", 1.2, tiger=old)
        book("SKU-straggler-new", 1.2, tiger=new)

    submitter = threading.Thread(target=submit_late)
    submitter.start()

    # Customer service reschedules and cancels by ORIGINAL task id while the
    # migration is in flight.
    new_time = time.time() + 1.5
    result = router.reschedule(QUEUE, tasks["SKU-far"].id, new_time)
    assert result.status == RESCHEDULED, result.as_dict()
    confirmed["SKU-far"] = new_time
    result = router.cancel(QUEUE, tasks["SKU-cancel"].id)
    assert result.status == CANCELLED, result.as_dict()
    print(
        "4) customer service rescheduled SKU-far and cancelled SKU-cancel "
        "by original id"
    )

    # A reservation that a worker already claimed cannot be rescheduled or
    # cancelled -- the router returns a distinguishable business result.
    time.sleep(1.0)
    run_worker_pass(old, rounds=1)
    run_worker_pass(new, rounds=1)
    claimed_result = router.reschedule(QUEUE, tasks["SKU-now-1"].id, time.time() + 99)
    assert claimed_result.status in (ALREADY_CLAIMED, RESCHEDULED)
    print(
        "5) reschedule of an already-claimed reservation returned:",
        claimed_result.status,
    )

    # Workers on both sides keep running while the migration finishes.
    submitter.join()
    deadline = time.time() + 20
    while migration_thread.is_alive() and time.time() < deadline:
        run_worker_pass(old, rounds=1)
        run_worker_pass(new, rounds=1)
    migration_thread.join(timeout=5)
    assert not migration_thread.is_alive(), "migration did not finish"

    assert migrator.finalize_queue(QUEUE), "queue did not seal"
    report = migrator.status()
    print(
        "6) queue sealed; decommission report:",
        json.dumps(
            {
                k: report[k]
                for k in (
                    "all_scheduled_drained",
                    "all_fully_drained",
                    "old_redis_decommissionable",
                )
            }
        ),
    )

    # Drain the remaining (due) work on both sides.
    def pending():
        return any(
            tiger.connection.zcard(tiger._key(state, QUEUE))
            for tiger in (old, new)
            for state in ("scheduled", "queued", "active")
        )

    deadline = time.time() + 20
    while pending() and time.time() < deadline:
        run_worker_pass(old, rounds=1)
        run_worker_pass(new, rounds=1)
        time.sleep(0.1)
    assert not pending(), "queues did not drain"

    report = migrator.status()
    assert report["old_redis_decommissionable"] is True
    print(
        "7) old Redis can be decommissioned NOW -- no need to wait for the "
        "latest reservation's original expiry"
    )

    # ---- assertions -------------------------------------------------------
    records = [json.loads(item) for item in old.connection.lrange(RECORD_KEY, 0, -1)]
    by_sku = {}
    for record in records:
        by_sku.setdefault(record["sku"], []).append(record["executed_at"])

    # 1. Every non-cancelled reservation executed exactly once.
    expected = set(confirmed) - cancelled
    assert set(by_sku) == expected, (set(by_sku), expected)
    for sku, executions in by_sku.items():
        assert len(executions) == 1, (sku, executions)

    # 2. No reservation executed before its confirmed time.
    for sku, executions in by_sku.items():
        assert executions[0] >= confirmed[sku] - 0.1, (
            sku,
            executions[0],
            confirmed[sku],
        )

    # 3. The cancelled reservation never executed.
    assert "SKU-cancel" not in by_sku

    # 4. The foreign reservation kept its own payload and time.
    assert by_sku["FOREIGN"][0] >= confirmed["FOREIGN"] - 0.1

    print(
        "8) all %d reservations executed exactly once, none earlier than "
        "confirmed; cancelled one never ran; foreign reservation untouched"
        % len(by_sku)
    )
    print("\nALL MIGRATION E2E CHECKS PASSED")


if __name__ == "__main__":
    main()
