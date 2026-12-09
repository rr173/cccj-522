"""
End-to-end demonstration across two independent Redis backends.

The script drives the real registration service and real TaskTiger workers
(separate processes, separate Redis) and asserts every behavior requested for
the inspection-line quota feature. Run it with the three Redis instances up.
"""

import multiprocessing as mp
import os
import sys
import time

sys.path.insert(0, os.path.dirname(__file__))

import redis
from tasktiger import Worker
from tasktiger.capacity import (
    ACCEPTED,
    DUPLICATE,
    REJECTED,
    CapacityPool,
    CapacityWorker,
    Reconciler,
)

from shared import (
    BACKENDS,
    COORDINATOR_URL,
    inspection_task,
    make_coordinator_pool,
    make_tiger,
    make_tigers,
)


def _flush_all():
    redis.Redis.from_url(COORDINATOR_URL, decode_responses=True).flushdb()
    for cfg in BACKENDS.values():
        redis.Redis.from_url(cfg["url"], decode_responses=True).flushdb()


def _run_worker_once(backend_id: str, capacity_aware: bool = True):
    """One worker pass in an isolated process, like a separate container."""
    import logging
    import structlog

    structlog.configure(
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
    )
    logging.basicConfig(format="%(message)s")
    tiger = make_tiger(backend_id)
    if capacity_aware:
        CapacityWorker(tiger, make_coordinator_pool()).run(
            once=True, force_once=True
        )
    else:
        Worker(tiger).run(once=True, force_once=True)


def _spawn_worker(backend_id):
    proc = mp.Process(target=_run_worker_once, args=(backend_id,))
    proc.start()
    proc.join(timeout=30)
    assert proc.exitcode == 0, f"worker on {backend_id} failed"


def main():
    _flush_all()
    pool = make_coordinator_pool()

    # --- Operations: register two backends and a 40-batch line quota. -----
    for backend_id, cfg in BACKENDS.items():
        pool.backends.register(backend_id, cfg["url"], cfg["queue"])
    pool.set_quota("line-a", 40)
    print("1) quota configured:", pool.capacity("line-a"))

    # --- Old backend keeps draining while new registrations arrive. --------
    tigers = make_tigers()

    def register(line_id, batch_id):
        return pool.register(
            line_id,
            inspection_task,
            kwargs={"batch_id": batch_id},
            unique=True,
            tiger_by_backend=tigers,
        )

    first = register("line-a", "BATCH-0001")
    assert first.status == ACCEPTED
    print("2) first batch accepted on", first.backend_id)

    # Pull the first batch off with a worker on its own backend, while more
    # batches keep being registered (on either backend).
    _spawn_worker(first.backend_id)
    assert pool.capacity("line-a").used == 0, "capacity worker must release slot"
    print("3) old worker finished BATCH-0001 and released its slot")

    more = [register("line-a", f"BATCH-{i:04d}") for i in range(2, 7)]
    assert all(r.status == ACCEPTED for r in more)
    backends_used = {r.backend_id for r in more}
    print("4) five more batches spread across backends:", sorted(backends_used))
    assert backends_used <= set(BACKENDS)

    # --- Duplicate registration: existing unique meaning, no extra slot. ---
    used_before = pool.capacity("line-a").used
    dup = register("line-a", "BATCH-0002")
    assert dup.status == DUPLICATE and dup.task_id == more[0].task_id
    assert pool.capacity("line-a").used == used_before
    print("5) duplicate BATCH-0002 returned DUPLICATE, slot count unchanged")

    # --- Lower the quota to current usage: new batches rejected. -----------
    pool.set_quota("line-a", pool.capacity("line-a").used)
    blocked = register("line-a", "BATCH-BLOCKED")
    assert blocked.status == REJECTED
    assert pool.capacity("line-a").remaining == 0
    print("6) quota lowered, new batch rejected, remaining =", 0)

    # Releasing one slot makes room again.
    slot = pool.list_slots("line-a")[0]
    pool._release_task_id(slot["task_id"], "line-a")
    assert register("line-a", "BATCH-BLOCKED").status == ACCEPTED
    print("7) after a slot was released, BATCH-BLOCKED accepted")

    # --- Workers on both backends process their own tasks. -----------------
    pool.set_quota("line-a", 40)
    for backend_id, cfg in BACKENDS.items():
        conn = redis.Redis.from_url(cfg["url"], decode_responses=True)
        # Keep running worker passes until this backend's queue is drained.
        for _ in range(10):
            if conn.zcard("t:queued:inspection") == 0:
                break
            _spawn_worker(backend_id)
    print("8) workers on both backends drained their queues")
    for backend_id, cfg in BACKENDS.items():
        conn = redis.Redis.from_url(cfg["url"], decode_responses=True)
        assert conn.zcard("t:queued:inspection") == 0
    # Capacity-aware workers released everything they finished.
    assert pool.capacity("line-a").used == 0

    # --- Same-named foreign line / identifiers must not affect stats. ------
    coord = redis.Redis.from_url(COORDINATOR_URL, decode_responses=True)
    foreign = CapacityPool(coord, key_prefix="other-lab-tcap")
    foreign.set_quota("line-a", 2)
    fkeys = foreign._line_keys("line-a")
    coord.zadd(fkeys["slots"], {"foreign-id": 1.0})
    assert pool.capacity("line-a").used == 0
    print("9) foreign same-named line ignored; our used count stays 0")

    # --- Race for the last slot: exactly one winner. -----------------------
    pool.set_quota("line-a", 1)
    import threading

    barrier = threading.Barrier(6)
    outcomes = []
    lock = threading.Lock()

    def race(i):
        barrier.wait()
        r = pool.register(
            "line-a",
            inspection_task,
            kwargs={"batch_id": f"RACE-{i}"},
            unique=False,
            tiger_by_backend=tigers,
        )
        with lock:
            outcomes.append(r.status)

    threads = [threading.Thread(target=race, args=(i,)) for i in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert outcomes.count(ACCEPTED) == 1 and outcomes.count(REJECTED) == 5
    print("10) six registrars raced for one slot: 1 accepted, 5 rejected")

    # --- Backend removal: no quota stranded forever. -----------------------
    winner_backend = pool.list_slots("line-a")[0]["backend"]
    # Add some extra slots on both backends first.
    pool.set_quota("line-a", 10)
    for i in range(4):
        register("line-a", f"RM-{i}")
    pool.backends.remove(winner_backend)
    report = Reconciler(pool, grace_period=0.0).reconcile()
    assert report.released, "removed backend slots must be reclaimed"
    stranded = [
        s for s in pool.list_slots("line-a") if s["backend"] == winner_backend
    ]
    assert not stranded
    print(
        f"11) backend {winner_backend} removed; reconciler released",
        len(report.released),
        "slot(s), none stranded",
    )

    print("\nALL END-TO-END CHECKS PASSED")


if __name__ == "__main__":
    main()
