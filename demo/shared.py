"""
Shared definitions for the two-container capacity-pool demo.

This module is importable by both the registration container and the worker
(inspection) containers, so it lives outside either container's directory.
"""

import os

import redis
from tasktiger import TaskTiger
from tasktiger.capacity import CapacityPool

# A third, independent Redis that only holds the global quota bookkeeping.
COORDINATOR_URL = os.environ.get("CAPACITY_COORDINATOR_URL", "redis://localhost:6381")

# The two independent backends. Each stores and executes its own TaskTiger
# tasks; neither can see the other's queue.
BACKENDS = {
    "redis-a": {
        "url": os.environ.get("BACKEND_A_URL", "redis://localhost:6379"),
        "queue": "inspection",
    },
    "redis-b": {
        "url": os.environ.get("BACKEND_B_URL", "redis://localhost:6380"),
        "queue": "inspection",
    },
}


def make_coordinator_pool() -> CapacityPool:
    return CapacityPool(
        redis.Redis.from_url(COORDINATOR_URL, decode_responses=True)
    )


def make_tiger(backend_id: str) -> TaskTiger:
    return TaskTiger(
        redis.Redis.from_url(BACKENDS[backend_id]["url"], decode_responses=True),
        config={"ALWAYS_EAGER": False},
    )


def make_tigers():
    return {backend_id: make_tiger(backend_id) for backend_id in BACKENDS}


def inspection_task(batch_id: str) -> str:
    """Pretend to run a material inspection."""
    return f"inspected {batch_id}"


# Existing unique semantics: re-registering the same material batch while it
# is still in flight must not create a second task or consume another slot.
inspection_task._task_unique = True
