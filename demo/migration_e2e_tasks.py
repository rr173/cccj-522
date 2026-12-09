"""Task definitions for the migration e2e demo (importable by workers)."""

import json
import os
import time

import redis

RECORD_KEY = "migration_e2e_records"
RECORD_URL = os.environ.get("OLD_REDIS_URL", "redis://localhost:6379/13")


def release_inventory(sku):
    """The reservation task: releases stock for a SKU."""
    with redis.Redis.from_url(RECORD_URL, decode_responses=True) as conn:
        conn.rpush(RECORD_KEY, json.dumps({"sku": sku, "executed_at": time.time()}))


def foreign_task(marker):
    """The other business's task, already living in the new Redis."""
    with redis.Redis.from_url(RECORD_URL, decode_responses=True) as conn:
        conn.rpush(RECORD_KEY, json.dumps({"sku": marker, "executed_at": time.time()}))
