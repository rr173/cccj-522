"""Batch/manifest intake aliases.

This module is separate from TaskTiger's batch-task execution concept; it
exposes the whole gzip JSON Lines work-order acceptance entry point.
"""

from .work_order import accept_batch_manifest, accept_work_order

accept_batch = accept_work_order
accept_manifest = accept_work_order

__all__ = [
    "accept_batch",
    "accept_batch_manifest",
    "accept_manifest",
    "accept_work_order",
]
