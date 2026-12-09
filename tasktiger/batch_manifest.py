"""Batch manifest intake aliases for the whole work-order entry point."""

from .work_order import (
    CONFLICT,
    DUPLICATE,
    ACCEPTED,
    RECORD_ERROR,
    STREAM_ERROR,
    WorkOrderResult,
    accept_batch_manifest,
    accept_manifest,
    accept_work_order,
)

__all__ = [
    "ACCEPTED",
    "CONFLICT",
    "DUPLICATE",
    "RECORD_ERROR",
    "STREAM_ERROR",
    "WorkOrderResult",
    "accept_batch_manifest",
    "accept_manifest",
    "accept_work_order",
]
