"""Plural module-name alias for :mod:`tasktiger.work_order`."""

from .work_order import (
    ACCEPTED,
    CONFLICT,
    DUPLICATE,
    RECORD_ERROR,
    STREAM_ERROR,
    WorkOrderAcceptance,
    WorkOrderIntake,
    WorkOrderResult,
    accept_batch_manifest,
    accept_manifest,
    accept_work_order,
    accept_work_order_manifest,
    ingest_work_order,
    register_work_order,
    submit_manifest,
    submit_work_order,
)

accept_work_orders = accept_work_order

__all__ = [
    "ACCEPTED",
    "CONFLICT",
    "DUPLICATE",
    "RECORD_ERROR",
    "STREAM_ERROR",
    "WorkOrderAcceptance",
    "WorkOrderIntake",
    "WorkOrderResult",
    "accept_batch_manifest",
    "accept_manifest",
    "accept_work_order",
    "accept_work_orders",
    "accept_work_order_manifest",
    "ingest_work_order",
    "register_work_order",
    "submit_manifest",
    "submit_work_order",
]
