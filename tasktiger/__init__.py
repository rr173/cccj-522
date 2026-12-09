from .exceptions import (
    JobTimeoutException,
    QueueFullException,
    RetryException,
    StopRetry,
    TaskDecodeError,
    TaskImportError,
    TaskNotFound,
)
from .retry import exponential, fixed, linear
from .schedule import cron_expr, periodic
from .task import Task
from .tasktiger import TaskTiger, run_worker
from .work_order import (
    CONFLICT,
    DUPLICATE,
    ACCEPTED,
    RECORD_ERROR,
    STREAM_ERROR,
    WorkOrderAcceptance,
    WorkOrderIntake,
    WorkOrderResult,
    accept_work_order,
    accept_work_orders,
)
from .worker import Worker

__version__ = "0.27.0"
__all__ = [
    "TaskTiger",
    "Worker",
    "Task",
    # Whole gzip JSON Lines work-order intake
    "accept_work_order",
    "accept_work_orders",
    "WorkOrderAcceptance",
    "WorkOrderIntake",
    "WorkOrderResult",
    "ACCEPTED",
    "DUPLICATE",
    "CONFLICT",
    "STREAM_ERROR",
    "RECORD_ERROR",
    # Exceptions
    "JobTimeoutException",
    "RetryException",
    "StopRetry",
    "TaskImportError",
    "TaskNotFound",
    "TaskDecodeError",
    "QueueFullException",
    # Retry methods
    "fixed",
    "linear",
    "exponential",
    # Schedules
    "periodic",
    "cron_expr",
]


if __name__ == "__main__":
    run_worker()
