"""
Worker integration for the capacity pool.

:class:`CapacityWorker` is a thin :class:`~tasktiger.Worker` subclass. The
task execution machinery (forking, heartbeats, retries, timeouts, state
transitions) is inherited unchanged; the only addition is that, after the
parent worker finished processing a task and moved it to its next state, the
worker releases the line's slot when the task reached a terminal state
(success, or failure with no further retry).

Workers that are not upgraded keep running exactly as before — the
reconciler reclaims their slots instead.
"""

import logging
from typing import TYPE_CHECKING, Any

from tasktiger._internal import ERROR
from tasktiger.worker import Worker

if TYPE_CHECKING:
    from tasktiger.task import Task

    from .pool import CapacityPool

_log = logging.getLogger("tasktiger.capacity.worker")


class CapacityWorker(Worker):
    """Worker that releases capacity slots when tasks terminate."""

    def __init__(
        self, tiger: Any, capacity_pool: "CapacityPool", *args: Any, **kwargs: Any
    ) -> None:
        super().__init__(tiger, *args, **kwargs)
        self.capacity_pool = capacity_pool

    @staticmethod
    def _is_terminal(queue: str, task: "Task", success: bool) -> bool:
        """
        A task is terminal when it will not occupy a slot anymore:

        * success: the task was removed from the ACTIVE queue;
        * failure without retry: the task was moved to the ERROR queue, or
          removed outright when the task opted out of error logging.

        A failure that gets retried moves the task to the SCHEDULED queue and
        keeps occupying its slot, as required.
        """
        if success:
            return True
        # ERROR means a permanent failure; None means the task was removed
        # from the ACTIVE queue without a next state (also permanent).
        return getattr(task, "_state", None) in (ERROR, None)

    def _finish_task_processing(
        self, queue: str, task: "Task", success: bool, start_time: float
    ) -> None:
        # Let TaskTiger perform its regular state transitions first.
        super()._finish_task_processing(queue, task, success, start_time)

        if not self._is_terminal(queue, task, success):
            return

        try:
            self.capacity_pool.release_by_task_id(task.id)
        except Exception:
            # Never break task processing because of a coordinator hiccup.
            # The reconciler will reclaim the slot.
            _log.exception(
                "failed to release capacity slot, relying on reconciler",
                extra={"task_id": task.id},
            )
