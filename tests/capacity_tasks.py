"""Task functions used by the capacity pool tests."""

from tasktiger import RetryException
from tasktiger.retry import fixed


def inspection_task(batch_id=None):
    """Stand-in for a material inspection."""


# Raising RetryException picks up the TaskTiger DEFAULT_RETRY_METHOD, matching
# the existing TaskTiger retry semantics (see tests/tasks.py::retry_task).
def retry_task(batch_id=None):
    raise RetryException()


# A regular exception with an explicit retry method: after the retries are
# exhausted TaskTiger moves the task to the ERROR queue (terminal, no further
# automatic retry), which is the "terminated" state the slot must survive
# until reconciliation.
def failing_retry_task(batch_id=None):
    raise RuntimeError("inspection equipment failure")


failing_retry_task._task_retry = True
failing_retry_task._task_retry_method = fixed(0.05, 2)


# No retry configured at all: a failure goes straight to the ERROR queue and
# is terminal.
def permanent_failure_task(batch_id=None):
    raise RuntimeError("permanent inspection failure")


# RetryException with log_error=False is removed from the queues once retries
# are exhausted (no ERROR entry), mirroring tests/tasks.py::retry_task_2.
def silent_failure_task(batch_id=None):
    raise RetryException(log_error=False)


silent_failure_task._task_retry_method = fixed(0.05, 1)


def unique_inspection_task(batch_id=None):
    pass


unique_inspection_task._task_unique = True


def unique_key_inspection_task(batch_id=None, lab=None):
    pass


unique_key_inspection_task._task_unique = True
unique_key_inspection_task._task_unique_key = ["batch_id"]
