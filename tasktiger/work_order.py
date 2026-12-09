"""
Whole-work-order intake for gzip-compressed JSON Lines manifests.

A work order is a gzip stream containing UTF-8 JSON Lines. Every non-empty
record is an object with ``args`` (a JSON array) and ``kwargs`` (a JSON
object). The whole stream is decoded and validated before any TaskTiger task
is created, so a corrupt header, truncation, bad gzip checksum or invalid
record can never leave a partially submitted order for workers to claim.

Acceptance and idempotency are handled by one atomic Redis Lua script. The
order record is the registry for the tuple ``(REDIS_PREFIX, order_id,
canonical function, queue, gzip SHA-256)``. Identical retries return the
original receipt; reusing an accepted order id for a different destination or
different bytes is a conflict.
"""

from __future__ import annotations

import hashlib
import gzip
import io
import json
import os
import time
import zlib
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    BinaryIO,
    Callable,
    Dict,
    Iterator,
    List,
    Optional,
    Tuple,
    Union,
    cast,
)

from ._internal import QUEUED, import_attribute, serialize_func_name
from .serialization import TaskDecodeError, decode_from_json, serialize_task
from .task import Task

if TYPE_CHECKING:
    from .tasktiger import TaskTiger

__all__ = [
    "ACCEPTED",
    "DUPLICATE",
    "CONFLICT",
    "STREAM_ERROR",
    "RECORD_ERROR",
    "GZIP_STREAM_ERROR",
    "RECORD_PARSE_ERROR",
    "WorkOrderResult",
    "WorkOrderAcceptance",
    "WorkOrderIntake",
    "accept_work_order",
    "accept_work_orders",
    "submit_work_order",
    "submit_gzip_work_order",
    "receive_work_order",
    "register_work_order",
    "ingest_work_order",
    "accept_manifest",
    "submit_manifest",
    "register_manifest",
    "accept_batch_manifest",
    "accept_work_order_manifest",
    "main",
]

#: A new order was accepted and all row tasks were installed atomically.
ACCEPTED = "accepted"
#: The exact same order, destination and gzip bytes were already accepted.
DUPLICATE = "duplicate"
#: An accepted order id was reused for another manifest or destination.
CONFLICT = "conflict"
#: The compressed byte stream itself could not be decoded/verified.
STREAM_ERROR = "stream_error"
#: The gzip stream decoded, but one JSON Lines record was invalid.
RECORD_ERROR = "record_error"

#: More specific error kinds used by :class:`WorkOrderResult`.
GZIP_STREAM_ERROR = "gzip_stream"
RECORD_PARSE_ERROR = "record"

_BINARY_STREAM_TYPES = (bytes, bytearray, memoryview)


class WorkOrderRecordError(ValueError):
    """Raised while validating one JSON Lines record."""

    def __init__(self, line_number: int, message: str) -> None:
        self.line_number = line_number
        super().__init__(f"line {line_number}: {message}")


@dataclass(frozen=True)
class WorkOrderResult:
    """
    Structured result of a whole-order intake attempt.

    The object also supports mapping access (``result["status"]``) and
    :meth:`as_dict` for JSON-based submitters and CLI clients.
    """

    order_id: str
    status: str
    task_count: int = 0
    func: Optional[str] = None
    queue: Optional[str] = None
    gzip_sha256: Optional[str] = None
    gzip_size: Optional[int] = None
    accepted_at: Optional[float] = None
    error_kind: Optional[str] = None
    error_code: Optional[str] = None
    message: Optional[str] = None
    line_number: Optional[int] = None
    duplicate: bool = False
    existing: Optional[Dict[str, Any]] = None

    @property
    def accepted(self) -> bool:
        """True when the order has a valid receipt (new or replayed)."""
        return self.status in (ACCEPTED, DUPLICATE)

    @property
    def newly_accepted(self) -> bool:
        return self.status == ACCEPTED

    @property
    def ok(self) -> bool:
        return self.accepted

    @property
    def success(self) -> bool:
        return self.accepted

    @property
    def is_duplicate(self) -> bool:
        return self.status == DUPLICATE

    @property
    def duplicate_request(self) -> bool:
        return self.status == DUPLICATE

    @property
    def conflict(self) -> bool:
        return self.status == CONFLICT

    @property
    def is_conflict(self) -> bool:
        return self.status == CONFLICT

    @property
    def existing_task_count(self) -> Optional[int]:
        if not self.existing:
            return None
        return self.existing.get("task_count")

    @property
    def is_stream_error(self) -> bool:
        return self.status == STREAM_ERROR

    @property
    def is_record_error(self) -> bool:
        return self.status == RECORD_ERROR

    @property
    def count(self) -> int:
        return self.task_count

    @property
    def accepted_count(self) -> int:
        return self.task_count

    @property
    def tasks_accepted(self) -> int:
        return self.task_count

    @property
    def receipt(self) -> Optional[Dict[str, Any]]:
        """The original receipt fields for an accepted or replayed order."""
        if not self.accepted:
            return None
        return {
            "order_id": self.order_id,
            "status": self.status,
            "task_count": self.task_count,
            "func": self.func,
            "queue": self.queue,
            "gzip_sha256": self.gzip_sha256,
            "gzip_size": self.gzip_size,
            "accepted_at": self.accepted_at,
        }

    def as_dict(self) -> Dict[str, Any]:
        return {
            "order_id": self.order_id,
            "status": self.status,
            "accepted": self.accepted,
            "newly_accepted": self.newly_accepted,
            "duplicate": self.duplicate or self.status == DUPLICATE,
            "conflict": self.conflict,
            "task_count": self.task_count,
            "count": self.task_count,
            "accepted_count": self.task_count,
            "func": self.func,
            "queue": self.queue,
            "destination": (
                {"func": self.func, "queue": self.queue}
                if self.func is not None and self.queue is not None
                else None
            ),
            "gzip_sha256": self.gzip_sha256,
            "gzip_size": self.gzip_size,
            "accepted_at": self.accepted_at,
            "error_kind": self.error_kind,
            "error_type": self.error_type,
            "error_category": self.error_category,
            "error_code": self.error_code,
            "message": self.message,
            "line_number": self.line_number,
            "existing": self.existing,
            "existing_task_count": self.existing_task_count,
            "receipt": self.receipt,
        }

    def __getitem__(self, key: str) -> Any:
        return self.as_dict()[key]

    def get(self, key: str, default: Any = None) -> Any:
        return self.as_dict().get(key, default)

    def __contains__(self, key: object) -> bool:
        return key in self.as_dict()

    def __iter__(self) -> Iterator[Union[str, int]]:
        # Convenience for callers that think of the receipt as
        # ``(order_id, accepted_task_count)``.
        yield self.order_id
        yield self.task_count

    @property
    def error_type(self) -> Optional[str]:
        """Normalized broad error category for JSON clients."""
        if self.status == STREAM_ERROR:
            return STREAM_ERROR
        if self.status == RECORD_ERROR:
            return RECORD_ERROR
        if self.status == CONFLICT:
            return CONFLICT
        return self.error_kind

    @property
    def error_category(self) -> Optional[str]:
        return self.error_kind


class _HashingBinaryReader:
    """
    Binary reader wrapper that fingerprints exactly the compressed bytes read.

    Gzip's internal padded reader only calls ``read(size)`` on this object, so
    every byte consumed from a non-seekable pipe is included in the digest.
    """

    def __init__(self, stream: BinaryIO) -> None:
        self._stream = stream
        self._sha256 = hashlib.sha256()
        self.bytes_read = 0

    def read(self, size: int = -1) -> bytes:
        if size is None or size < 0:
            data = self._stream.read()
        else:
            data = self._stream.read(size)
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("gzip input stream must yield bytes")
        data = bytes(data)
        if data:
            self._sha256.update(data)
            self.bytes_read += len(data)
        return data

    def readable(self) -> bool:
        return True

    def digest(self) -> str:
        return self._sha256.hexdigest()

    def close(self) -> None:
        # The caller owns the underlying stream (which may be a pipe or a
        # request body); do not close it from the fingerprint wrapper.
        pass


# One atomic script performs the idempotency check and installs every task.
#
# KEYS:
#   1. work-order hash key
#   2. TaskTiger set of queue names (<prefix>:queued)
#   3. queue zset (<prefix>:queued:<queue>)
#   4. activity publish channel (<prefix>:activity)
#
# ARGV:
#   1. task key prefix (<prefix>:task:)
#   2. enqueue score/time
#   3. whether to publish ("1"/"0")
#   4. order id
#   5. canonical function name
#   6. queue name
#   7. gzip SHA-256
#   8. compressed byte count
#   9. acceptance timestamp
#  10. record/task count
#  Then pairs: task id, serialized Task payload.
ACCEPT_WORK_ORDER_LUA = """
local order_key = KEYS[1]

if redis.call('EXISTS', order_key) == 1 then
    local existing_status = redis.call('HGET', order_key, 'status')
    local existing_func = redis.call('HGET', order_key, 'func') or ''
    local existing_queue = redis.call('HGET', order_key, 'queue') or ''
    local existing_digest = redis.call('HGET', order_key, 'gzip_sha256') or ''

    if existing_status == 'accepted'
       and existing_func == ARGV[5]
       and existing_queue == ARGV[6]
       and existing_digest == ARGV[7] then
        return {
            2,
            redis.call('HGET', order_key, 'task_count') or '0',
            redis.call('HGET', order_key, 'accepted_at') or ARGV[9]
        }
    end

    return {
        3,
        redis.call('HGET', order_key, 'order_id') or ARGV[4],
        existing_status or '',
        existing_func,
        existing_queue,
        existing_digest,
        redis.call('HGET', order_key, 'gzip_size') or '0',
        redis.call('HGET', order_key, 'task_count') or '0',
        redis.call('HGET', order_key, 'accepted_at') or ''
    }
end

local task_prefix = ARGV[1]
local score = ARGV[2]
local queue_name = ARGV[6]
local task_count = tonumber(ARGV[10])

for i = 0, task_count - 1 do
    local task_id = ARGV[11 + (2 * i)]
    local task_payload = ARGV[12 + (2 * i)]
    redis.call('SET', task_prefix .. task_id, task_payload)
    redis.call('ZADD', KEYS[3], score, task_id)
end

redis.call('SADD', KEYS[2], queue_name)
if ARGV[3] == '1' then
    redis.call('PUBLISH', KEYS[4], queue_name)
end

redis.call('HSET', order_key,
    'status', 'accepted',
    'order_id', ARGV[4],
    'func', ARGV[5],
    'queue', ARGV[6],
    'gzip_sha256', ARGV[7],
    'gzip_size', ARGV[8],
    'task_count', ARGV[10],
    'accepted_at', ARGV[9])

return {1, ARGV[10], ARGV[9]}
"""


def _as_text(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if value is None:
        return ""
    return str(value)


def _resolve_func(
    func: Union[Callable[..., Any], str],
) -> Tuple[Callable[..., Any], str]:
    if isinstance(func, str):
        func_obj = import_attribute(func)
    elif callable(func):
        func_obj = func
    else:
        raise TypeError("func must be a TaskTiger task callable or dotted path")
    return func_obj, serialize_func_name(func_obj)


def _coerce_binary_stream(
    stream: Union[BinaryIO, bytes, bytearray, memoryview, str, os.PathLike[str]],
) -> _HashingBinaryReader:
    if isinstance(stream, _BINARY_STREAM_TYPES):
        return _HashingBinaryReader(io.BytesIO(bytes(stream)))
    if isinstance(stream, (str, os.PathLike)):
        # Convenience for file-based submitters and the CLI. The opened file
        # is intentionally not closed by the intake function; the CLI owns it.
        return _HashingBinaryReader(open(os.fspath(stream), "rb"))  # noqa: SIM115
    if hasattr(stream, "read"):
        return _HashingBinaryReader(stream)
    raise TypeError("stream must be a binary file-like object, bytes, or a path")


def _parse_record(
    line_number: int,
    raw_line: bytes,
    tiger: "TaskTiger",
    func_obj: Callable[..., Any],
    queue: str,
) -> Tuple[str, str]:
    """Validate one JSONL line and return ``(task_id, serialized_task)``."""
    try:
        text = raw_line.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise WorkOrderRecordError(
            line_number, f"record is not valid UTF-8: {exc.reason}"
        ) from exc

    def reject_json_constant(value: str) -> None:
        # Reject non-standard JSON constants accepted by Python's default parser.
        raise WorkOrderRecordError(line_number, f"invalid JSON constant {value!r}")

    try:
        record = json.loads(text, parse_constant=reject_json_constant)
    except json.JSONDecodeError as exc:
        raise WorkOrderRecordError(
            line_number, f"invalid JSON: {exc.msg} at column {exc.colno}"
        ) from exc

    if not isinstance(record, dict):
        raise WorkOrderRecordError(line_number, "record must be a JSON object")
    if "args" not in record:
        raise WorkOrderRecordError(line_number, "record is missing 'args'")
    if "kwargs" not in record:
        raise WorkOrderRecordError(line_number, "record is missing 'kwargs'")

    args = record["args"]
    kwargs = record["kwargs"]
    if not isinstance(args, list):
        raise WorkOrderRecordError(line_number, "'args' must be a JSON array")
    if not isinstance(kwargs, dict):
        raise WorkOrderRecordError(line_number, "'kwargs' must be a JSON object")

    # Validate/restoring TaskTiger's optional binary tagged values here. A
    # malformed marker is a record error and therefore aborts the whole order
    # before Redis receives any row task.
    try:
        decoded_record = decode_from_json(record)
    except TaskDecodeError as exc:
        raise WorkOrderRecordError(line_number, str(exc)) from exc

    decoded_args = decoded_record["args"]
    decoded_kwargs = decoded_record["kwargs"]

    # Explicitly disable TaskTiger's per-task unique dedup for manifest rows.
    # The work-order registry is the idempotency boundary; duplicate lines in
    # one manifest are two independent calls as required.
    task = Task(
        tiger,
        func=func_obj,
        args=decoded_args,
        kwargs=decoded_kwargs,
        queue=queue,
        unique=False,
        unique_key=(),
    )

    # Mirror Task.delay()'s immediately-queued metadata and serialization.
    now = time.time()
    task.data["time_last_queued"] = now
    task.data["scheduled_at"] = now
    try:
        payload = serialize_task(task.data)
    except (TypeError, ValueError) as exc:
        raise WorkOrderRecordError(
            line_number, f"task arguments are not serializable: {exc}"
        ) from exc

    return task.id, payload


def _read_manifest(
    tiger: "TaskTiger",
    func_obj: Callable[..., Any],
    queue: str,
    stream: Union[BinaryIO, bytes, bytearray, memoryview, str, os.PathLike[str]],
) -> Tuple[List[Tuple[str, str]], str, int]:
    hasher = _coerce_binary_stream(stream)
    entries: List[Tuple[str, str]] = []

    try:
        gzip_stream = gzip.GzipFile(
            fileobj=cast(BinaryIO, hasher),
            mode="rb",
        )
    except (OSError, EOFError, zlib.error, gzip.BadGzipFile) as exc:
        raise _GzipStreamError(str(exc)) from exc

    try:
        line_number = 0
        for raw_line in gzip_stream:
            line_number += 1
            entries.append(_parse_record(line_number, raw_line, tiger, func_obj, queue))

        # Iterating lines does not always force the final gzip CRC/size
        # verification. An explicit EOF read does and turns a bad trailer into
        # a stream error before acceptance.
        tail = gzip_stream.read()
        if tail:
            # A valid JSONL reader consumes complete records; any leftover
            # bytes should already have been returned as the final line.
            # Treat unexpected decompressed remainder as a record/framing
            # error only if it is non-empty and not whitespace.
            if tail.strip():
                raise WorkOrderRecordError(
                    line_number + 1,
                    "unexpected data after final JSON Lines record",
                )

        if hasher.bytes_read == 0:
            raise _GzipStreamError("empty compressed stream: missing gzip header")
    except WorkOrderRecordError:
        raise
    except (gzip.BadGzipFile, EOFError, zlib.error, OSError) as exc:
        raise _GzipStreamError(f"{type(exc).__name__}: {exc}") from exc
    finally:
        try:
            gzip_stream.close()
        except Exception:  # noqa: BLE001 - closing only releases decompressor
            pass

    return entries, hasher.digest(), hasher.bytes_read


class _GzipStreamError(Exception):
    """Internal marker for failures classified as compressed-stream errors."""


def _error_result(
    order_id: str,
    status: str,
    error_kind: str,
    message: str,
    *,
    line_number: Optional[int] = None,
    error_code: Optional[str] = None,
    func: Optional[str] = None,
    queue: Optional[str] = None,
) -> WorkOrderResult:
    return WorkOrderResult(
        order_id=order_id,
        status=status,
        task_count=0,
        func=func,
        queue=queue,
        error_kind=error_kind,
        error_code=error_code or status,
        message=message,
        line_number=line_number,
    )


def _is_tasktiger(obj: Any) -> bool:
    return (
        obj is not None
        and hasattr(obj, "connection")
        and hasattr(obj, "_key")
        and hasattr(obj, "config")
    )


def _accept_work_order(
    tiger: "TaskTiger",
    order_id: str,
    func: Union[Callable[..., Any], str],
    queue: str,
    stream: Union[BinaryIO, bytes, bytearray, memoryview, str, os.PathLike[str]],
    *,
    now: Optional[float] = None,
    publish: Optional[bool] = None,
) -> WorkOrderResult:
    """Canonical typed implementation; see :func:`accept_work_order`."""

    if not _is_tasktiger(tiger):
        raise TypeError("tiger must be a TaskTiger instance")
    if not isinstance(order_id, str) or not order_id:
        raise ValueError("order_id must be a non-empty string")
    if func is None:
        raise TypeError("func is required")
    if not isinstance(queue, str) or not queue:
        raise ValueError("queue must be a non-empty string")
    if stream is None:
        raise TypeError("gzip stream is required")

    if now is None:
        now = time.time()
    if not isinstance(now, (int, float)) or isinstance(now, bool) or now <= 0:
        raise ValueError("now must be a positive Unix timestamp")
    if publish is None:
        publish = bool(tiger.config.get("PUBLISH_QUEUED_TASKS", True))

    request_stream = stream

    try:
        func_obj, func_name = _resolve_func(func)
        entries, digest, compressed_size = _read_manifest(
            tiger, func_obj, queue, request_stream
        )
    except WorkOrderRecordError as exc:
        return _error_result(
            order_id,
            RECORD_ERROR,
            RECORD_PARSE_ERROR,
            str(exc),
            line_number=exc.line_number,
            error_code="invalid_record",
            func=func_name,
            queue=queue,
        )
    except _GzipStreamError as exc:
        return _error_result(
            order_id,
            STREAM_ERROR,
            GZIP_STREAM_ERROR,
            str(exc),
            error_code="invalid_gzip_stream",
            func=func_name,
            queue=queue,
        )
    except (gzip.BadGzipFile, EOFError, zlib.error, OSError) as exc:
        return _error_result(
            order_id,
            STREAM_ERROR,
            GZIP_STREAM_ERROR,
            f"{type(exc).__name__}: {exc}",
            error_code="invalid_gzip_stream",
            func=func_name,
            queue=queue,
        )

    accepted_at = repr(float(now))
    args: List[Any] = [
        tiger._key("task", ""),  # prefix ends with ':'; Lua appends task id
        repr(float(now)),
        "1" if publish else "0",
        order_id,
        func_name,
        queue,
        digest,
        str(compressed_size),
        accepted_at,
        str(len(entries)),
    ]
    for task_id, payload in entries:
        args.extend([task_id, payload])

    script = tiger.connection.register_script(ACCEPT_WORK_ORDER_LUA)
    response = script(
        keys=[
            tiger._key("work-order", order_id),
            tiger._key(QUEUED),
            tiger._key(QUEUED, queue),
            tiger._key("activity"),
        ],
        args=args,
    )

    code = int(_as_text(response[0])) if response is not None else -1

    if code == 1:
        return WorkOrderResult(
            order_id=order_id,
            status=ACCEPTED,
            task_count=len(entries),
            func=func_name,
            queue=queue,
            gzip_sha256=digest,
            gzip_size=compressed_size,
            accepted_at=float(accepted_at),
        )

    if code == 2:
        count = int(_as_text(response[1]) or "0")
        stored_at_text = _as_text(response[2]) if len(response) > 2 else accepted_at
        try:
            stored_at = float(stored_at_text)
        except (TypeError, ValueError):
            stored_at = float(now)
        return WorkOrderResult(
            order_id=order_id,
            status=DUPLICATE,
            task_count=count,
            func=func_name,
            queue=queue,
            gzip_sha256=digest,
            gzip_size=compressed_size,
            accepted_at=stored_at,
            duplicate=True,
            message="identical work order was already accepted; returning original receipt",
        )

    if code == 3:
        existing = {
            "order_id": _as_text(response[1]) if len(response) > 1 else order_id,
            "status": _as_text(response[2]) if len(response) > 2 else ACCEPTED,
            "func": _as_text(response[3]) if len(response) > 3 else None,
            "queue": _as_text(response[4]) if len(response) > 4 else None,
            "gzip_sha256": _as_text(response[5]) if len(response) > 5 else None,
            "gzip_size": int(_as_text(response[6]) or "0")
            if len(response) > 6
            else None,
            "task_count": int(_as_text(response[7]) or "0") if len(response) > 7 else 0,
            "accepted_at": float(_as_text(response[8]))
            if len(response) > 8 and _as_text(response[8])
            else None,
        }
        return WorkOrderResult(
            order_id=order_id,
            status=CONFLICT,
            task_count=0,
            func=func_name,
            queue=queue,
            gzip_sha256=digest,
            gzip_size=compressed_size,
            error_kind="order_conflict",
            error_code="order_id_conflict",
            message=(
                f"order id {order_id!r} was already accepted for "
                f"destination {existing.get('func')!r} queue {existing.get('queue')!r} "
                f"with gzip digest {existing.get('gzip_sha256')!r}; "
                "a different manifest or destination cannot reuse it"
            ),
            existing=existing,
        )

    raise RuntimeError(
        f"unexpected work-order acceptance script response: {response!r}"
    )


def accept_work_order(*args: Any, **kwargs: Any) -> WorkOrderResult:
    """
    Accept one complete gzip JSON Lines work order.

    The canonical typed form is::

        accept_work_order(tiger, order_id, func, queue, gzip_stream)

    The specification-order form is also supported::

        accept_work_order(order_id, func, queue, gzip_stream, tiger=tiger)

    Keyword calls using ``tiger=`` and the named fields are supported as well.
    Corrupt manifest data is returned as a :class:`WorkOrderResult` with
    ``stream_error`` or ``record_error`` status rather than raised.
    """

    tiger = kwargs.pop("tiger", None)
    if tiger is None:
        tiger = kwargs.pop("tiger_instance", None) or kwargs.pop("client", None)

    order_id = kwargs.pop("order_id", None)
    if order_id is None:
        order_id = kwargs.pop("work_order_id", None) or kwargs.pop("work_order", None)

    func = kwargs.pop("func", None)
    if func is None:
        func = kwargs.pop("function", None) or kwargs.pop("task_func", None)

    queue = kwargs.pop("queue", None)
    if queue is None:
        queue = kwargs.pop("queue_name", None)

    stream = kwargs.pop("stream", None)
    if stream is None:
        for stream_key in (
            "gzip_stream",
            "gzip_file",
            "gzip_data",
            "gzip_bytes",
            "input_stream",
            "manifest_stream",
            "fileobj",
        ):
            stream = kwargs.pop(stream_key, None)
            if stream is not None:
                break

    now = kwargs.pop("now", None)
    publish = kwargs.pop("publish", None)
    if kwargs:
        raise TypeError(f"unexpected keyword argument(s): {sorted(kwargs)}")

    positional = list(args)

    if positional and _is_tasktiger(positional[0]):
        if tiger is None:
            tiger = positional.pop(0)
        if order_id is None and positional:
            order_id = positional.pop(0)
        if func is None and positional:
            func = positional.pop(0)
        if queue is None and positional:
            queue = positional.pop(0)
        if stream is None and positional:
            stream = positional.pop(0)
    else:
        # Specification order: order id, function, queue, gzip stream, and
        # optionally the TaskTiger instance as the fifth positional argument.
        if order_id is None and positional:
            order_id = positional.pop(0)
        if func is None and positional:
            func = positional.pop(0)
        if queue is None and positional:
            queue = positional.pop(0)
        if stream is None and positional:
            stream = positional.pop(0)
        if tiger is None and positional and _is_tasktiger(positional[0]):
            tiger = positional.pop(0)

    if positional:
        raise TypeError("too many positional arguments for accept_work_order")

    return _accept_work_order(
        tiger,
        order_id,
        func,
        queue,
        stream,
        now=now,
        publish=publish,
    )


#: Compatibility alias for callers that prefer an acceptance/result name.
WorkOrderAcceptance = WorkOrderResult


class WorkOrderIntake:
    """Small object-oriented entry point bound to one :class:`TaskTiger`."""

    def __init__(self, tiger: "TaskTiger") -> None:
        self.tiger = tiger

    def accept(
        self,
        order_id: str,
        func: Union[Callable[..., Any], str],
        queue: str,
        stream: Union[BinaryIO, bytes, bytearray, memoryview, str, os.PathLike[str]],
        *,
        now: Optional[float] = None,
        publish: Optional[bool] = None,
    ) -> WorkOrderResult:
        return _accept_work_order(
            self.tiger,
            order_id,
            func,
            queue,
            stream,
            now=now,
            publish=publish,
        )


# Descriptive aliases for callers that prefer manifest/batch terminology.
submit_work_order = accept_work_order
accept_work_orders = accept_work_order
register_work_order = accept_work_order
ingest_work_order = accept_work_order
accept_manifest = accept_work_order
submit_manifest = accept_work_order
register_manifest = accept_work_order
accept_batch_manifest = accept_work_order
accept_work_order_manifest = accept_work_order
submit_gzip_work_order = accept_work_order
receive_work_order = accept_work_order


def _build_cli() -> Any:
    import click

    @click.command(name="tasktiger-work-order")
    @click.option(
        "--redis-url",
        default=os.environ.get("TASKTIGER_REDIS_URL", "redis://127.0.0.1:6379/0"),
        show_default=True,
        help="Redis URL for the TaskTiger namespace.",
    )
    @click.option(
        "--prefix", default="t", show_default=True, help="TaskTiger REDIS_PREFIX."
    )
    @click.option("--order-id", required=True, help="Idempotent work order number.")
    @click.option(
        "--func",
        required=True,
        help="Canonical TaskTiger function, e.g. tests.tasks:work_order_task.",
    )
    @click.option("--queue", required=True, help="TaskTiger queue for every row.")
    @click.option(
        "--gzip-file",
        type=click.Path(dir_okay=False, allow_dash=True),
        default="-",
        show_default="stdin",
        help="Path to the gzip JSONL manifest; '-' reads binary stdin.",
    )
    @click.option(
        "--pretty/--no-pretty",
        default=True,
        help="Pretty-print the JSON result.",
    )
    def cli(
        redis_url: str,
        prefix: str,
        order_id: str,
        func: str,
        queue: str,
        gzip_file: str,
        pretty: bool,
    ) -> None:
        import redis as redis_lib

        from .tasktiger import TaskTiger

        if gzip_file == "-":
            stream: BinaryIO = os.fdopen(os.dup(0), "rb", closefd=False)
            owns_stream = False
        else:
            stream = open(gzip_file, "rb")  # noqa: SIM115
            owns_stream = True
        try:
            connection = redis_lib.Redis.from_url(redis_url, decode_responses=True)
            tiger = TaskTiger(
                connection=connection,
                config={"REDIS_PREFIX": prefix},
            )
            result = accept_work_order(tiger, order_id, func, queue, stream)
        finally:
            if owns_stream:
                stream.close()

        click.echo(
            json.dumps(
                result.as_dict(), ensure_ascii=False, indent=2 if pretty else None
            )
        )

    return cli


def main() -> None:
    _build_cli()()


if __name__ == "__main__":  # pragma: no cover
    main()
