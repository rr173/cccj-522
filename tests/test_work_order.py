import gzip
import hashlib
import io
import json
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List

import redis as redis_lib
import pytest
from click.testing import CliRunner

from tasktiger import Task, Worker
from tasktiger.executor import SyncExecutor
from tasktiger.work_order import (
    ACCEPTED,
    CONFLICT,
    DUPLICATE,
    RECORD_ERROR,
    STREAM_ERROR,
    WorkOrderResult,
    _build_cli,
    accept_work_order,
)

from .config import REDIS_HOST, TEST_DB
from .tasks import work_order_record_task

QUEUE = "work-order-intake"
RECORDS: List[Dict[str, Any]] = [
    {
        "args": [1, "inspection", True, None, {"frames": [1, 2]}],
        "kwargs": {"line": "north", "severity": 2},
    },
    {"args": [{"sensor": "A", "value": 9}], "kwargs": {}},
    {
        "args": [1, "inspection", True, None, {"frames": [1, 2]}],
        "kwargs": {"line": "north", "severity": 2},
    },
]


def gzip_jsonl(records: List[Dict[str, Any]], *, mtime: int = 0) -> bytes:
    payload = "".join(
        json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n"
        for record in records
    )
    return gzip.compress(payload.encode("utf-8"), mtime=mtime)


def queue_task_ids(redis, queue: str = QUEUE) -> List[str]:
    return [str(task_id) for task_id in redis.zrange(f"t:queued:{queue}", 0, -1)]


def order_key(order_id: str, prefix: str = "t") -> str:
    return f"{prefix}:work-order:{order_id}"


class ChunkedPipe:
    """A non-seekable binary stream that returns short reads."""

    def __init__(self, data: bytes, chunk_size: int = 7) -> None:
        self._data = data
        self._chunk_size = chunk_size
        self._position = 0

    def read(self, size: int = -1) -> bytes:
        if size is None or size < 0:
            size = len(self._data) - self._position
        size = min(size, self._chunk_size)
        chunk = self._data[self._position : self._position + size]
        self._position += len(chunk)
        return chunk


def test_valid_order_creates_one_normal_task_per_line_including_duplicates(
    tiger, redis
):
    data = gzip_jsonl(RECORDS)

    result = tiger.accept_work_order(
        "WO-VALID-1", work_order_record_task, QUEUE, io.BytesIO(data)
    )

    assert isinstance(result, WorkOrderResult)
    assert result.status == ACCEPTED
    assert result.accepted is True
    assert result.newly_accepted is True
    assert result.order_id == "WO-VALID-1"
    assert result.task_count == 3
    assert result.count == 3
    assert result.accepted_count == 3
    assert result.func == "tests.tasks:work_order_record_task"
    assert result.queue == QUEUE
    assert result.gzip_sha256 == hashlib.sha256(data).hexdigest()
    assert result.gzip_size == len(data)

    task_ids = queue_task_ids(redis)
    assert len(task_ids) == 3
    # Random task ids make the two identical manifest rows separate calls.
    assert len(set(task_ids)) == 3
    assert redis.sismember("t:queued", QUEUE) == 1
    assert redis.exists(order_key("WO-VALID-1")) == 1

    for task_id in task_ids:
        task = Task.from_id(tiger, QUEUE, "queued", task_id)
        assert task is not None
        assert task.serialized_func == "tests.tasks:work_order_record_task"
        assert task.queue == QUEUE

    Worker(tiger, queues=[QUEUE], executor_class=SyncExecutor).run(once=True)

    raw_records = redis.lrange("work_order_record_payloads", 0, -1)
    assert len(raw_records) == 3
    executed = [json.loads(item) for item in raw_records]

    # Queue ordering is TaskTiger's score/id ordering; the manifest contract
    # is one execution per line, including the two identical records.
    def canonical(value: Dict[str, Any]) -> str:
        return json.dumps(value, sort_keys=True, separators=(",", ":"))

    expected = [
        {"args": record["args"], "kwargs": record["kwargs"]} for record in RECORDS
    ]
    assert Counter(map(canonical, executed)) == Counter(map(canonical, expected))
    assert (
        sum(
            item["args"] == [1, "inspection", True, None, {"frames": [1, 2]}]
            and item["kwargs"] == {"line": "north", "severity": 2}
            for item in executed
        )
        == 2
    )


def test_prompt_order_keyword_call_and_mapping_result(tiger):
    data = gzip_jsonl([{"args": ["x"], "kwargs": {"ok": True}}])

    result = accept_work_order(
        "WO-KEYWORDS",
        "tests.tasks:work_order_record_task",
        QUEUE,
        data,
        tiger=tiger,
    )

    assert result["status"] == ACCEPTED
    assert result["task_count"] == 1
    assert result["order_id"] == "WO-KEYWORDS"
    assert result.as_dict()["receipt"]["task_count"] == 1


def test_keyword_aliases_and_tuple_unpacking(tiger):
    data = gzip_jsonl([{"args": ["alias"], "kwargs": {}}])

    result = accept_work_order(
        tiger,
        work_order_id="WO-ALIASES",
        function="tests.tasks:simple_task",
        queue_name=QUEUE,
        gzip_stream=data,
    )

    assert result.status == ACCEPTED
    assert result.error_type is None
    order_id, task_count = result
    assert (order_id, task_count) == ("WO-ALIASES", 1)
    assert result["error_type"] is None


def test_non_seekable_stream_fingerprint_and_acceptance(tiger, redis):
    data = gzip_jsonl([{"args": ["pipe"], "kwargs": {}}])
    stream = ChunkedPipe(data)

    result = accept_work_order(
        tiger, "WO-PIPE", "tests.tasks:work_order_record_task", QUEUE, stream
    )

    assert result.status == ACCEPTED
    assert result.task_count == 1
    assert result.gzip_sha256 == hashlib.sha256(data).hexdigest()
    assert result.gzip_size == len(data)
    assert redis.zcard(f"t:queued:{QUEUE}") == 1


@pytest.mark.parametrize(
    "mutate",
    [
        lambda data: b"not a gzip stream",
        lambda data: data[:-1],  # truncated trailer
        lambda data: data[:-8] + bytes([data[-8] ^ 0xFF]) + data[-7:],  # bad CRC
        lambda data: data[: max(1, len(data) // 2)],  # truncated deflate stream
        lambda _data: b"",  # missing gzip header
    ],
    ids=["bad-header", "truncated-trailer", "bad-crc", "truncated-body", "empty"],
)
def test_corrupt_gzip_returns_stream_error_without_tasks(tiger, redis, mutate):
    valid = gzip_jsonl(RECORDS)
    corrupt = mutate(valid)
    order_id = "WO-STREAM-BAD"

    result = accept_work_order(
        tiger,
        order_id,
        "tests.tasks:work_order_record_task",
        QUEUE,
        io.BytesIO(corrupt),
    )

    assert result.status == STREAM_ERROR
    assert result.is_stream_error is True
    assert result.accepted is False
    assert result.task_count == 0
    assert result.error_kind == "gzip_stream"
    assert result.message
    assert redis.exists(order_key(order_id)) == 0
    assert redis.zcard(f"t:queued:{QUEUE}") == 0
    assert redis.scard("t:queued") == 0


@pytest.mark.parametrize(
    "payload,line_number",
    [
        (b'{"args": [], "kwargs": {}}\n{not json}\n', 2),
        (b'{"args": "not-array", "kwargs": {}}\n', 1),
        (b'{"args": [], "kwargs": "not-object"}\n', 1),
        (b'{"args": []}\n', 1),
        (b'{"kwargs": {}}\n', 1),
        (b'{"args": [\xff], "kwargs": {}}\n', 1),
        (b'{"args": [], "kwargs": {"x": NaN}}\n', 1),
        (
            b'{"args": [{"__tasktiger_binary__": 1, "data": "not*base64!"}], "kwargs": {}}\n',
            1,
        ),
    ],
    ids=[
        "invalid-json",
        "args-not-array",
        "kwargs-not-object",
        "missing-args",
        "missing-kwargs",
        "invalid-utf8",
        "non-standard-json-constant",
        "malformed-binary-marker",
    ],
)
def test_invalid_records_return_record_error_without_tasks(
    tiger, redis, payload, line_number
):
    data = gzip.compress(payload, mtime=0)
    order_id = "WO-RECORD-BAD"

    result = accept_work_order(
        tiger, order_id, "tests.tasks:work_order_record_task", QUEUE, io.BytesIO(data)
    )

    assert result.status == RECORD_ERROR
    assert result.is_record_error is True
    assert result.accepted is False
    assert result.task_count == 0
    assert result.error_kind == "record"
    assert result.line_number == line_number
    assert result.message
    assert redis.exists(order_key(order_id)) == 0
    assert redis.zcard(f"t:queued:{QUEUE}") == 0


def test_corrupt_order_does_not_disturb_previously_queued_task(tiger, redis):
    previous = tiger.delay(
        work_order_record_task,
        args=["previous-other-order"],
        kwargs={"source": "existing"},
        queue=QUEUE,
    )
    before_ids = queue_task_ids(redis)
    assert before_ids == [previous.id]

    valid = gzip_jsonl(RECORDS)
    corrupt_crc = valid[:-8] + bytes([valid[-8] ^ 0xFF]) + valid[-7:]
    failed = accept_work_order(
        tiger,
        "WO-CORRUPT-DISTURB",
        "tests.tasks:work_order_record_task",
        QUEUE,
        io.BytesIO(corrupt_crc),
    )

    assert failed.status == STREAM_ERROR
    assert failed.task_count == 0
    assert queue_task_ids(redis) == before_ids
    assert redis.exists(order_key("WO-CORRUPT-DISTURB")) == 0

    Worker(tiger, queues=[QUEUE], executor_class=SyncExecutor).run(once=True)

    payloads = [
        json.loads(item) for item in redis.lrange("work_order_record_payloads", 0, -1)
    ]
    assert payloads == [
        {"args": ["previous-other-order"], "kwargs": {"source": "existing"}}
    ]
    assert redis.zcard(f"t:queued:{QUEUE}") == 0


def test_failed_order_id_can_be_used_by_a_later_valid_order(tiger, redis):
    bad_header = b"broken gzip header"
    failed = tiger.accept_work_order(
        "WO-REUSED-AFTER-FAILURE",
        "tests.tasks:work_order_record_task",
        QUEUE,
        io.BytesIO(bad_header),
    )
    assert failed.status == STREAM_ERROR

    data = gzip_jsonl([{"args": ["recovered"], "kwargs": {}}])
    accepted = tiger.accept_work_order(
        "WO-REUSED-AFTER-FAILURE",
        work_order_record_task,
        QUEUE,
        io.BytesIO(data),
    )

    assert accepted.status == ACCEPTED
    assert accepted.task_count == 1
    assert redis.zcard(f"t:queued:{QUEUE}") == 1


def test_identical_retransmission_returns_original_receipt_and_runs_once(tiger, redis):
    data = gzip_jsonl(RECORDS)
    order_id = "WO-IDEMPOTENT"

    first = accept_work_order(
        tiger, order_id, work_order_record_task, QUEUE, io.BytesIO(data)
    )
    assert first.status == ACCEPTED
    first_ids = queue_task_ids(redis)
    assert len(first_ids) == 3

    replay = accept_work_order(
        tiger, order_id, work_order_record_task, QUEUE, io.BytesIO(data)
    )
    assert replay.status == DUPLICATE
    assert replay.is_duplicate is True
    assert replay.duplicate is True
    assert replay.accepted is True
    assert replay.task_count == 3
    assert replay.order_id == order_id
    assert replay.accepted_at == first.accepted_at
    assert queue_task_ids(redis) == first_ids
    assert redis.zcard(f"t:queued:{QUEUE}") == 3
    assert int(redis.hget(order_key(order_id), "task_count")) == 3

    # The receipt is still available after the rows have been processed.
    Worker(tiger, queues=[QUEUE], executor_class=SyncExecutor).run(once=True)
    later_replay = accept_work_order(
        tiger, order_id, work_order_record_task, QUEUE, io.BytesIO(data)
    )
    assert later_replay.status == DUPLICATE
    assert later_replay.task_count == 3
    assert redis.zcard(f"t:queued:{QUEUE}") == 0
    assert len(redis.lrange("work_order_record_payloads", 0, -1)) == 3


def test_concurrent_identical_retransmissions_accept_once(tiger, redis):
    data = gzip_jsonl(RECORDS)
    order_id = "WO-CONCURRENT"
    barrier = threading.Barrier(2)

    def submit(_: int) -> WorkOrderResult:
        barrier.wait()
        return accept_work_order(
            tiger,
            order_id,
            "tests.tasks:work_order_record_task",
            QUEUE,
            io.BytesIO(data),
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(submit, range(2)))

    statuses = {result.status for result in results}
    assert statuses == {ACCEPTED, DUPLICATE}
    assert all(result.task_count == 3 for result in results)
    assert redis.zcard(f"t:queued:{QUEUE}") == 3
    assert redis.exists(order_key(order_id)) == 1

    with ThreadPoolExecutor(max_workers=8) as pool:
        more = list(
            pool.map(
                lambda _: accept_work_order(
                    tiger, order_id, "tests.tasks:work_order_record_task", QUEUE, data
                ),
                range(8),
            )
        )
    assert {result.status for result in more} == {DUPLICATE}
    assert redis.zcard(f"t:queued:{QUEUE}") == 3


def test_reusing_accepted_order_id_with_other_manifest_or_destination_conflicts(
    tiger, redis
):
    original = gzip_jsonl([{"args": ["original"], "kwargs": {}}])
    first = accept_work_order(
        tiger, "WO-CONFLICT", "tests.tasks:work_order_record_task", QUEUE, original
    )
    assert first.status == ACCEPTED
    original_ids = queue_task_ids(redis)

    other_manifest = gzip_jsonl([{"args": ["different"], "kwargs": {}}])
    conflict_manifest = accept_work_order(
        tiger,
        "WO-CONFLICT",
        "tests.tasks:work_order_record_task",
        QUEUE,
        other_manifest,
    )
    assert conflict_manifest.status == CONFLICT
    assert conflict_manifest.conflict is True
    assert conflict_manifest.accepted is False
    assert conflict_manifest.task_count == 0
    assert conflict_manifest.existing is not None
    assert conflict_manifest.existing["task_count"] == 1
    assert queue_task_ids(redis) == original_ids

    conflict_queue = accept_work_order(
        tiger,
        "WO-CONFLICT",
        "tests.tasks:work_order_record_task",
        "other-queue",
        original,
    )
    assert conflict_queue.status == CONFLICT
    assert redis.zcard("t:queued:other-queue") == 0

    conflict_func = accept_work_order(
        tiger,
        "WO-CONFLICT",
        "tests.tasks:simple_task",
        QUEUE,
        original,
    )
    assert conflict_func.status == CONFLICT
    assert queue_task_ids(redis) == original_ids

    # The original exact receipt still replays.
    replay = accept_work_order(
        tiger, "WO-CONFLICT", "tests.tasks:work_order_record_task", QUEUE, original
    )
    assert replay.status == DUPLICATE


def test_namespace_separates_same_order_id_and_bytes(redis):
    from tasktiger import TaskTiger

    data = gzip_jsonl([{"args": ["namespace"], "kwargs": {}}])
    first_conn = redis
    connection_kwargs = redis.connection_pool.connection_kwargs
    second_conn = redis_lib.Redis(
        host=connection_kwargs["host"],
        port=connection_kwargs["port"],
        db=connection_kwargs.get("db", 7),
        decode_responses=True,
    )
    try:
        tiger_a = TaskTiger(connection=first_conn, config={"REDIS_PREFIX": "woa"})
        tiger_b = TaskTiger(connection=second_conn, config={"REDIS_PREFIX": "wob"})

        result_a = tiger_a.accept_work_order(
            "WO-SAME", "tests.tasks:simple_task", QUEUE, data
        )
        result_b = tiger_b.accept_work_order(
            "WO-SAME", "tests.tasks:simple_task", QUEUE, data
        )

        assert result_a.status == ACCEPTED
        assert result_b.status == ACCEPTED
        assert redis.exists("woa:work-order:WO-SAME") == 1
        assert redis.exists("wob:work-order:WO-SAME") == 1
        assert redis.zcard(f"woa:queued:{QUEUE}") == 1
        assert redis.zcard(f"wob:queued:{QUEUE}") == 1
    finally:
        second_conn.connection_pool.disconnect()


def test_empty_manifest_is_accepted_with_zero_tasks(tiger, redis):
    data = gzip_jsonl([])

    result = tiger.accept_work_order(
        "WO-EMPTY", "tests.tasks:work_order_record_task", QUEUE, data
    )

    assert result.status == ACCEPTED
    assert result.task_count == 0
    assert redis.zcard(f"t:queued:{QUEUE}") == 0
    assert redis.hget(order_key("WO-EMPTY"), "task_count") == "0"

    replay = tiger.accept_work_order(
        "WO-EMPTY", "tests.tasks:work_order_record_task", QUEUE, data
    )
    assert replay.status == DUPLICATE
    assert replay.task_count == 0


def test_cli_accepts_a_gzip_file_and_prints_receipt(tiger, redis, tmp_path):
    manifest = gzip_jsonl([{"args": ["cli"], "kwargs": {"via": "cli"}}])
    gzip_path = tmp_path / "order.jsonl.gz"
    gzip_path.write_bytes(manifest)

    runner = CliRunner()
    result = runner.invoke(
        _build_cli(),
        [
            "--redis-url",
            f"redis://{REDIS_HOST}:6379/{TEST_DB}",
            "--prefix",
            "t",
            "--order-id",
            "WO-CLI-TEST",
            "--func",
            "tests.tasks:simple_task",
            "--queue",
            QUEUE,
            "--gzip-file",
            str(gzip_path),
            "--no-pretty",
        ],
    )

    assert result.exit_code == 0, result.output
    receipt = json.loads(result.output)
    assert receipt["status"] == ACCEPTED
    assert receipt["order_id"] == "WO-CLI-TEST"
    assert receipt["task_count"] == 1
    assert redis.zcard(f"t:queued:{QUEUE}") == 1
