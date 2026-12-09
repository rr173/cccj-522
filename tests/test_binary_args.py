"""
Tests for binary-safe task arguments.

Covers:
* exact round-tripping of arbitrary ``bytes`` (incl. NUL and non-UTF-8 bytes)
  through Redis and the worker (fork and sync executors, batch and non-batch),
* unchanged serialization/unique identity for JSON-only task parameters,
* stable, unambiguous unique task identities when ``bytes`` are involved,
* recognizable task-level failures for corrupted/truncated payloads while the
  worker keeps processing subsequent valid tasks.
"""

import base64
import datetime
import hashlib
import json
import pickle
import re
import tempfile
import time

import pytest

from tasktiger import Task, TaskDecodeError, Worker
from tasktiger._internal import gen_unique_id, serialize_func_name
from tasktiger.executor import SyncExecutor
from tasktiger.serialization import (
    decode_from_json,
    deserialize_task,
    encode_for_json,
    serialize_task,
)

from .tasks import (
    batch_bytes_task,
    file_bytes_task,
    simple_task,
    unique_bytes_task,
    unique_key_bytes_task,
)
from .utils import get_tiger


def truncate_binary_payload(raw):
    """Chops one base64 character off the embedded binary blob.

    The payload stays syntactically valid JSON and its ``id`` field is left
    untouched, but the base64 quantum becomes incomplete and decoding must
    raise TaskDecodeError.
    """
    # Match the data field directly inside a tasktiger binary marker dict.
    match = re.search(r'("__tasktiger_binary__": 1, "data": ")([^"]+)(")', raw)
    assert match and len(match.group(2)) > 1
    return raw[: match.start(2)] + match.group(2)[:-1] + raw[match.end(2) :]


# Every tricky byte sequence a lab instrument might produce.
BINARY_SAMPLES = [
    b"",
    b"\x00",
    b"\x00" * 100,
    bytes(range(256)),
    b"\xff\xfe\xfd",
    b"\x80\x81\x82",  # invalid UTF-8 lead bytes
    b"valid utf-8 text",
    "héllo wörld ☃".encode("utf-8"),
    b"\xc3\x28",  # invalid UTF-8 continuation
    b'{"json": "looking"}',
    b"\x00\xff" * 500,
]


@pytest.fixture
def tiger():
    tiger = get_tiger()
    redis = tiger.connection
    redis.flushdb()

    yield tiger

    redis.flushdb()


class TestSerialization:
    @pytest.mark.parametrize("sample", BINARY_SAMPLES)
    def test_bytes_round_trip(self, sample):
        encoded = encode_for_json(sample)
        assert isinstance(encoded, dict)
        assert decode_from_json(encoded) == sample
        assert isinstance(decode_from_json(encoded), bytes)

    def test_nested_structures_round_trip(self):
        payload = {
            "list": [b"a", (b"b", "c"), [1, [b"\x00"]]],
            "dict": {"x": b"\xff", "y": {"z": b""}},
            "mixed": [b"x", "y", 1, None, True, 2.5],
        }
        restored = decode_from_json(encode_for_json(payload))
        # JSON has no tuple type: tuples round-trip as lists, just like the
        # historical plain-JSON behavior.
        payload["list"][1] = list(payload["list"][1])
        assert restored == payload
        assert isinstance(restored["list"][0], bytes)
        assert isinstance(restored["list"][1][0], bytes)
        assert isinstance(restored["dict"]["x"], bytes)
        assert isinstance(restored["dict"]["y"]["z"], bytes)

    def test_empty_bytes_distinct_from_missing_value(self):
        # b"" must not collapse into a falsey/missing value.
        assert deserialize_task(serialize_task({"args": [b""]})) == {"args": [b""]}
        assert deserialize_task(serialize_task({"kwargs": {"k": b""}})) == {
            "kwargs": {"k": b""}
        }

    def test_bytes_and_strings_never_collide(self):
        assert encode_for_json(b"abc") != encode_for_json("abc")
        assert decode_from_json(encode_for_json(b"abc")) == b"abc"
        assert decode_from_json(encode_for_json("abc")) == "abc"

    def test_json_only_payload_is_unchanged(self):
        # Existing JSON parameters keep their exact historical wire format.
        data = {
            "id": "abc",
            "func": "tests.tasks:simple_task",
            "args": [1, "two", None, True, 3.5],
            "kwargs": {"a": [1, 2], "b": {"c": "d"}},
        }
        assert serialize_task(data) == json.dumps(data)
        assert deserialize_task(json.dumps(data)) == data

    def test_full_task_payload_round_trip(self):
        data = {
            "id": "deadbeef",
            "func": "tests.tasks:file_bytes_task",
            "args": [b"\x00\xff", ["nested", b"\x80"]],
            "kwargs": {"sample": bytes(range(256)), "label": "s-1"},
        }
        restored = deserialize_task(serialize_task(data))
        assert restored == data
        assert isinstance(restored["args"][0], bytes)
        assert isinstance(restored["args"][1][1], bytes)
        assert isinstance(restored["kwargs"]["sample"], bytes)

    def test_unsupported_types_still_raise_type_error(self):
        with pytest.raises(TypeError):
            serialize_task({"args": [object()]})

    @pytest.mark.parametrize(
        "corrupt",
        [
            b"{not valid json",
            b'{"args": [{"__tasktiger_binary__": 1, "data": "not*base64!"}]}',
            # Truncated base64 (valid alphabet but incomplete quantum).
            b'{"args": [{"__tasktiger_binary__": 1, "data": "aGVsbG"}]}',
            # Binary marker with a non-string payload.
            b'{"args": [{"__tasktiger_binary__": 1, "data": 123}]}',
            # Binary marker missing its data key.
            b'{"args": [{"__tasktiger_binary__": 1}]}',
        ],
    )
    def test_corrupt_payload_raises_task_decode_error(self, corrupt):
        with pytest.raises(TaskDecodeError):
            deserialize_task(corrupt)

    def test_unknown_binary_version_is_rejected(self):
        # A marker carrying a version this decoder doesn't understand must be
        # surfaced as a decode failure instead of being silently misread.
        payload = {"__tasktiger_binary__": 99, "data": "xx"}
        with pytest.raises(TaskDecodeError):
            decode_from_json(payload)


class TestUniqueIdentity:
    def test_json_identity_unchanged(self):
        # Unique IDs for existing JSON-only tasks remain exactly as before.
        args = [1, "two", [3, 4]]
        kwargs = {"a": {"b": 1}}
        expected = hashlib.sha256(
            json.dumps(
                {"func": "tests.tasks:simple_task", "args": args, "kwargs": kwargs},
                sort_keys=True,
            ).encode("utf8")
        ).hexdigest()
        assert gen_unique_id("tests.tasks:simple_task", args, kwargs) == expected

    @pytest.mark.parametrize("sample", BINARY_SAMPLES)
    def test_identical_bytes_produce_identical_id(self, sample):
        first = gen_unique_id("f", [sample], {"k": sample})
        second = gen_unique_id("f", [sample], {"k": sample})
        assert first == second

    def test_distinct_bytes_produce_distinct_ids(self):
        ids = {
            gen_unique_id("f", [sample], {})
            for sample in [b"", b"\x00", b"0", b"\xff", b"\x00\x00", b"abc"]
        }
        assert len(ids) == 6

    def test_bytes_vs_string_are_distinct_identities(self):
        assert gen_unique_id("f", [b"abc"], {}) != gen_unique_id("f", ["abc"], {})
        assert gen_unique_id("f", [], {"k": b"1"}) != gen_unique_id("f", [], {"k": "1"})

    def test_nested_bytes_participate_in_identity(self):
        a = gen_unique_id("f", [{"frames": [b"\x00", b"\x01"]}], {})
        b = gen_unique_id("f", [{"frames": [b"\x00", b"\x02"]}], {})
        c = gen_unique_id("f", [{"frames": [b"\x00", b"\x01"]}], {})
        assert a == c and a != b


class TestTaskRoundTrip:
    @pytest.mark.parametrize("sample", BINARY_SAMPLES)
    def test_bytes_args_through_redis(self, tiger, sample):
        task = tiger.delay(
            file_bytes_task,
            args=("unused-name", sample, [b"nested", sample]),
            kwargs={"meta": {"raw": sample}, "label": "s"},
        )
        reloaded = Task.from_id(tiger, task.queue, "queued", task.id)
        assert reloaded.args[1] == sample
        assert isinstance(reloaded.args[1], bytes)
        assert reloaded.args[2][0] == b"nested"
        assert reloaded.kwargs["meta"]["raw"] == sample
        assert isinstance(reloaded.kwargs["meta"]["raw"], bytes)

    def test_worker_restores_exact_nested_bytes(self, tiger):
        tmpfile = tempfile.NamedTemporaryFile(delete=False)
        payload = {
            "frames": [b"\x00\x01", b"\xff\xfe", bytes(range(256))],
            "empty": b"",
        }
        tiger.delay(
            file_bytes_task,
            args=(tmpfile.name, b"\x00raw", payload),
            kwargs={"sample": b"\x80\x81", "n": 3},
        )
        Worker(tiger).run(once=True)

        with open(tmpfile.name, "rb") as f:
            received = pickle.load(f)
        assert received == {
            "args": (b"\x00raw", payload),
            "kwargs": {"sample": b"\x80\x81", "n": 3},
        }
        assert all(isinstance(v, bytes) for v in received["args"][1]["frames"])

    def test_sync_executor_restores_bytes(self, tiger):
        tmpfile = tempfile.NamedTemporaryFile(delete=False)
        sample = b"sync-\x00\xff"
        tiger.delay(file_bytes_task, args=(tmpfile.name, sample))
        Worker(tiger, executor_class=SyncExecutor).run(once=True)

        with open(tmpfile.name, "rb") as f:
            received = pickle.load(f)
        assert received == {"args": (sample,), "kwargs": {}}

    def test_batch_task_receives_bytes(self, tiger):
        tiger.delay(batch_bytes_task, args=(b"batch-1",))
        tiger.delay(batch_bytes_task, args=(b"\x00batch-2",))
        Worker(tiger).run(once=True)

        raw = tiger.connection.lrange("batch_bytes_task", 0, -1)
        params = [pickle.loads(base64.b64decode(item.encode("ascii"))) for item in raw]
        assert {p["args"][0] for p in params} == {b"batch-1", b"\x00batch-2"}

    def test_eager_mode_supports_bytes(self, tiger):
        tiger.config["ALWAYS_EAGER"] = True
        tmpfile = tempfile.NamedTemporaryFile(delete=False)
        sample = b"eager-\xff\x00"
        tiger.delay(file_bytes_task, args=(tmpfile.name, sample))

        with open(tmpfile.name, "rb") as f:
            received = pickle.load(f)
        assert received == {"args": (sample,), "kwargs": {}}

    def test_stored_payload_is_valid_utf8_json(self, tiger):
        # Redis is configured with decode_responses=True, so the stored value
        # must remain a decodable JSON string.
        task = tiger.delay(simple_task, args=(b"\xff\x00",))
        raw = tiger.connection.get("t:task:%s" % task.id)
        assert isinstance(raw, str)
        parsed = json.loads(raw)
        assert parsed["args"][0]["__tasktiger_binary__"] == 1
        # Re-decoding through the public API gives the bytes back.
        assert Task.from_id(tiger, task.queue, "queued", task.id).args == [b"\xff\x00"]


class TestUniqueTasksWithBytes:
    def test_duplicate_binary_inputs_are_deduplicated(self, tiger):
        sample = b"sample-\x00\xff"
        first = tiger.delay(unique_bytes_task, args=(sample,))
        second = tiger.delay(unique_bytes_task, args=(sample,))
        third = tiger.delay(unique_bytes_task, args=(sample,))

        assert first.id == second.id == third.id
        assert tiger.connection.zcard("t:queued:default") == 1

        Worker(tiger).run(once=True)
        # Exactly one execution happened, and it received the exact bytes.
        recorded = tiger.connection.lrange("unique_bytes_task", 0, -1)
        assert recorded == [base64.b64encode(sample).decode("ascii")]
        assert base64.b64decode(recorded[0]) == sample
        assert tiger.connection.llen("unique_bytes_task") == 1

    def test_different_binary_inputs_are_not_deduplicated(self, tiger):
        task_a = tiger.delay(unique_bytes_task, args=(b"a\x00",))
        task_b = tiger.delay(unique_bytes_task, args=(b"a\x01",))
        task_c = tiger.delay(unique_bytes_task, args=(b"a",))

        assert len({task_a.id, task_b.id, task_c.id}) == 3
        assert tiger.connection.zcard("t:queued:default") == 3

    def test_bytes_and_string_inputs_are_not_deduplicated(self, tiger):
        bytes_task = tiger.delay(unique_bytes_task, args=(b"123",))
        str_task = tiger.delay(unique_bytes_task, args=("123",))
        assert bytes_task.id != str_task.id
        assert tiger.connection.zcard("t:queued:default") == 2

    def test_unique_key_with_bytes(self, tiger):
        # unique_key selects kwargs; bytes values must still distinguish tasks.
        t1 = tiger.delay(unique_key_bytes_task, kwargs={"sample": b"\x00", "other": 1})
        t2 = tiger.delay(unique_key_bytes_task, kwargs={"sample": b"\x01", "other": 2})
        t3 = tiger.delay(unique_key_bytes_task, kwargs={"sample": b"\x00", "other": 3})
        assert t1.id == t3.id and t1.id != t2.id
        assert tiger.connection.zcard("t:queued:default") == 2

    def test_unique_task_can_be_reconstructed_and_cancelled(self, tiger):
        sample = b"reconstruct-\x00"
        task = tiger.delay(
            unique_bytes_task,
            args=(sample,),
            when=datetime.timedelta(minutes=5),
        )
        # Reconstructing from the same arguments must yield the same identity.
        again = Task(
            tiger,
            unique_bytes_task,
            args=(sample,),
            unique=True,
        )
        assert again.id == task.id
        again.cancel()
        assert tiger.connection.zcard("t:scheduled:default") == 0


class TestCorruptPayloads:
    def _corrupt_stored_task(self, tiger, task, raw_payload):
        tiger.connection.set("t:task:%s" % task.id, raw_payload)

    def test_truncated_binary_payload_fails_task_but_worker_continues(self, tiger):
        tmpfile = tempfile.NamedTemporaryFile(delete=False)
        good = tiger.delay(file_bytes_task, args=(tmpfile.name, b"good bytes"))
        corrupt = tiger.delay(
            file_bytes_task, args=(tmpfile.name, b"will be truncated")
        )
        also_good = tiger.delay(
            file_bytes_task, args=(tmpfile.name, b"more good bytes")
        )

        # Truncate the base64 payload of the middle task directly in Redis.
        raw = tiger.connection.get("t:task:%s" % corrupt.id)
        self._corrupt_stored_task(tiger, corrupt, truncate_binary_payload(raw))

        Worker(tiger).run(once=True)

        # The two valid tasks were processed and removed...
        assert not tiger.connection.exists("t:task:%s" % good.id)
        assert not tiger.connection.exists("t:task:%s" % also_good.id)
        # ...while the corrupt one is retained in the error queue.
        assert tiger.connection.zcard("t:error:default") == 1
        assert tiger.connection.zcard("t:queued:default") == 0

        failed = Task.from_id(tiger, "default", "error", corrupt.id, load_executions=1)
        assert failed.id == corrupt.id
        executions = failed.executions
        assert len(executions) == 1
        assert executions[0]["exception_name"] == "tasktiger.exceptions:TaskDecodeError"
        assert executions[0]["success"] is False

    def test_invalid_json_payload_fails_task_but_worker_continues(self, tiger):
        tmpfile = tempfile.NamedTemporaryFile(delete=False)
        corrupt = tiger.delay(file_bytes_task, args=(tmpfile.name, b"bad"))
        good = tiger.delay(file_bytes_task, args=(tmpfile.name, b"good"))
        self._corrupt_stored_task(tiger, corrupt, "{this is not json")

        Worker(tiger).run(once=True)

        assert not tiger.connection.exists("t:task:%s" % good.id)
        assert tiger.connection.zcard("t:error:default") == 1
        failed = Task.from_id(tiger, "default", "error", corrupt.id, load_executions=1)
        assert failed.executions[0]["exception_name"] == serialize_func_name(
            TaskDecodeError
        )

    def test_corrupt_task_is_not_retried(self, tiger):
        tmpfile = tempfile.NamedTemporaryFile(delete=False)
        corrupt = tiger.delay(file_bytes_task, args=(tmpfile.name, b"x" * 16))
        raw = tiger.connection.get("t:task:%s" % corrupt.id)
        self._corrupt_stored_task(tiger, corrupt, truncate_binary_payload(raw))

        Worker(tiger).run(once=True)
        assert tiger.connection.zcard("t:error:default") == 1
        assert tiger.connection.zcard("t:scheduled:default") == 0
        # A second worker run has nothing left to process and doesn't touch
        # the error'd task.
        Worker(tiger).run(once=True)
        assert tiger.connection.zcard("t:error:default") == 1
        assert tiger.connection.llen("t:task:%s:executions" % corrupt.id) == 1

    def test_corrupt_payload_amidst_batch_is_isolated(self, tiger):
        # One bad task must not prevent sibling tasks in the same batch from
        # running.
        tiger.config["BATCH_QUEUES"] = {"default": 5}
        tmpfile = tempfile.NamedTemporaryFile(delete=False)
        for i in range(4):
            tiger.delay(file_bytes_task, args=(tmpfile.name, b"ok-%d" % i))
        corrupt = tiger.delay(file_bytes_task, args=(tmpfile.name, b"bad payload"))
        raw = tiger.connection.get("t:task:%s" % corrupt.id)
        self._corrupt_stored_task(tiger, corrupt, truncate_binary_payload(raw))

        Worker(tiger).run(once=True)

        assert tiger.connection.zcard("t:error:default") == 1
        assert tiger.connection.zcard("t:queued:default") == 0

    def test_corrupt_expired_task_is_failed_during_recovery(self, tiger):
        # Simulate a worker that died while processing: put a corrupt task in
        # the ACTIVE queue with an expired heartbeat and verify the recovery
        # sweep moves it to the error queue instead of crashing.
        corrupt = tiger.delay(simple_task, args=(b"expired-bad",))
        raw = tiger.connection.get("t:task:%s" % corrupt.id)
        self._corrupt_stored_task(tiger, corrupt, truncate_binary_payload(raw))

        # Move it into ACTIVE with a very old score.
        tiger.connection.zadd("t:active:default", {corrupt.id: time.time() - 9999})
        tiger.connection.sadd("t:active", "default")
        tiger.connection.zrem("t:queued:default", corrupt.id)
        tiger.connection.srem("t:queued", "default")

        worker = Worker(tiger)
        worker._worker_queue_expired_tasks()

        assert tiger.connection.zcard("t:active:default") == 0
        assert tiger.connection.zcard("t:error:default") == 1
        failed = Task.from_id(tiger, "default", "error", corrupt.id, load_executions=1)
        assert failed.executions[0]["exception_name"] == serialize_func_name(
            TaskDecodeError
        )

        # A subsequent sweep over the now-empty active queue does not error.
        worker._worker_queue_expired_tasks()
