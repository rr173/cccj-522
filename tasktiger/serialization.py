"""
Binary-safe (de)serialization of task arguments.

Task payloads are stored in Redis as JSON strings so that existing tooling and
deployments keep working unchanged. To allow arbitrary ``bytes`` objects
(including NUL bytes and non-UTF-8 sequences) inside ``args`` and ``kwargs``,
``bytes`` values are tagged with a versioned marker dictionary and their
contents are stored as ASCII-safe base64. The tagging happens recursively, so
bytes may be nested inside lists, tuples and dictionaries.

Tasks without any ``bytes`` values are serialized exactly like before (plain
JSON), preserving the historical on-the-wire format.
"""

import base64
import binascii
import json
from typing import Any, Dict

from .exceptions import TaskDecodeError

# Versioned marker for a tagged bytes value. The double underscore namespace
# and the explicit version field keep the marker recognizable and leave room
# for future, backwards-compatible encodings. A tagged value always has exactly
# these two keys.
BINARY_MARKER = "__tasktiger_binary__"
BINARY_VERSION = 1
_BINARY_DATA_KEY = "data"


def _tag_bytes(value: bytes) -> Dict[str, Any]:
    return {
        BINARY_MARKER: BINARY_VERSION,
        _BINARY_DATA_KEY: base64.b64encode(value).decode("ascii"),
    }


def encode_for_json(value: Any) -> Any:
    """
    Recursively converts ``value`` into a structure that ``json.dumps`` can
    serialize while preserving every ``bytes`` object exactly.

    Tuples are represented as JSON lists, matching the behavior of the plain
    JSON serialization used previously (tuples already round-tripped as lists).
    Raises ``TypeError`` for values that are neither JSON-compatible nor
    ``bytes`` (mirroring the historical ``json.dumps`` failure mode).
    """
    if isinstance(value, bytes):
        return _tag_bytes(value)
    if isinstance(value, dict):
        return {key: encode_for_json(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [encode_for_json(item) for item in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    # Unknown type: let json.dumps produce the familiar TypeError. This also
    # rejects exotic float values (NaN/Infinity) consistently at encode time.
    json.dumps(value)
    return value


def _is_binary_tag(value: Any) -> bool:
    return (
        isinstance(value, dict)
        and len(value) == 2
        and value.get(BINARY_MARKER) == BINARY_VERSION
        and _BINARY_DATA_KEY in value
    )


def _is_binary_marker_dict(value: Any) -> bool:
    """True if the dict claims to be a binary tag (even if it's malformed)."""
    return isinstance(value, dict) and BINARY_MARKER in value


def decode_from_json(value: Any) -> Any:
    """
    Inverse of :func:`encode_for_json`: recursively restores tagged ``bytes``
    objects from their base64 representation.

    Raises :class:`TaskDecodeError` if a tagged binary value is malformed.
    """
    if _is_binary_marker_dict(value):
        if not _is_binary_tag(value):
            raise TaskDecodeError("corrupt binary task data: malformed marker")
        try:
            encoded = value[_BINARY_DATA_KEY]
            if not isinstance(encoded, str):
                raise TaskDecodeError(
                    "corrupt binary task data: payload is not a string"
                )
            return base64.b64decode(encoded.encode("ascii"), validate=True)
        except TaskDecodeError:
            raise
        except (binascii.Error, UnicodeEncodeError) as exc:
            raise TaskDecodeError("corrupt or truncated binary task data") from exc
    if isinstance(value, dict):
        return {key: decode_from_json(item) for key, item in value.items()}
    if isinstance(value, list):
        return [decode_from_json(item) for item in value]
    return value


def serialize_task(data: Any) -> str:
    """
    Serializes a task dictionary to a JSON string, encoding any ``bytes``
    values found in ``args``/``kwargs`` (and nested structures) first.
    """
    return json.dumps(encode_for_json(data))


def deserialize_task(serialized: Any) -> Any:
    """
    Parses a JSON task payload and restores any tagged ``bytes`` values.

    Raises :class:`TaskDecodeError` when the payload is not valid JSON or when
    binary data is corrupted/truncated.
    """
    try:
        data = json.loads(serialized)
    except (ValueError, TypeError) as exc:
        raise TaskDecodeError("malformed task payload: not valid JSON") from exc
    return decode_from_json(data)
