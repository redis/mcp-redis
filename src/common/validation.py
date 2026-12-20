import json
import time
from typing import Annotated, Any, Optional

from pydantic import BeforeValidator, PlainValidator, WithJsonSchema

# Redis EXPIRE computes deadline = now_ms + seconds * 1000 in a signed 64-bit integer.
_REDIS_MAX_INT64 = (1 << 63) - 1


def check_expiration(value: Optional[int], param: str) -> Optional[str]:
    """Return an error message if ``value`` is not a usable TTL, else None.

    The write tools call ``EXPIRE`` on the whole key after they write. Redis
    treats a non-positive timeout as "delete the key now", so a negative value
    would wipe the data the call just wrote, and everything that was already
    stored under that key, while the tool reports success. An overly large
    timeout causes ``EXPIRE`` to fail after the write has already committed,
    leaving the data stored without any expiration while the tool reports an
    error. ``None`` and ``0`` mean "no expiration" for these tools and pass.
    """
    if value is not None:
        if value < 0:
            return (
                f"{param} must not be negative (got {value}): Redis would delete the "
                "whole key. Omit it, or use 0, for no expiration."
            )
        max_seconds = (_REDIS_MAX_INT64 - int(time.time() * 1000)) // 1000
        if value > max_seconds:
            return (
                f"{param} is too large (got {value}): exceeds Redis EXPIRE maximum "
                f"({max_seconds} seconds)."
            )
    return None


def _number_to_text(value: Any) -> Any:
    """Turn a number into its text form and leave any other value as it is."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return str(value)
    return value


# A value that Redis stores as text, given as a string or as a number.
#
# The type has to be plain ``str``: for any other annotation FastMCP parses a
# string argument that happens to be valid JSON before the tool sees it, so
# '{"job": 1}', '[1, 2, 3]' or 'null' arrive as a dict, a list or None and are
# rejected. The validator keeps numbers working and the schema still tells
# clients that they may send one.
TextValue = Annotated[
    str,
    BeforeValidator(_number_to_text),
    WithJsonSchema(
        {"anyOf": [{"type": "string"}, {"type": "integer"}, {"type": "number"}]}
    ),
]


def _is_scalar(value: Any) -> bool:
    """True for text and numbers, the values Redis stores as they are."""
    return isinstance(value, (str, int, float)) and not isinstance(value, bool)


_SCALAR_SCHEMA = [
    {"format": "binary", "type": "string"},
    {"type": "string"},
    {"type": "integer"},
    {"type": "number"},
]


def _string_value(value: Any) -> Any:
    """Check the value of ``set``: text, a number, or an object stored as JSON."""
    if _is_scalar(value) or isinstance(value, dict):
        return value
    raise ValueError("value must be a string, a number or an object")


# The value of ``set``. Plain ``str`` for the reason given on ``TextValue``,
# so '[1, 2, 3]' and 'null' are stored instead of rejected and '{"job":1}' is
# stored as written instead of being parsed and dumped again. A client may
# still send a number or an object, and the tool turns those into text.
StringValue = Annotated[
    str,
    PlainValidator(_string_value),
    WithJsonSchema(
        {
            "anyOf": [
                {"type": "string"},
                {"format": "binary", "type": "string"},
                {"type": "integer"},
                {"type": "number"},
                {"additionalProperties": True, "type": "object"},
            ]
        }
    ),
]


def _push_value(value: Any) -> Any:
    """Check the value of ``lpush`` and ``rpush``: one element or a list of them.

    Clients often send a list as JSON text, which FastMCP used to parse, so
    text that holds a JSON array is still read as a list. Any other text,
    such as '{"job": 1}' or 'null', is one element and stays as written.
    """
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            return value
        if not isinstance(parsed, list):
            return value
        value = parsed

    if _is_scalar(value):
        return value
    if isinstance(value, list) and all(_is_scalar(item) for item in value):
        return value
    raise ValueError(
        "value must be a string, a number, or a list of strings and numbers"
    )


PushValue = Annotated[
    str,
    PlainValidator(_push_value),
    WithJsonSchema(
        {
            "anyOf": [
                *_SCALAR_SCHEMA,
                {"items": {"anyOf": _SCALAR_SCHEMA}, "type": "array"},
            ]
        }
    ),
]
