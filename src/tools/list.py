import json
from typing import Union, List, Optional

from redis.exceptions import NoPermissionError, RedisError

from src.common.annotations import (
    READ_ONLY,
    WRITE_DESTRUCTIVE_NOT_IDEMPOTENT,
)
from src.common.connection import RedisConnectionManager
from src.common.server import mcp
from src.common.validation import PushValue, TextValue, check_expiration
from src.tools.hash import _decode_or_describe


# Destructive through `expire`: the optional TTL lands on the whole list,
# including elements this call did not push.
@mcp.tool(annotations=WRITE_DESTRUCTIVE_NOT_IDEMPOTENT)
async def lpush(name: str, value: PushValue, expire: Optional[int] = None) -> str:
    """Push one or more values onto the left of a Redis list and optionally set an expiration time.

    Args:
        name: The name of the list
        value: A single value, or a list of values pushed in one LPUSH call.
            Values are inserted one after another at the head, so [a, b, c]
            results in the list starting with c, b, a.
        expire: Optional expiration time in seconds

    Returns:
        A string confirming the push, including the new list length.
    """
    if error := check_expiration(expire, "expire"):
        return error

    values = value if isinstance(value, list) else [value]
    if not values:
        return f"Error pushing value to list '{name}': no values provided."
    try:
        r = RedisConnectionManager.get_connection()
        length = r.lpush(name, *values)
        if expire:
            r.expire(name, expire)
        if isinstance(value, list):
            return f"Pushed {len(values)} value(s) to the left of list '{name}'. List length is now {length}."
        return f"Value '{value}' pushed to the left of list '{name}'. List length is now {length}."
    except RedisError as e:
        return f"Error pushing value to list '{name}': {str(e)}"


# Destructive through `expire`: the optional TTL lands on the whole list,
# including elements this call did not push.
@mcp.tool(annotations=WRITE_DESTRUCTIVE_NOT_IDEMPOTENT)
async def rpush(name: str, value: PushValue, expire: Optional[int] = None) -> str:
    """Push one or more values onto the right of a Redis list and optionally set an expiration time.

    Args:
        name: The name of the list
        value: A single value, or a list of values pushed in one RPUSH call
        expire: Optional expiration time in seconds

    Returns:
        A string confirming the push, including the new list length.
    """
    if error := check_expiration(expire, "expire"):
        return error

    values = value if isinstance(value, list) else [value]
    if not values:
        return f"Error pushing value to list '{name}': no values provided."
    try:
        r = RedisConnectionManager.get_connection()
        length = r.rpush(name, *values)
        if expire:
            r.expire(name, expire)
        if isinstance(value, list):
            return f"Pushed {len(values)} value(s) to the right of list '{name}'. List length is now {length}."
        return f"Value '{value}' pushed to the right of list '{name}'. List length is now {length}."
    except RedisError as e:
        return f"Error pushing value to list '{name}': {str(e)}"


def _decode_popped(data: bytes) -> str:
    """Decode a popped element, keeping all its bytes if it is not text.

    The element is no longer in the list, so the reply is the only copy left.
    """
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        return f"<binary value: {data.hex()}>"


@mcp.tool(annotations=WRITE_DESTRUCTIVE_NOT_IDEMPOTENT)
async def lpop(name: str) -> str:
    """Remove and return the first element from a Redis list.

    An element that is not UTF-8 text is returned as hex.
    """
    try:
        # Read raw bytes: a decoding client would fail after the pop had run.
        r = RedisConnectionManager.get_connection(decode_responses=False)
        data = r.lpop(name)
        if data is None:
            return f"List '{name}' is empty or does not exist."
        return _decode_popped(data)
    except RedisError as e:
        return f"Error popping value from list '{name}': {str(e)}"


@mcp.tool(annotations=WRITE_DESTRUCTIVE_NOT_IDEMPOTENT)
async def rpop(name: str) -> str:
    """Remove and return the last element from a Redis list.

    An element that is not UTF-8 text is returned as hex.
    """
    try:
        # Read raw bytes: a decoding client would fail after the pop had run.
        r = RedisConnectionManager.get_connection(decode_responses=False)
        data = r.rpop(name)
        if data is None:
            return f"List '{name}' is empty or does not exist."
        return _decode_popped(data)
    except RedisError as e:
        return f"Error popping value from list '{name}': {str(e)}"


@mcp.tool(annotations=READ_ONLY)
async def lrange(name: str, start: int, stop: int) -> Union[str, List[str]]:
    """Get elements from a Redis list within a specific range.

    Returns:
    str: A JSON string containing the list of elements or an error message.
        An element that is not UTF-8 text is described by its size instead.
    """
    try:
        r = RedisConnectionManager.get_connection()
        try:
            values = r.lrange(name, start, stop)
        except UnicodeDecodeError:
            raw = RedisConnectionManager.get_connection(decode_responses=False)
            values = [_decode_or_describe(v) for v in raw.lrange(name, start, stop)]
        if values:
            return json.dumps(values)
        try:
            populated = r.llen(name) > 0
        except NoPermissionError:
            # The user may run LRANGE but not LLEN: answer as before
            populated = False
        if populated:
            return "[]"
        return f"List '{name}' is empty or does not exist."
    except RedisError as e:
        return f"Error retrieving values from list '{name}': {str(e)}"


@mcp.tool(annotations=READ_ONLY)
async def llen(name: str) -> Union[int, str]:
    """Get the length of a Redis list."""
    try:
        r = RedisConnectionManager.get_connection()
        return r.llen(name)
    except RedisError as e:
        return f"Error retrieving length of list '{name}': {str(e)}"


@mcp.tool(annotations=WRITE_DESTRUCTIVE_NOT_IDEMPOTENT)
async def lrem(name: str, count: int, element: TextValue) -> str:
    """Remove elements from a Redis list.

    Args:
        name: The name of the list
        count: Number of elements to remove (0 = all, positive = from head, negative = from tail)
        element: The element value to remove

    Returns:
        A string indicating the number of elements removed.
    """
    try:
        r = RedisConnectionManager.get_connection()
        removed_count = r.lrem(name, count, element)

        if removed_count == 0:
            return f"Element '{element}' not found in list '{name}' or list does not exist."
        else:
            return f"Removed {removed_count} occurrence(s) of '{element}' from list '{name}'."

    except RedisError as e:
        return f"Error removing element from list '{name}': {str(e)}"
