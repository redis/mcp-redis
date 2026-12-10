from typing import Union, List, Optional

from redis.exceptions import RedisError

from src.common.annotations import (
    READ_ONLY,
    WRITE_DESTRUCTIVE,
)
from src.common.connection import RedisConnectionManager
from src.common.server import mcp
from src.common.validation import check_expiration
from src.tools.hash import _decode_or_describe


# Destructive through `expire`: adding a member is additive, but the optional
# TTL lands on the whole set.
@mcp.tool(annotations=WRITE_DESTRUCTIVE)
async def sadd(name: str, value: str, expire_seconds: Optional[int] = None) -> str:
    """Add a value to a Redis set with an optional expiration time.

    Args:
        name: The Redis set key.
        value: The value to add to the set.
        expire_seconds: Optional; time in seconds after which the set should expire.

    Returns:
        A success message or an error message.
    """
    if error := check_expiration(expire_seconds, "expire_seconds"):
        return error

    try:
        r = RedisConnectionManager.get_connection()
        r.sadd(name, value)

        # EXPIRE with 0 deletes the key, so treat 0 as "no expiration"
        # (as lpush, rpush, zadd and xadd already do).
        if expire_seconds:
            r.expire(name, expire_seconds)

        return f"Value '{value}' added successfully to set '{name}'." + (
            f" Expires in {expire_seconds} seconds." if expire_seconds else ""
        )
    except RedisError as e:
        return f"Error adding value '{value}' to set '{name}': {str(e)}"


@mcp.tool(annotations=WRITE_DESTRUCTIVE)
async def srem(name: str, value: str) -> str:
    """Remove a value from a Redis set.

    Args:
        name: The Redis set key.
        value: The value to remove from the set.

    Returns:
        A success message or an error message.
    """
    try:
        r = RedisConnectionManager.get_connection()
        removed = r.srem(name, value)
        return (
            f"Value '{value}' removed from set '{name}'."
            if removed
            else f"Value '{value}' not found in set '{name}'."
        )
    except RedisError as e:
        return f"Error removing value '{value}' from set '{name}': {str(e)}"


@mcp.tool(annotations=READ_ONLY)
async def smembers(name: str) -> Union[str, List[str]]:
    """Get all members of a Redis set.

    Args:
        name: The Redis set key.

    Returns:
        A list of values in the set or an error message. A value that is not
        UTF-8 text is described by its size instead.
    """
    try:
        r = RedisConnectionManager.get_connection()
        try:
            members = r.smembers(name)
        except UnicodeDecodeError:
            raw = RedisConnectionManager.get_connection(decode_responses=False)
            members = [_decode_or_describe(m) for m in raw.smembers(name)]
        return list(members) if members else f"Set '{name}' is empty or does not exist."
    except RedisError as e:
        return f"Error retrieving members of set '{name}': {str(e)}"
