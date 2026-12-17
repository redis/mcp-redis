from typing import Optional

from redis.exceptions import NoPermissionError, RedisError

from src.common.annotations import (
    READ_ONLY,
    WRITE_DESTRUCTIVE,
)
from src.common.connection import RedisConnectionManager
from src.common.server import mcp
from src.common.validation import check_expiration
from src.tools.hash import _decode_or_describe


# Destructive twice over: ZADD replaces the score of a member that already
# exists, and the optional TTL lands on the whole sorted set.
@mcp.tool(annotations=WRITE_DESTRUCTIVE)
async def zadd(
    key: str, score: float, member: str, expiration: Optional[int] = None
) -> str:
    """Add a member to a Redis sorted set with an optional expiration time.

    Args:
        key (str): The sorted set key.
        score (float): The score of the member.
        member (str): The member to add.
        expiration (int, optional): Expiration time in seconds.

    Returns:
        str: Confirmation message or an error message.
    """
    if error := check_expiration(expiration, "expiration"):
        return error

    try:
        r = RedisConnectionManager.get_connection()
        r.zadd(key, {member: score})
        if expiration:
            r.expire(key, expiration)
        return f"Successfully added {member} to {key} with score {score}" + (
            f" and expiration {expiration} seconds" if expiration else ""
        )
    except RedisError as e:
        return f"Error adding to sorted set {key}: {str(e)}"


@mcp.tool(annotations=READ_ONLY)
async def zrange(key: str, start: int, end: int, with_scores: bool = False) -> str:
    """Retrieve a range of members from a Redis sorted set.

    Args:
        key (str): The sorted set key.
        start (int): The starting index.
        end (int): The ending index.
        with_scores (bool, optional): Whether to include scores in the result.

    Returns:
        str: The sorted set members in the given range or an error message.
        A member that is not UTF-8 text is described by its size instead.
    """
    try:
        r = RedisConnectionManager.get_connection()
        try:
            members = r.zrange(key, start, end, withscores=with_scores)
        except UnicodeDecodeError:
            raw = RedisConnectionManager.get_connection(decode_responses=False)
            raw_members = raw.zrange(key, start, end, withscores=with_scores)
            if with_scores:
                members = [(_decode_or_describe(m), s) for m, s in raw_members]
            else:
                members = [_decode_or_describe(m) for m in raw_members]
        if members:
            return str(members)
        try:
            populated = r.zcard(key) > 0
        except NoPermissionError:
            # The user may run ZRANGE but not ZCARD: answer as before
            populated = False
        if populated:
            return "[]"
        return f"Sorted set {key} is empty or does not exist"
    except RedisError as e:
        return f"Error retrieving sorted set {key}: {str(e)}"


@mcp.tool(annotations=WRITE_DESTRUCTIVE)
async def zrem(key: str, member: str) -> str:
    """Remove a member from a Redis sorted set.

    Args:
        key (str): The sorted set key.
        member (str): The member to remove.

    Returns:
        str: Confirmation message or an error message.
    """
    try:
        r = RedisConnectionManager.get_connection()
        result = r.zrem(key, member)
        return (
            f"Successfully removed {member} from {key}"
            if result
            else f"Member {member} not found in {key}"
        )
    except RedisError as e:
        return f"Error removing from sorted set {key}: {str(e)}"
