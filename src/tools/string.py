import json
from typing import Union, Optional

from redis.exceptions import RedisError
from redis import Redis

from src.common.annotations import READ_ONLY, WRITE_DESTRUCTIVE
from src.common.connection import RedisConnectionManager
from src.common.server import mcp
from src.common.validation import StringValue
from src.tools.hash import _decode_or_describe


# Destructive: SET replaces whatever the key already held.
@mcp.tool(annotations=WRITE_DESTRUCTIVE)
async def set(
    key: str,
    value: StringValue,
    expiration: Optional[int] = None,
) -> str:
    """Set a Redis string value with an optional expiration time.

    Args:
        key (str): The key to set.
        value (str, bytes, int, float, dict): The value to store.
        expiration (int, optional): Expiration time in seconds.

    Returns:
        str: Confirmation message or an error message.
    """
    if isinstance(value, bytes):
        encoded_value = value
    elif isinstance(value, dict):
        encoded_value = json.dumps(value)
    else:
        encoded_value = str(value)

    if isinstance(encoded_value, str):
        encoded_value = encoded_value.encode("utf-8")

    try:
        r: Redis = RedisConnectionManager.get_connection()
        if expiration:
            r.setex(key, expiration, encoded_value)
        else:
            r.set(key, encoded_value)

        return f"Successfully set {key}" + (
            f" with expiration {expiration} seconds" if expiration else ""
        )
    except RedisError as e:
        return f"Error setting key {key}: {str(e)}"


@mcp.tool(annotations=READ_ONLY)
async def get(key: str) -> Union[str, bytes]:
    """Get a Redis string value.

    Args:
        key (str): The key to retrieve.

    Returns:
        str, bytes: The stored value or an error message. A value that is not
        UTF-8 text (such as a stored vector) is described by its size instead.
    """
    try:
        r: Redis = RedisConnectionManager.get_connection()
        try:
            value = r.get(key)
        except UnicodeDecodeError:
            raw = RedisConnectionManager.get_connection(decode_responses=False)
            data = raw.get(key)
            value = _decode_or_describe(data) if data is not None else None

        if value is None:
            return f"Key {key} does not exist"

        if isinstance(value, bytes):
            try:
                text = value.decode("utf-8")
                return text
            except UnicodeDecodeError:
                return value

        return value
    except RedisError as e:
        return f"Error retrieving key {key}: {str(e)}"
