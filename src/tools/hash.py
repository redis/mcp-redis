from typing import List, Union, Optional

import numpy as np
from redis.exceptions import RedisError

from src.common.annotations import READ_ONLY, WRITE_DESTRUCTIVE
from src.common.connection import RedisConnectionManager
from src.common.server import mcp
from src.common.validation import TextValue, check_expiration


def _decode_or_describe(data: bytes) -> str:
    """Decode bytes as UTF-8, or describe them if they are not text."""
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        return f"<binary value: {len(data)} bytes>"


def _decode_or_describe_name(data: bytes) -> str:
    """Decode a field name as UTF-8, or give it a unique hex form.

    The size alone would map names of equal length to the same dict key.
    """
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        return f"<binary field: {data.hex()}>"


# Destructive: HSET replaces the value of a field that already exists.
@mcp.tool(annotations=WRITE_DESTRUCTIVE)
async def hset(
    name: str, key: str, value: TextValue, expire_seconds: Optional[int] = None
) -> str:
    """Set a field in a hash stored at key with an optional expiration time.

    Args:
        name: The Redis hash key.
        key: The field name inside the hash.
        value: The value to set.
        expire_seconds: Optional; time in seconds after which the key should expire.

    Returns:
        A success message or an error message.
    """
    if error := check_expiration(expire_seconds, "expire_seconds"):
        return error

    try:
        r = RedisConnectionManager.get_connection()
        r.hset(name, key, str(value))

        # EXPIRE with 0 deletes the key, so treat 0 as "no expiration"
        # (as lpush, rpush, zadd and xadd already do).
        if expire_seconds:
            r.expire(name, expire_seconds)

        return f"Field '{key}' set successfully in hash '{name}'." + (
            f" Expires in {expire_seconds} seconds." if expire_seconds else ""
        )
    except RedisError as e:
        return f"Error setting field '{key}' in hash '{name}': {str(e)}"


@mcp.tool(annotations=READ_ONLY)
async def hget(name: str, key: str) -> str:
    """Get the value of a field in a Redis hash.

    Args:
        name: The Redis hash key.
        key: The field name inside the hash.

    Returns:
        The field value or an error message. A value that is not UTF-8 text
        (such as a stored vector) is described by its size instead.
    """
    try:
        r = RedisConnectionManager.get_connection()
        try:
            value = r.hget(name, key)
        except UnicodeDecodeError:
            raw = RedisConnectionManager.get_connection(decode_responses=False)
            data = raw.hget(name, key)
            value = _decode_or_describe(data) if data is not None else None
        return (
            value if value is not None else f"Field '{key}' not found in hash '{name}'."
        )
    except RedisError as e:
        return f"Error getting field '{key}' from hash '{name}': {str(e)}"


@mcp.tool(annotations=WRITE_DESTRUCTIVE)
async def hdel(name: str, key: str) -> str:
    """Delete a field from a Redis hash.

    Args:
        name: The Redis hash key.
        key: The field name inside the hash.

    Returns:
        A success message or an error message.
    """
    try:
        r = RedisConnectionManager.get_connection()
        deleted = r.hdel(name, key)
        return (
            f"Field '{key}' deleted from hash '{name}'."
            if deleted
            else f"Field '{key}' not found in hash '{name}'."
        )
    except RedisError as e:
        return f"Error deleting field '{key}' from hash '{name}': {str(e)}"


@mcp.tool(annotations=READ_ONLY)
async def hgetall(name: str) -> dict:
    """Get all fields and values from a Redis hash.

    Args:
        name: The Redis hash key.

    Returns:
        A dictionary of field-value pairs or an error message. A value that is
        not UTF-8 text (such as a stored vector) is described by its size instead.
    """
    try:
        r = RedisConnectionManager.get_connection()
        try:
            hash_data = r.hgetall(name)
        except UnicodeDecodeError:
            raw = RedisConnectionManager.get_connection(decode_responses=False)
            hash_data = {
                _decode_or_describe_name(k): _decode_or_describe(v)
                for k, v in raw.hgetall(name).items()
            }
        return (
            {k: v for k, v in hash_data.items()}
            if hash_data
            else f"Hash '{name}' is empty or does not exist."
        )
    except RedisError as e:
        return f"Error getting all fields from hash '{name}': {str(e)}"


@mcp.tool(annotations=READ_ONLY)
async def hexists(name: str, key: str) -> Union[bool, str]:
    """Check if a field exists in a Redis hash.

    Args:
        name: The Redis hash key.
        key: The field name inside the hash.

    Returns:
        True if the field exists, False otherwise.
    """
    try:
        r = RedisConnectionManager.get_connection()
        return r.hexists(name, key)
    except RedisError as e:
        return f"Error checking existence of field '{key}' in hash '{name}': {str(e)}"


@mcp.tool(annotations=WRITE_DESTRUCTIVE)
async def set_vector_in_hash(
    name: str, vector: List[float], vector_field: str = "vector"
) -> Union[bool, str]:
    """Store a vector as a field in a Redis hash.

    Args:
        name: The Redis hash key.
        vector_field: The field name inside the hash. Unless specifically required, use the default field name
        vector: The vector (list of numbers) to store in the hash.

    Returns:
        True if the vector was successfully stored, False otherwise.
    """
    try:
        r = RedisConnectionManager.get_connection()

        # Convert the vector to a NumPy array, then to a binary blob using np.float32
        vector_array = np.array(vector, dtype=np.float32)
        binary_blob = vector_array.tobytes()

        r.hset(name, vector_field, binary_blob)
        return True
    except RedisError as e:
        return f"Error storing vector in hash '{name}' with field '{vector_field}': {str(e)}"


@mcp.tool(annotations=READ_ONLY)
async def get_vector_from_hash(name: str, vector_field: str = "vector"):
    """Retrieve a vector from a Redis hash and convert it back from binary blob.

    Args:
        name: The Redis hash key.
        vector_field: The field name inside the hash. Unless specifically required, use the default field name

    Returns:
        The vector as a list of floats, or an error message if retrieval fails.
    """
    try:
        r = RedisConnectionManager.get_connection(decode_responses=False)

        # Retrieve the binary blob stored in the hash
        binary_blob = r.hget(name, vector_field)

        if binary_blob is None:
            return f"Field '{vector_field}' not found in hash '{name}'."

        itemsize = np.dtype(np.float32).itemsize
        if len(binary_blob) % itemsize != 0:
            return (
                f"Field '{vector_field}' in hash '{name}' is not a valid float32 vector: "
                f"{len(binary_blob)} bytes is not a multiple of {itemsize}."
            )

        # Convert the binary blob back to a NumPy array (assuming it's stored as float32)
        vector_array = np.frombuffer(binary_blob, dtype=np.float32)
        return vector_array.tolist()

    except RedisError as e:
        return f"Error retrieving vector field '{vector_field}' from hash '{name}': {str(e)}"
