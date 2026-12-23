import asyncio
import base64
import json
from typing import Any, Dict, Union, List
import aiohttp

from redis.exceptions import RedisError

from src.common.annotations import (
    READ_ONLY,
    READ_ONLY_OPEN_WORLD,
    WRITE_DESTRUCTIVE,
    WRITE_DESTRUCTIVE_NOT_IDEMPOTENT,
)
from src.common.connection import RedisConnectionManager
from src.common.server import mcp
from src.common.config import MCP_DOCS_SEARCH_URL
from src.version import __version__

DOCS_SEARCH_TIMEOUT_SECONDS = 10


@mcp.tool(annotations=WRITE_DESTRUCTIVE)
async def delete(key: str) -> str:
    """Delete a Redis key.

    Args:
        key (str): The key to delete.

    Returns:
        str: Confirmation message or an error message.
    """
    try:
        r = RedisConnectionManager.get_connection()
        result = r.delete(key)
        return f"Successfully deleted {key}" if result else f"Key {key} not found"
    except RedisError as e:
        return f"Error deleting key {key}: {str(e)}"


@mcp.tool(annotations=READ_ONLY)
async def type(key: str) -> Dict[str, Any]:
    """Returns the type of the value stored at key and the key's remaining time to live.

    Args:
        key (str): The key to check.

    Returns:
        dict: The key, its type ("none" when the key doesn't exist) and its time
        to live in seconds (-1 if the key has no expiration, -2 if it doesn't exist).
    """
    try:
        r = RedisConnectionManager.get_connection()
        key_type = r.type(key)
        info = {"key": key, "type": key_type, "ttl": r.ttl(key)}

        return info
    except RedisError as e:
        return {"error": str(e)}


# Destructive: the key is removed once the TTL elapses, and an
# existing TTL is replaced.
@mcp.tool(annotations=WRITE_DESTRUCTIVE)
async def expire(name: str, expire_seconds: int) -> str:
    """Set an expiration time for a Redis key.

    Args:
        name: The Redis key.
        expire_seconds: Time in seconds after which the key should expire.

    Returns:
        A success message or an error message.
    """
    # Redis deletes the key at once for a timeout of 0 or less, so the
    # success message below would be wrong. Removing a key is `delete`'s job.
    if expire_seconds <= 0:
        return (
            f"expire_seconds must be positive (got {expire_seconds}): Redis would "
            f"delete '{name}' at once. Use delete to remove a key."
        )

    try:
        r = RedisConnectionManager.get_connection()
        success = r.expire(name, expire_seconds)
        return (
            f"Expiration set to {expire_seconds} seconds for '{name}'."
            if success
            else f"Key '{name}' does not exist."
        )
    except RedisError as e:
        return f"Error setting expiration for key '{name}': {str(e)}"


# Destructive twice over: it overwrites new_key and, once the source
# is gone, a second call cannot repeat the first.
@mcp.tool(annotations=WRITE_DESTRUCTIVE_NOT_IDEMPOTENT)
async def rename(old_key: str, new_key: str) -> Dict[str, Any]:
    """
    Renames a Redis key from old_key to new_key.

    Args:
        old_key (str): The current name of the Redis key to rename.
        new_key (str): The new name to assign to the key.

    Returns:
        Dict[str, Any]: A dictionary containing the result of the operation.
            On success: {"status": "success", "message": "..."}
            On error: {"error": "..."}
    """
    try:
        r = RedisConnectionManager.get_connection()

        # Check if the old key exists
        if not r.exists(old_key):
            return {"error": f"Key '{old_key}' does not exist."}

        # Rename the key
        r.rename(old_key, new_key)
        return {
            "status": "success",
            "message": f"Renamed key '{old_key}' to '{new_key}'",
        }

    except RedisError as e:
        return {"error": str(e)}


def _decode_key(key: Union[bytes, str]) -> str:
    """Decode a key name as UTF-8, or give a key that is not text a unique hex form."""
    if not isinstance(key, bytes):
        return key
    try:
        return key.decode("utf-8")
    except UnicodeDecodeError:
        return f"<binary key: {key.hex()}>"


def _encode_cluster_cursor(pending: Dict[str, int]) -> str:
    # Must not be valid JSON: FastMCP would decode it into a dict and reject it
    return base64.urlsafe_b64encode(json.dumps(pending).encode()).decode()


@mcp.tool(annotations=READ_ONLY)
async def scan_keys(
    pattern: str = "*", count: int = 100, cursor: Union[int, str] = 0
) -> Union[str, Dict[str, Any]]:
    """
    Scan keys in the Redis database using the SCAN command (non-blocking, production-safe).

    ⚠️  IMPORTANT: This returns PARTIAL results from one iteration. Use scan_all_keys()
    to get ALL matching keys, or call this function multiple times with the returned cursor
    until cursor becomes 0.

    The SCAN command iterates through the keyspace in small chunks, making it safe to use
    on large databases without blocking other operations.

    Args:
        pattern: Pattern to match keys against (default is "*" for all keys).
                Common patterns: "user:*", "cache:*", "*:123", etc.
        count: Hint for the number of keys to return per iteration (default 100).
               Redis may return more or fewer keys than this hint.
        cursor: The cursor position to start scanning from (0 to start from beginning).
                To continue scanning, pass the cursor value returned from the previous call
                (an integer in standalone mode, or an opaque string in cluster mode).

    Returns:
        A dictionary containing:
        - 'cursor': Next cursor position (0 means scan is complete; opaque string in cluster mode)
        - 'keys': List of keys found in this iteration (PARTIAL RESULTS)
        - 'total_scanned': Number of keys returned in this batch
        - 'scan_complete': Boolean indicating if scan is finished
        Or an error message if something goes wrong.

    Example usage:
        First call: scan_keys("user:*") -> returns cursor=1234, keys=[...], scan_complete=False
        Next call: scan_keys("user:*", cursor=1234) -> continues from where it left off
        Final call: returns cursor=0, scan_complete=True when done
    """
    try:
        # Scan through the raw client: the decoding one raises UnicodeDecodeError
        # as soon as a batch holds a key name that is not UTF-8.
        r = RedisConnectionManager.get_connection(decode_responses=False)

        if isinstance(cursor, str):
            try:
                # Numeric strings are plain cursors, anything else is a cluster cursor
                parsed = json.loads(
                    cursor if cursor.isdigit() else base64.urlsafe_b64decode(cursor)
                )
            except ValueError:
                return f"Error scanning keys with pattern '{pattern}': invalid cursor"

            if isinstance(parsed, int) and not isinstance(parsed, bool):
                next_cursor, keys = r.scan(cursor=parsed, match=pattern, count=count)
                if isinstance(next_cursor, dict):
                    pending = {
                        node: cur for node, cur in next_cursor.items() if cur != 0
                    }
                    next_cursor = _encode_cluster_cursor(pending) if pending else 0
                    scan_complete = not pending
                else:
                    scan_complete = next_cursor == 0
            elif isinstance(parsed, dict) and all(
                isinstance(k, str) and isinstance(v, int) and not isinstance(v, bool)
                for k, v in parsed.items()
            ):
                if not hasattr(r, "get_node"):
                    return f"Error scanning keys with pattern '{pattern}': cluster cursor is only valid in cluster mode"

                keys = []
                pending = {}
                for node_name, node_cursor in parsed.items():
                    if node_cursor == 0:
                        continue
                    node = r.get_node(node_name=node_name)
                    if node is None:
                        return f"Error scanning keys with pattern '{pattern}': cluster node '{node_name}' not found"
                    cur, node_keys = r.scan(
                        cursor=node_cursor,
                        match=pattern,
                        count=count,
                        target_nodes=node,
                    )
                    keys.extend(node_keys)
                    next_node_cursor = cur[node_name] if isinstance(cur, dict) else cur
                    if next_node_cursor != 0:
                        pending[node_name] = next_node_cursor

                next_cursor = _encode_cluster_cursor(pending) if pending else 0
                scan_complete = not pending
            else:
                return f"Error scanning keys with pattern '{pattern}': invalid cursor"
        else:
            next_cursor, keys = r.scan(cursor=cursor, match=pattern, count=count)
            if isinstance(next_cursor, dict):
                pending = {node: cur for node, cur in next_cursor.items() if cur != 0}
                next_cursor = _encode_cluster_cursor(pending) if pending else 0
                scan_complete = not pending
            else:
                scan_complete = next_cursor == 0

        # Convert bytes to strings if needed
        decoded_keys = [_decode_key(key) for key in keys]

        return {
            "cursor": next_cursor,
            "keys": decoded_keys,
            "total_scanned": len(decoded_keys),
            "scan_complete": scan_complete,
        }
    except RedisError as e:
        return f"Error scanning keys with pattern '{pattern}': {str(e)}"


@mcp.tool(annotations=READ_ONLY)
async def scan_all_keys(
    pattern: str = "*", batch_size: int = 100
) -> Union[str, List[str]]:
    """
    Scan and return ALL keys matching a pattern using multiple SCAN iterations.

    This function automatically handles the SCAN cursor iteration to collect all matching keys.
    It's safer than KEYS * for large databases but will still collect all results in memory.

    ⚠️  WARNING: With very large datasets (millions of keys), this may consume significant memory.
    For large-scale operations, consider using scan_keys() with manual iteration instead.

    Args:
        pattern: Pattern to match keys against (default is "*" for all keys).
        batch_size: Number of keys to scan per iteration (default 100).

    Returns:
        A list of all keys matching the pattern or an error message.
    """
    try:
        # Raw client: the decoding one fails on a key name that is not UTF-8
        r = RedisConnectionManager.get_connection(decode_responses=False)

        # scan_iter handles the cursor, including the per-node cursors in cluster mode.
        # SCAN may return a key more than once, for example when the keyspace shrinks
        # during the scan, so drop the repeated ones.
        keys = dict.fromkeys(r.scan_iter(match=pattern, count=batch_size))
        all_keys = [_decode_key(key) for key in keys]

        return all_keys
    except RedisError as e:
        return f"Error scanning all keys with pattern '{pattern}': {str(e)}"


# Open-world: this one does not talk to the configured Redis instance. It is
# an HTTP request to the docs service at MCP_DOCS_SEARCH_URL, which is a web
# search in the sense the hint is about.
@mcp.tool(annotations=READ_ONLY_OPEN_WORLD)
async def search_redis_documents(
    question: str,
) -> Union[List[Dict[str, Any]], Dict[str, Any]]:
    """Search Redis documentation and knowledge base to learn about Redis concepts and use cases.

    This tool exposes updated and curated documentation, and must be invoked every time the user wants to learn more in areas including:

    **Common Use Cases:**
    - Session Management: User session storage and management
    - Caching: Application-level and database query caching
    - Rate Limiting: API throttling and request limiting
    - Leaderboards: Gaming and ranking systems
    - Semantic Search: AI-powered similarity search
    - Agentic Workflows: AI agent state and memory management
    - RAG (Retrieval-Augmented Generation): Vector storage for AI applications
    - Real-time Analytics: Counters, metrics, and time-series data
    - Message Queues: Task queues and job processing
    - Geospatial: Location-based queries and proximity search

    Args:
        question: The question about Redis concepts, data structures, features, or use cases

    Returns:
        Union[List[Dict[str, Any]], Dict[str, Any]]: A list of documentation results from the API, or a dict with an error message.
    """
    if not MCP_DOCS_SEARCH_URL:
        return {"error": "MCP_DOCS_SEARCH_URL environment variable is not configured"}

    if not question.strip():
        return {"error": "Question parameter cannot be empty"}

    try:
        headers = {
            "Accept": "application/json",
            "User-Agent": f"Redis-MCP-Server/{__version__}",
        }
        timeout = aiohttp.ClientTimeout(total=DOCS_SEARCH_TIMEOUT_SECONDS)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(
                url=MCP_DOCS_SEARCH_URL, params={"q": question}, headers=headers
            ) as response:
                if response.status >= 400:
                    try:
                        error_payload = await response.json()
                        return {
                            "error": f"Docs search request failed with status {response.status}",
                            "details": error_payload,
                        }
                    except aiohttp.ContentTypeError:
                        text_content = await response.text()
                        return {
                            "error": f"Docs search request failed with status {response.status}: {text_content}"
                        }

                # Try to parse JSON response
                try:
                    result = await response.json()
                    return result
                except aiohttp.ContentTypeError:
                    # If not JSON, return text content
                    text_content = await response.text()
                    return {"error": f"Non-JSON response: {text_content}"}

    except (asyncio.TimeoutError, TimeoutError):
        return {
            "error": f"Docs search request timed out after {DOCS_SEARCH_TIMEOUT_SECONDS} seconds"
        }
    except aiohttp.ClientError as e:
        return {"error": f"HTTP client error: {str(e)}"}
    except Exception as e:
        return {"error": f"Unexpected error calling docs API: {str(e)}"}
