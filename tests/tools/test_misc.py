from functools import partial
from unittest.mock import MagicMock, patch

from aiohttp import web
from aiohttp.test_utils import TestServer
import pytest
from redis.cluster import RedisCluster
from redis.exceptions import DataError

import src.tools.misc as misc


@pytest.mark.asyncio
async def test_scan_all_keys_cluster_mode():
    """RedisCluster.scan returns a cursor per node, not a single integer."""
    pages = {
        0: ({"node-a": 7, "node-b": 0}, [b"user:1", b"user:2"]),
        7: ({"node-a": 0}, [b"user:3"]),
    }

    def scan(cursor=0, **kwargs):
        if isinstance(cursor, dict):
            raise DataError("Invalid input of type: 'dict'.")
        return pages[cursor]

    cluster = MagicMock(spec=RedisCluster)
    cluster.scan.side_effect = scan
    # Run redis-py's own cluster iteration on top of the mocked SCAN
    cluster.scan_iter = partial(RedisCluster.scan_iter, cluster)

    with patch.object(
        misc.RedisConnectionManager, "get_connection", return_value=cluster
    ):
        result = await misc.scan_all_keys("user:*")

    assert result == ["user:1", "user:2", "user:3"]


@pytest.mark.asyncio
async def test_scan_keys_cluster_mode_multi_call():
    """Cluster scan_keys returns an opaque string cursor and completes when all nodes finish."""
    node_a = object()
    calls = []

    def execute_command(cmd, cursor, *args, **kwargs):
        assert cmd == "SCAN"
        if isinstance(cursor, dict):
            raise DataError("Invalid input of type: 'dict'.")
        target = kwargs.get("target_nodes")
        calls.append((cursor, target))
        if cursor == 0 and target is None:
            return ({"node-a": 7, "node-b": 0}, [b"user:1", b"user:2"])
        if cursor == 7 and target is node_a:
            return ({"node-a": 0}, [b"user:3"])
        raise AssertionError(
            f"Unexpected SCAN call: cursor={cursor!r}, target={target!r}"
        )

    cluster = MagicMock(spec=RedisCluster)
    cluster.execute_command.side_effect = execute_command
    cluster.scan = partial(RedisCluster.scan, cluster)
    cluster.get_node.side_effect = lambda node_name: (
        node_a if node_name == "node-a" else None
    )

    with patch.object(
        misc.RedisConnectionManager, "get_connection", return_value=cluster
    ):
        page1 = await misc.scan_keys("user:*")
        assert isinstance(page1, dict)
        assert page1["keys"] == ["user:1", "user:2"]
        assert page1["total_scanned"] == 2
        assert page1["scan_complete"] is False
        assert isinstance(page1["cursor"], str)

        # Go through FastMCP's argument handling, as a client would
        _content, structured = await misc.mcp.call_tool(
            "scan_keys", {"pattern": "user:*", "cursor": page1["cursor"]}
        )
        page2 = structured["result"]
        assert page2["keys"] == ["user:3"]
        assert page2["total_scanned"] == 1
        assert page2["scan_complete"] is True
        assert page2["cursor"] == 0

    assert calls == [(0, None), (7, node_a)]
    cluster.get_node.assert_called_once_with(node_name="node-a")


@pytest.mark.asyncio
async def test_scan_keys_cluster_mode_single_call_complete():
    """When all cluster nodes return 0 on the first scan, cursor is 0 and scan_complete is True."""
    cluster = MagicMock(spec=RedisCluster)
    cluster.execute_command.return_value = (
        {"node-a": 0, "node-b": 0},
        [b"user:1"],
    )
    cluster.scan = partial(RedisCluster.scan, cluster)

    with patch.object(
        misc.RedisConnectionManager, "get_connection", return_value=cluster
    ):
        result = await misc.scan_keys("user:*")

    assert result == {
        "cursor": 0,
        "keys": ["user:1"],
        "total_scanned": 1,
        "scan_complete": True,
    }


@pytest.mark.asyncio
async def test_scan_keys_standalone_mode():
    """Standalone scan_keys keeps integer cursors unchanged."""
    client = MagicMock()
    client.scan.side_effect = [
        (42, [b"k1"]),
        (0, [b"k2"]),
    ]

    with patch.object(
        misc.RedisConnectionManager, "get_connection", return_value=client
    ):
        page1 = await misc.scan_keys("k*", count=10)
        assert page1 == {
            "cursor": 42,
            "keys": ["k1"],
            "total_scanned": 1,
            "scan_complete": False,
        }

        _content, structured = await misc.mcp.call_tool(
            "scan_keys", {"pattern": "k*", "count": 10, "cursor": "42"}
        )
        page2 = structured["result"]
        assert page2 == {
            "cursor": 0,
            "keys": ["k2"],
            "total_scanned": 1,
            "scan_complete": True,
        }

    client.scan.assert_called_with(cursor=42, match="k*", count=10)


@pytest.mark.asyncio
async def test_scan_keys_invalid_cluster_cursor():
    """Malformed string cursor returns an error message instead of raising."""
    cluster = MagicMock(spec=RedisCluster)

    with patch.object(
        misc.RedisConnectionManager, "get_connection", return_value=cluster
    ):
        result = await misc.scan_keys("user:*", cursor="not-json")

    assert isinstance(result, str)
    assert "Error scanning keys" in result


@pytest.mark.asyncio
async def test_search_redis_documents_url_not_configured(monkeypatch):
    """Return a clear error if MCP_DOCS_SEARCH_URL is not set for search_redis_documents."""
    monkeypatch.setattr(misc, "MCP_DOCS_SEARCH_URL", "")

    result = await misc.search_redis_documents("What is Redis?")

    assert isinstance(result, dict)
    assert (
        result["error"] == "MCP_DOCS_SEARCH_URL environment variable is not configured"
    )


@pytest.mark.asyncio
async def test_search_redis_documents_empty_question(monkeypatch):
    """Reject empty/whitespace-only questions for search_redis_documents."""
    monkeypatch.setattr(misc, "MCP_DOCS_SEARCH_URL", "https://example.com/docs")

    result = await misc.search_redis_documents("   ")

    assert isinstance(result, dict)
    assert result["error"] == "Question parameter cannot be empty"


@pytest.mark.asyncio
async def test_search_redis_documents_success_json_response(monkeypatch):
    """Return parsed JSON when the docs API responds with JSON for search_redis_documents."""

    class DummyResponse:
        status = 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def json(self):
            return {"results": [{"title": "Redis Intro"}]}

    class DummySession:
        def __init__(self, *_, **__):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        def get(self, *_, **__):  # pragma: no cover - trivial wrapper
            return DummyResponse()

    monkeypatch.setattr(misc, "MCP_DOCS_SEARCH_URL", "https://example.com/docs")
    monkeypatch.setattr(misc.aiohttp, "ClientSession", DummySession)

    result = await misc.search_redis_documents("What is a Redis stream?")

    assert isinstance(result, dict)
    assert result["results"][0]["title"] == "Redis Intro"


@pytest.mark.asyncio
async def test_search_redis_documents_non_json_response(monkeypatch):
    """If the response is not JSON, surface the text content in an error from search_redis_documents."""

    class DummyContentTypeError(Exception):
        pass

    class DummyResponse:
        status = 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def json(self):
            raise DummyContentTypeError("Not JSON")

        async def text(self):
            return "<html>not json</html>"

    class DummySession:
        def __init__(self, *_, **__):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        def get(self, *_, **__):  # pragma: no cover - trivial wrapper
            return DummyResponse()

    monkeypatch.setattr(misc, "MCP_DOCS_SEARCH_URL", "https://example.com/docs")
    # Patch aiohttp.ContentTypeError to our dummy so the except block matches
    monkeypatch.setattr(misc.aiohttp, "ContentTypeError", DummyContentTypeError)
    monkeypatch.setattr(misc.aiohttp, "ClientSession", DummySession)

    result = await misc.search_redis_documents("Explain Redis JSON")

    assert isinstance(result, dict)
    assert "Non-JSON response" in result["error"]
    assert "not json" in result["error"]


@pytest.mark.asyncio
async def test_search_redis_documents_http_client_error(monkeypatch):
    """HTTP client errors from search_redis_documents are caught and returned in an error dict."""

    class DummyClientError(Exception):
        pass

    class ErrorResponse:
        async def __aenter__(self):
            raise DummyClientError("boom")

        async def __aexit__(self, exc_type, exc, tb):
            return False

    class DummySession:
        def __init__(self, *_, **__):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        def get(self, *_, **__):  # pragma: no cover - trivial wrapper
            return ErrorResponse()

    monkeypatch.setattr(misc, "MCP_DOCS_SEARCH_URL", "https://example.com/docs")
    monkeypatch.setattr(misc.aiohttp, "ClientError", DummyClientError)
    monkeypatch.setattr(misc.aiohttp, "ClientSession", DummySession)

    result = await misc.search_redis_documents("What is Redis?")

    assert isinstance(result, dict)
    assert result["error"] == "HTTP client error: boom"


@pytest.mark.asyncio
async def test_search_redis_documents_http_error_status_with_json(monkeypatch):
    """HTTP >=400 with JSON payload should return structured error details."""

    class DummyResponse:
        status = 503

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def json(self):
            return {"error": "upstream unavailable"}

    class DummySession:
        def __init__(self, *_, **__):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        def get(self, *_, **__):
            return DummyResponse()

    monkeypatch.setattr(misc, "MCP_DOCS_SEARCH_URL", "https://example.com/docs")
    monkeypatch.setattr(misc.aiohttp, "ClientSession", DummySession)

    result = await misc.search_redis_documents("What is Redis?")

    assert isinstance(result, dict)
    assert result["error"] == "Docs search request failed with status 503"
    assert result["details"] == {"error": "upstream unavailable"}


@pytest.mark.asyncio
async def test_search_redis_documents_timeout(monkeypatch):
    """Timeouts should return a clear bounded-latency error."""

    class TimeoutResponse:
        async def __aenter__(self):
            raise TimeoutError("timed out")

        async def __aexit__(self, exc_type, exc, tb):
            return False

    class DummySession:
        def __init__(self, *_, **__):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        def get(self, *_, **__):
            return TimeoutResponse()

    monkeypatch.setattr(misc, "MCP_DOCS_SEARCH_URL", "https://example.com/docs")
    monkeypatch.setattr(misc.aiohttp, "ClientSession", DummySession)

    result = await misc.search_redis_documents("What is Redis?")

    assert isinstance(result, dict)
    assert result["error"] == (
        f"Docs search request timed out after {misc.DOCS_SEARCH_TIMEOUT_SECONDS} seconds"
    )


def _clients_for_binary_key():
    """A decoding client that fails on a non-UTF-8 key, and a raw one that returns bytes."""
    decoding = MagicMock()
    decoding.scan.side_effect = UnicodeDecodeError(
        "utf-8", b"\x80", 0, 1, "invalid start byte"
    )
    decoding.scan_iter.side_effect = UnicodeDecodeError(
        "utf-8", b"\x80", 0, 1, "invalid start byte"
    )
    raw = MagicMock()
    raw.scan.return_value = (0, [b"plain", b"bin:\x80\xff"])
    raw.scan_iter.return_value = iter([b"plain", b"bin:\x80\xff"])

    def get_connection(decode_responses=True):
        return decoding if decode_responses else raw

    return get_connection


@pytest.mark.asyncio
async def test_scan_keys_binary_key_name():
    """A key name that is not UTF-8 is returned in a unique hex form."""
    with patch.object(
        misc.RedisConnectionManager,
        "get_connection",
        side_effect=_clients_for_binary_key(),
    ):
        result = await misc.scan_keys()

    assert result == {
        "cursor": 0,
        "keys": ["plain", "<binary key: 62696e3a80ff>"],
        "total_scanned": 2,
        "scan_complete": True,
    }


@pytest.mark.asyncio
async def test_scan_all_keys_binary_key_name():
    """scan_all_keys keeps the other keys when one key name is not UTF-8."""
    with patch.object(
        misc.RedisConnectionManager,
        "get_connection",
        side_effect=_clients_for_binary_key(),
    ):
        result = await misc.scan_all_keys()

    assert result == ["plain", "<binary key: 62696e3a80ff>"]


@pytest.mark.asyncio
async def test_search_redis_documents_http_error_with_invalid_json_body(monkeypatch):
    """HTTP >=400 with application/json Content-Type and invalid JSON keeps status and body."""

    async def bad_gateway(_request):
        return web.Response(
            status=502,
            text="upstream bad gateway",
            content_type="application/json",
        )

    app = web.Application()
    app.router.add_get("/docs", bad_gateway)
    async with TestServer(app) as server:
        monkeypatch.setattr(misc, "MCP_DOCS_SEARCH_URL", str(server.make_url("/docs")))
        result = await misc.search_redis_documents("What is Redis?")

    assert result == {
        "error": "Docs search request failed with status 502: upstream bad gateway"
    }


@pytest.mark.asyncio
async def test_search_redis_documents_ok_with_invalid_json_body(monkeypatch):
    """HTTP 200 with application/json Content-Type and invalid JSON returns Non-JSON error."""

    async def broken_json(_request):
        return web.Response(
            status=200,
            text="{truncated",
            content_type="application/json",
        )

    app = web.Application()
    app.router.add_get("/docs", broken_json)
    async with TestServer(app) as server:
        monkeypatch.setattr(misc, "MCP_DOCS_SEARCH_URL", str(server.make_url("/docs")))
        result = await misc.search_redis_documents("What is Redis?")

    assert result == {"error": "Non-JSON response: {truncated"}
