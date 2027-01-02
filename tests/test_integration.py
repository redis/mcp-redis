"""
Integration tests for Redis MCP Server.

These tests actually start the MCP server process and verify it can handle real requests.
"""

import json
import socket
import threading
import subprocess
import sys
import time
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from uuid import uuid4

import pytest


def _redis_available():
    """Check if Redis is available for testing."""
    try:
        import redis

        r = redis.Redis(host="localhost", port=6379, decode_responses=True)
        r.ping()
        return True
    except Exception:
        return False


@pytest.mark.integration
async def test_xautoclaim_consumer_handoff(monkeypatch):
    """A replacement worker can claim and acknowledge another worker's pending job."""
    from redis import Redis
    from src.common.connection import RedisConnectionManager
    from src.common.server import mcp, load_tools

    if not _redis_available():
        pytest.skip("requires a local Redis server")
    with Redis(host="localhost", port=6379) as client:
        version = client.info("server")["redis_version"].split(".")
        if tuple(map(int, version[:2])) < (6, 2):
            pytest.skip("XAUTOCLAIM requires Redis 6.2+")

        load_tools()
        monkeypatch.setattr(
            RedisConnectionManager, "get_connection", lambda **kw: client
        )
        monkeypatch.setattr(
            RedisConnectionManager, "get_claim_connection", lambda: client
        )
        key = f"test:xautoclaim:{uuid4().hex}"
        try:
            entry_id = client.xadd(key, {"job": "index"}).decode()
            client.xgroup_create(key, "workers", id="0-0")
            client.xreadgroup("workers", "original", {key: ">"})
            _, page = await mcp.call_tool(
                "xautoclaim",
                {
                    "key": key,
                    "group_name": "workers",
                    "consumer_name": "replacement",
                    "min_idle_ms": 0,
                },
            )
            assert page["entries"] == [{"id": entry_id, "fields": {"job": "index"}}]
            pending = client.xpending_range(key, "workers", "-", "+", 1)
            assert pending[0]["consumer"] == b"replacement"
            await mcp.call_tool(
                "xack", {"key": key, "group_name": "workers", "entry_ids": [entry_id]}
            )
            assert client.xpending(key, "workers")["pending"] == 0
        finally:
            client.delete(key)


def _create_server_process(project_root):
    """Create a server process with proper encoding for cross-platform compatibility."""
    return subprocess.Popen(
        [sys.executable, "-m", "src.main"],
        cwd=project_root,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",  # Replace invalid characters instead of failing
        env={"REDIS_HOST": "localhost", "REDIS_PORT": "6379", **dict(os.environ)},
    )


def _free_port():
    """Ask the OS for a port nothing is listening on."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.mark.integration
class TestStreamableHTTPIntegration:
    """Start the actual server over streamable HTTP and talk to it as a client."""

    @staticmethod
    def _start(env):
        """Start the server with `env` and wait for it to listen. Returns the
        process and the URL of its MCP endpoint."""
        project_root = Path(__file__).parent.parent
        port = _free_port()
        process = subprocess.Popen(
            [sys.executable, "-m", "src.main"],
            cwd=project_root,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env={
                **dict(os.environ),
                "MCP_TRANSPORT": "streamable-http",
                "MCP_HTTP_HOST": "127.0.0.1",
                "MCP_HTTP_PORT": str(port),
                **env,
            },
        )

        # Wait until the port accepts connections
        deadline = time.time() + 30
        while time.time() < deadline:
            assert process.poll() is None, "Server process exited during startup"
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.5).close()
                break
            except OSError:
                time.sleep(0.2)
        else:
            process.kill()
            pytest.fail("Server did not start listening in time")

        return process, f"http://127.0.0.1:{port}/mcp"

    @staticmethod
    def _stop(process):
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()

    @pytest.fixture
    def http_server(self):
        process, url = self._start({})
        yield url
        self._stop(process)

    @pytest.fixture
    def http_server_with_token(self):
        # Listening on every address is the case a token is required for
        process, url = self._start(
            {"MCP_HTTP_HOST": "0.0.0.0", "MCP_HTTP_AUTH_TOKEN": "s3cret"}
        )
        yield url
        self._stop(process)

    async def test_client_can_initialize_and_list_tools(self, http_server):
        from mcp import ClientSession
        from mcp.client.streamable_http import streamablehttp_client

        async with streamablehttp_client(http_server) as (read, write, _):
            async with ClientSession(read, write) as session:
                result = await session.initialize()
                tools = await session.list_tools()

        assert result.serverInfo.name == "Redis MCP Server"
        tool_names = {tool.name for tool in tools.tools}
        assert {"get", "set", "delete", "scan_keys"} <= tool_names

    async def test_client_with_the_token_can_list_tools(self, http_server_with_token):
        from mcp import ClientSession
        from mcp.client.streamable_http import streamablehttp_client

        async with streamablehttp_client(
            http_server_with_token, headers={"Authorization": "Bearer s3cret"}
        ) as (read, write, _):
            async with ClientSession(read, write) as session:
                await session.initialize()
                tools = await session.list_tools()

        assert "get" in {tool.name for tool in tools.tools}

    @pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong"}])
    def test_request_without_the_token_is_refused(
        self, http_server_with_token, headers
    ):
        import httpx

        response = httpx.post(
            http_server_with_token,
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
            headers={
                "Accept": "application/json, text/event-stream",
                "Content-Type": "application/json",
                **headers,
            },
        )

        assert response.status_code == 401

    def test_does_not_start_on_other_host_without_token(self):
        """Listening beyond loopback with no token would leave the tools open
        to anyone who can reach the address, so the server exits instead."""
        project_root = Path(__file__).parent.parent
        env = {
            **dict(os.environ),
            "MCP_TRANSPORT": "streamable-http",
            "MCP_HTTP_HOST": "0.0.0.0",
            "MCP_HTTP_PORT": str(_free_port()),
        }
        env.pop("MCP_HTTP_AUTH_TOKEN", None)

        result = subprocess.run(
            [sys.executable, "-m", "src.main"],
            cwd=project_root,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=30,
            env=env,
        )

        assert result.returncode != 0
        assert "without a token" in result.stderr


@pytest.mark.integration
class TestMCPServerIntegration:
    """Integration tests that start the actual MCP server."""

    @pytest.fixture
    def server_process(self):
        """Start the MCP server process for testing."""
        # Get the project root directory
        project_root = Path(__file__).parent.parent

        # Start the server process with proper encoding for cross-platform compatibility
        process = _create_server_process(project_root)

        # Give the server a moment to start
        time.sleep(1)

        yield process

        # Clean up
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()

    def test_server_starts_successfully(self, server_process):
        """Test that the MCP server starts without crashing."""
        # Check if process is still running
        assert server_process.poll() is None, "Server process should be running"

        # Check for startup message in stderr
        # Note: MCP servers typically output startup info to stderr
        time.sleep(0.5)  # Give time for startup message

        # The server should still be running
        assert server_process.poll() is None

    def test_server_handles_unicode_on_windows(self, server_process):
        """Test that the server handles Unicode properly on Windows."""
        # This test specifically addresses the Windows Unicode decode error
        # Check if process is still running
        assert server_process.poll() is None, "Server process should be running"

        # Try to read any available output without blocking
        # This should not cause a UnicodeDecodeError on Windows
        try:
            # Use a short timeout to avoid blocking
            import select
            import sys

            if sys.platform == "win32":
                # On Windows, we can't use select, so just check if process is alive
                time.sleep(0.1)
                assert server_process.poll() is None
            else:
                # On Unix-like systems, we can use select
                ready, _, _ = select.select([server_process.stdout], [], [], 0.1)
                # If there's output available, try to read it
                if ready:
                    try:
                        server_process.stdout.read(1)  # Read just one character
                        # If we get here, Unicode handling is working
                        assert True
                    except UnicodeDecodeError:
                        pytest.fail("Unicode decode error occurred")

        except Exception:
            # If any other error occurs, that's fine - we're just testing Unicode handling
            pass

        # Main assertion: process should still be running
        assert server_process.poll() is None

    def test_server_responds_to_initialize_request(self, server_process):
        """Test that the server responds to MCP initialize request."""
        # MCP initialize request
        initialize_request = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "test-client", "version": "1.0.0"},
            },
        }

        # Send the request
        request_json = json.dumps(initialize_request) + "\n"
        server_process.stdin.write(request_json)
        server_process.stdin.flush()

        # Read the response
        response_line = server_process.stdout.readline()
        assert response_line.strip(), "Server should respond to initialize request"

        # Parse the response
        try:
            response = json.loads(response_line)
            assert response.get("jsonrpc") == "2.0"
            assert response.get("id") == 1
            assert "result" in response
        except json.JSONDecodeError:
            pytest.fail(f"Invalid JSON response: {response_line}")

    def test_server_lists_tools(self, server_process):
        """Test that the server can list available tools."""
        # First initialize
        initialize_request = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "test-client", "version": "1.0.0"},
            },
        }

        server_process.stdin.write(json.dumps(initialize_request) + "\n")
        server_process.stdin.flush()
        server_process.stdout.readline()  # Read initialize response

        # Send initialized notification
        initialized_notification = {
            "jsonrpc": "2.0",
            "method": "notifications/initialized",
        }
        server_process.stdin.write(json.dumps(initialized_notification) + "\n")
        server_process.stdin.flush()

        # Request tools list
        tools_request = {"jsonrpc": "2.0", "id": 2, "method": "tools/list"}

        server_process.stdin.write(json.dumps(tools_request) + "\n")
        server_process.stdin.flush()

        # Read the response
        response_line = server_process.stdout.readline()
        response = json.loads(response_line)

        assert response.get("jsonrpc") == "2.0"
        assert response.get("id") == 2
        assert "result" in response
        assert "tools" in response["result"]

        # Verify we have some Redis tools
        tools = response["result"]["tools"]
        tool_names = [tool["name"] for tool in tools]

        # Should have basic Redis operations
        expected_tools = [
            "hset",
            "hget",
            "hdel",
            "hgetall",
            "hexists",
            "hybrid_search",
            "set_vector_in_hash",
            "get_vector_from_hash",
            "json_set",
            "json_get",
            "json_del",
            "lpush",
            "rpush",
            "lpop",
            "rpop",
            "lrange",
            "llen",
            "delete",
            "type",
            "expire",
            "rename",
            "scan_keys",
            "scan_all_keys",
            "search_redis_documents",
            "publish",
            "psubscribe",
            "read_messages",
            "subscribe",
            "unsubscribe",
            "get_indexes",
            "get_index_info",
            "get_indexed_keys_number",
            "create_vector_index_hash",
            "vector_search_hash",
            "dbsize",
            "info",
            "client_list",
            "sadd",
            "srem",
            "smembers",
            "zadd",
            "zrange",
            "zrem",
            "xadd",
            "xgroup_create",
            "xgroup_destroy",
            "xinfo_groups",
            "xreadgroup",
            "xautoclaim",
            "xack",
            "xrange",
            "xdel",
            "set",
            "get",
            "lrem",
        ]
        for tool in tool_names:
            assert tool in expected_tools, (
                f"Expected tool '{tool}' not found in {tool_names}"
            )

    def test_server_tool_count_and_names(self, server_process):
        """Test that the server registers the correct number of tools with expected names."""
        # Initialize the server
        self._initialize_server(server_process)

        # Request tools list
        tools_request = {"jsonrpc": "2.0", "id": 3, "method": "tools/list"}

        server_process.stdin.write(json.dumps(tools_request) + "\n")
        server_process.stdin.flush()

        # Read the response
        response_line = server_process.stdout.readline()
        response = json.loads(response_line)

        assert response.get("jsonrpc") == "2.0"
        assert response.get("id") == 3
        assert "result" in response
        assert "tools" in response["result"]

        tools = response["result"]["tools"]
        tool_names = [tool["name"] for tool in tools]

        # Expected tool count (based on @mcp.tool() decorators in codebase)
        expected_tool_count = 55
        assert len(tools) == expected_tool_count, (
            f"Expected {expected_tool_count} tools, but got {len(tools)}"
        )

        # Expected tool names (alphabetically sorted for easier verification)
        expected_tools = [
            "client_list",
            "create_vector_index_hash",
            "dbsize",
            "delete",
            "expire",
            "get",
            "get_index_info",
            "get_indexed_keys_number",
            "get_indexes",
            "get_vector_from_hash",
            "hdel",
            "hexists",
            "hget",
            "hgetall",
            "hset",
            "hybrid_search",
            "info",
            "json_del",
            "json_get",
            "json_set",
            "llen",
            "lrem",
            "lpop",
            "lpush",
            "lrange",
            "publish",
            "psubscribe",
            "read_messages",
            "rename",
            "rpop",
            "rpush",
            "sadd",
            "scan_all_keys",
            "scan_keys",
            "search_redis_documents",
            "set",
            "set_vector_in_hash",
            "smembers",
            "srem",
            "subscribe",
            "type",
            "unsubscribe",
            "vector_search_hash",
            "xack",
            "xadd",
            "xautoclaim",
            "xdel",
            "xgroup_create",
            "xgroup_destroy",
            "xinfo_groups",
            "xrange",
            "xreadgroup",
            "zadd",
            "zrange",
            "zrem",
        ]

        # Verify all expected tools are present
        missing_tools = set(expected_tools) - set(tool_names)
        extra_tools = set(tool_names) - set(expected_tools)

        assert not missing_tools, f"Missing expected tools: {sorted(missing_tools)}"
        assert not extra_tools, f"Found unexpected tools: {sorted(extra_tools)}"

        # Verify tool categories are represented
        tool_categories = {
            "string": ["get", "set"],
            "hash": ["hget", "hset", "hgetall", "hdel", "hexists"],
            "list": ["lpush", "rpush", "lpop", "rpop", "lrange", "llen"],
            "set": ["sadd", "srem", "smembers"],
            "sorted_set": ["zadd", "zrem", "zrange"],
            "stream": [
                "xadd",
                "xdel",
                "xgroup_create",
                "xgroup_destroy",
                "xinfo_groups",
                "xrange",
                "xreadgroup",
                "xautoclaim",
                "xack",
            ],
            "json": ["json_get", "json_set", "json_del"],
            "pub_sub": [
                "publish",
                "psubscribe",
                "read_messages",
                "subscribe",
                "unsubscribe",
            ],
            "server_mgmt": ["dbsize", "info", "client_list"],
            "misc": [
                "delete",
                "expire",
                "rename",
                "type",
                "scan_keys",
                "scan_all_keys",
            ],
            "vector_search": [
                "create_vector_index_hash",
                "vector_search_hash",
                "hybrid_search",
                "get_indexes",
                "get_index_info",
                "set_vector_in_hash",
                "get_vector_from_hash",
                "get_indexed_keys_number",
            ],
        }

        for category, category_tools in tool_categories.items():
            for tool in category_tools:
                assert tool in tool_names, (
                    f"Tool '{tool}' from category '{category}' not found in registered tools"
                )

    def _initialize_server(self, server_process):
        """Helper to initialize the MCP server."""
        # Send initialize request
        initialize_request = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "test-client", "version": "1.0.0"},
            },
        }

        server_process.stdin.write(json.dumps(initialize_request) + "\n")
        server_process.stdin.flush()
        server_process.stdout.readline()  # Read response

        # Send initialized notification
        initialized_notification = {
            "jsonrpc": "2.0",
            "method": "notifications/initialized",
        }
        server_process.stdin.write(json.dumps(initialized_notification) + "\n")
        server_process.stdin.flush()


@pytest.mark.integration
class TestJWTIntegration:
    """Start the actual server with JWT validation on, next to a token issuer
    that serves a discovery document and its signing keys."""

    AUDIENCE = "api://redis-mcp"

    @pytest.fixture(scope="class")
    def signing_key(self):
        from cryptography.hazmat.primitives.asymmetric import rsa

        return rsa.generate_private_key(public_exponent=65537, key_size=2048)

    @pytest.fixture
    def issuer(self, signing_key):
        from jwt.algorithms import RSAAlgorithm

        jwk = RSAAlgorithm.to_jwk(signing_key.public_key(), as_dict=True)
        jwk.update(kid="test-key", use="sig", alg="RS256")
        documents = {}

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                body = json.dumps(documents.get(self.path)).encode()
                self.send_response(200 if self.path in documents else 404)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        url = f"http://127.0.0.1:{server.server_port}"
        documents["/.well-known/openid-configuration"] = {
            "issuer": url,
            "jwks_uri": f"{url}/keys",
        }
        documents["/keys"] = {"keys": [jwk]}
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        yield url

        server.shutdown()
        server.server_close()
        thread.join(timeout=5)

    @pytest.fixture
    def http_server(self, issuer):
        # Listening on every address without a shared token: validating JWTs is
        # the other way to be allowed there
        env = {
            "MCP_HTTP_HOST": "0.0.0.0",
            "MCP_HTTP_AUTH_ISSUER": issuer,
            "MCP_HTTP_AUTH_AUDIENCE": self.AUDIENCE,
            "MCP_HTTP_AUTH_REQUIRED_SCOPES": "redis.read",
        }
        process, url = TestStreamableHTTPIntegration._start(env)
        yield url
        TestStreamableHTTPIntegration._stop(process)

    def _token(self, signing_key, issuer, **claims):
        import jwt

        payload = {
            "iss": issuer,
            "aud": self.AUDIENCE,
            "sub": "user-1",
            "exp": int(time.time()) + 300,
            "scope": "redis.read",
            **claims,
        }
        return jwt.encode(
            payload, signing_key, algorithm="RS256", headers={"kid": "test-key"}
        )

    async def _initialize(self, url, token=None):
        import httpx

        headers = {"Accept": "application/json, text/event-stream"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        request = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "test-client", "version": "1.0.0"},
            },
        }
        async with httpx.AsyncClient() as client:
            return await client.post(url, json=request, headers=headers)

    async def test_client_with_token_can_list_tools(
        self, http_server, issuer, signing_key
    ):
        from mcp import ClientSession
        from mcp.client.streamable_http import streamablehttp_client

        headers = {"Authorization": f"Bearer {self._token(signing_key, issuer)}"}
        async with streamablehttp_client(http_server, headers=headers) as (
            read,
            write,
            _,
        ):
            async with ClientSession(read, write) as session:
                await session.initialize()
                tools = await session.list_tools()

        assert {"get", "set", "delete", "scan_keys"} <= {t.name for t in tools.tools}

    async def test_client_without_token_is_unauthorized(self, http_server):
        response = await self._initialize(http_server)

        assert response.status_code == 401
        assert response.headers["www-authenticate"].startswith("Bearer ")

    async def test_token_for_another_audience_is_unauthorized(
        self, http_server, issuer, signing_key
    ):
        token = self._token(signing_key, issuer, aud="api://something-else")

        response = await self._initialize(http_server, token)

        assert response.status_code == 401

    async def test_token_without_required_scope_is_forbidden(
        self, http_server, issuer, signing_key
    ):
        token = self._token(signing_key, issuer, scope="redis.other")

        response = await self._initialize(http_server, token)

        assert response.status_code == 403
