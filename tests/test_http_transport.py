"""
Tests for the streamable-http transport.

The transport itself is FastMCP's. What this server adds is the address it
listens on (`configure_http_transport`), which also decides whether FastMCP's
Host header check stays on, so these tests run real HTTP requests through
FastMCP's ASGI app to pin that behaviour down.
"""

import httpx
import pytest
from mcp.server.fastmcp import FastMCP

from src.common.server import LOOPBACK_HOSTS, configure_http_transport

MCP_HEADERS = {
    "Accept": "application/json, text/event-stream",
    "Content-Type": "application/json",
}

INITIALIZE_REQUEST = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "initialize",
    "params": {
        "protocolVersion": "2025-03-26",
        "capabilities": {},
        "clientInfo": {"name": "test-client", "version": "1.0.0"},
    },
}


async def _post_initialize(server: FastMCP, host_header: str) -> httpx.Response:
    """Send an MCP initialize request to the server's HTTP endpoint."""
    app = server.streamable_http_app()
    async with server.session_manager.run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url=f"http://{host_header}",
        ) as client:
            return await client.post(
                server.settings.streamable_http_path,
                json=INITIALIZE_REQUEST,
                headers=MCP_HEADERS,
            )


class TestConfigureHTTPTransport:
    def test_sets_host_and_port(self):
        server = FastMCP("test")

        configure_http_transport(server, "0.0.0.0", 9000)

        assert server.settings.host == "0.0.0.0"
        assert server.settings.port == 9000

    @pytest.mark.parametrize("host", LOOPBACK_HOSTS)
    def test_loopback_keeps_host_header_check(self, host):
        server = FastMCP("test")

        configure_http_transport(server, host, 8000)

        security = server.settings.transport_security
        assert security is not None
        assert security.enable_dns_rebinding_protection is True

    def test_other_host_drops_host_header_check(self):
        server = FastMCP("test")

        configure_http_transport(server, "0.0.0.0", 8000)

        assert server.settings.transport_security is None


class TestStreamableHTTPEndpoint:
    async def test_loopback_serves_mcp(self):
        server = FastMCP("test")
        configure_http_transport(server, "127.0.0.1", 8000)

        response = await _post_initialize(server, "127.0.0.1:8000")

        assert response.status_code == 200
        assert response.headers.get("mcp-session-id")
        assert '"serverInfo"' in response.text

    async def test_loopback_refuses_other_host_header(self):
        """Bound to loopback, a request naming another host is a DNS rebinding
        attempt and is refused."""
        server = FastMCP("test")
        configure_http_transport(server, "127.0.0.1", 8000)

        response = await _post_initialize(server, "evil.example.com")

        assert response.status_code == 421

    async def test_other_host_serves_requests_addressed_to_it(self):
        """Bound to another address, the server is reached under whatever name
        the deployment gives it, so those requests must not be refused."""
        server = FastMCP("test")
        configure_http_transport(server, "0.0.0.0", 8000)

        response = await _post_initialize(server, "redis-mcp.internal:8000")

        assert response.status_code == 200
        assert '"serverInfo"' in response.text
