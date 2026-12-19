"""
Tests for the streamable-http transport.

The transport itself is FastMCP's. What this server adds is the address it
listens on (`configure_http_transport`), which also decides whether FastMCP's
Host header check stays on, and the token clients must send
(`configure_http_auth`), so these tests run real HTTP requests through
FastMCP's ASGI app to pin that behaviour down.
"""

from typing import Optional

import httpx
import pytest
from mcp.server.fastmcp import FastMCP

from src.common.http_auth import SHARED_CLIENT_ID, SharedTokenVerifier
from src.common.server import (
    LOOPBACK_HOSTS,
    configure_http_auth,
    configure_http_transport,
)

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


async def _post_initialize(
    server: FastMCP, host_header: str, authorization: Optional[str] = None
) -> httpx.Response:
    """Send an MCP initialize request to the server's HTTP endpoint."""
    headers = dict(MCP_HEADERS)
    if authorization is not None:
        headers["Authorization"] = authorization

    app = server.streamable_http_app()
    async with server.session_manager.run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url=f"http://{host_header}",
        ) as client:
            return await client.post(
                server.settings.streamable_http_path,
                json=INITIALIZE_REQUEST,
                headers=headers,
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

    @pytest.mark.parametrize("host", ["0.0.0.0", "redis-mcp.internal"])
    def test_other_host_drops_host_header_check(self, host):
        server = FastMCP("test")

        configure_http_transport(server, host, 8000)

        assert server.settings.transport_security is None

    @pytest.mark.parametrize(
        "host",
        ["LOCALHOST", "Localhost", "[::1]", "0:0:0:0:0:0:0:1", "127.0.0.2"],
    )
    def test_loopback_variants_keep_host_header_check(self, host):
        server = FastMCP("test")

        configure_http_transport(server, host, 8000)

        security = server.settings.transport_security
        assert security is not None
        assert security.enable_dns_rebinding_protection is True

    def test_reconfiguring_from_public_to_loopback_restores_host_header_check(self):
        server = FastMCP("test")

        configure_http_transport(server, "0.0.0.0", 8000)
        assert server.settings.transport_security is None

        configure_http_transport(server, "127.0.0.1", 8000)
        security = server.settings.transport_security
        assert security is not None
        assert security.enable_dns_rebinding_protection is True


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

    @pytest.mark.parametrize(
        "bind_host, valid_host_header",
        [
            ("LOCALHOST", "localhost:8000"),
            ("[::1]", "[::1]:8000"),
            ("127.0.0.2", "127.0.0.2:8000"),
        ],
    )
    async def test_loopback_variants_enforce_host_header_check(
        self, bind_host, valid_host_header
    ):
        rejected_server = FastMCP("test")
        configure_http_transport(rejected_server, bind_host, 8000)
        rejected = await _post_initialize(rejected_server, "evil.example.com")

        accepted_server = FastMCP("test")
        configure_http_transport(accepted_server, bind_host, 8000)
        accepted = await _post_initialize(accepted_server, valid_host_header)

        assert rejected.status_code == 421
        assert accepted.status_code == 200

    async def test_other_host_serves_requests_addressed_to_it(self):
        """Bound to another address, the server is reached under whatever name
        the deployment gives it, so those requests must not be refused."""
        server = FastMCP("test")
        configure_http_transport(server, "0.0.0.0", 8000)

        response = await _post_initialize(server, "redis-mcp.internal:8000")

        assert response.status_code == 200
        assert '"serverInfo"' in response.text


class TestSharedTokenVerifier:
    async def test_accepts_the_configured_token(self):
        access = await SharedTokenVerifier("s3cret").verify_token("s3cret")

        assert access is not None
        assert access.client_id == SHARED_CLIENT_ID
        assert access.scopes == []

    @pytest.mark.parametrize("token", ["", "s3cre", "s3cret ", "S3CRET", "sécret"])
    async def test_rejects_any_other_token(self, token):
        assert await SharedTokenVerifier("s3cret").verify_token(token) is None

    async def test_token_may_hold_non_ascii_characters(self):
        assert await SharedTokenVerifier("sécret").verify_token("sécret") is not None

    def test_empty_token_is_refused(self):
        """A verifier with an empty token would accept an empty bearer token."""
        with pytest.raises(ValueError):
            SharedTokenVerifier("")


class TestStreamableHTTPAuth:
    @staticmethod
    def _server(host: str) -> FastMCP:
        server = FastMCP("test")
        configure_http_transport(server, host, 8000)
        configure_http_auth(server, "s3cret")
        return server

    @pytest.mark.parametrize(
        "host, host_header",
        [
            ("127.0.0.1", "127.0.0.1:8000"),
            ("0.0.0.0", "redis-mcp.internal:8000"),
            ("::", "redis-mcp.internal:8000"),
            ("[::1]", "[::1]:8000"),
            ("[::]", "redis-mcp.internal:8000"),
        ],
    )
    async def test_serves_requests_carrying_the_token(self, host, host_header):
        response = await _post_initialize(
            self._server(host), host_header, "Bearer s3cret"
        )

        assert response.status_code == 200
        assert '"serverInfo"' in response.text

    @pytest.mark.parametrize(
        "authorization",
        [None, "Bearer wrong", "Bearer ", "Basic s3cret", "s3cret"],
    )
    async def test_refuses_requests_without_the_token(self, authorization):
        response = await _post_initialize(
            self._server("0.0.0.0"), "redis-mcp.internal:8000", authorization
        )

        assert response.status_code == 401
        assert response.headers["www-authenticate"].startswith("Bearer")
        assert '"serverInfo"' not in response.text

    async def test_no_token_is_asked_for_unless_configured(self):
        server = FastMCP("test")
        configure_http_transport(server, "127.0.0.1", 8000)

        response = await _post_initialize(server, "127.0.0.1:8000")

        assert response.status_code == 200
