import importlib
import ipaddress
import os
import pkgutil
from typing import Iterable, List, Optional

from mcp.server.auth.settings import AuthSettings
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

from src.common.http_auth import JWTTokenVerifier, SharedTokenVerifier

ALLOWED_TOOLS_ENV_VAR = "MCP_REDIS_ALLOWED_TOOLS"

# Hosts for which FastMCP turns its Host header check on by default
LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1")


def load_tools():
    import src.tools as tools_pkg

    for _, module_name, _ in pkgutil.iter_modules(tools_pkg.__path__):
        importlib.import_module(f"src.tools.{module_name}")


def parse_allowed_tools(allowed_tools: Optional[str]) -> Optional[set]:
    """Parse a comma-separated allowlist of tool names.

    Returns None when no allowlist is configured, meaning every tool stays
    available.

    Raises:
        ValueError: if the variable is set but names no tool (empty, blank or
            only commas). That is almost always a misconfiguration, such as an
            unset shell variable expanded into the environment, and applying it
            would start a server with no tools and no hint as to why.
    """
    if allowed_tools is None:
        return None

    names = {name.strip() for name in allowed_tools.split(",")}
    names.discard("")
    if not names:
        raise ValueError(
            f"{ALLOWED_TOOLS_ENV_VAR} is set but names no tools. "
            f"Unset it to expose every tool, or list the tools to expose."
        )
    return names


def select_disallowed_tools(allowed: set, registered: Iterable[str]) -> List[str]:
    """Return the registered tool names that the allowlist does not cover.

    Raises:
        ValueError: if the allowlist names a tool the server does not provide.
            Dropping such a name silently would leave a narrower set of tools
            than was configured, which is indistinguishable from the tool
            simply not being used.
    """
    registered = set(registered)

    unknown = sorted(allowed - registered)
    if unknown:
        raise ValueError(
            f"{ALLOWED_TOOLS_ENV_VAR} names unknown "
            f"{'tool' if len(unknown) == 1 else 'tools'}: {', '.join(unknown)}. "
            f"Available tools: {', '.join(sorted(registered))}"
        )

    return sorted(registered - allowed)


def apply_tool_allowlist(server: FastMCP, allowed_tools: Optional[str]) -> None:
    """Unregister every tool that the allowlist does not name.

    Unregistering rather than rejecting at call time keeps the omitted tools
    out of `tools/list` entirely, so an agent cannot plan around a tool it is
    not allowed to use.
    """
    allowed = parse_allowed_tools(allowed_tools)
    if allowed is None:
        return

    # FastMCP exposes no synchronous accessor for its registry; `list_tools()`
    # is a coroutine and this runs at import time.
    registered = [tool.name for tool in server._tool_manager.list_tools()]

    for name in select_disallowed_tools(allowed, registered):
        server.remove_tool(name)


def _strip_ipv6_brackets(host: str) -> str:
    if host.startswith("[") and host.endswith("]"):
        return host[1:-1]
    return host


def _is_loopback_host(host: str) -> bool:
    normalized = _strip_ipv6_brackets(host.strip()).lower()
    if normalized in LOOPBACK_HOSTS:
        return True
    try:
        return ipaddress.ip_address(normalized).is_loopback
    except ValueError:
        return False


def _loopback_transport_security(host: str) -> TransportSecuritySettings:
    allowed_hosts = ["127.0.0.1:*", "localhost:*", "[::1]:*"]
    allowed_origins = [
        "http://127.0.0.1:*",
        "http://localhost:*",
        "http://[::1]:*",
    ]
    normalized = _strip_ipv6_brackets(host.strip()).lower()
    if normalized not in LOOPBACK_HOSTS:
        addr = ipaddress.ip_address(normalized)
        host_token = f"[{addr}]" if addr.version == 6 else str(addr)
        host_pattern = f"{host_token}:*"
        if host_pattern not in allowed_hosts:
            allowed_hosts.append(host_pattern)
            allowed_origins.append(f"http://{host_pattern}")
    return TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=allowed_hosts,
        allowed_origins=allowed_origins,
    )


def configure_http_transport(server: FastMCP, host: str, port: int) -> None:
    """Set the address the streamable-http transport listens on.

    FastMCP reads the address from its settings when the transport starts, so
    it can be set after the server object is created, which here happens at
    import time, before the command line is parsed.

    FastMCP also decides at creation time whether to check the Host header of
    incoming requests (DNS rebinding protection): it does for a loopback host,
    accepting only loopback names, and does not for any other host. This
    server is created with the loopback default, so that check has to be
    dropped when another host is configured, or every request addressed to it
    would be refused with 421.
    """
    server.settings.host = host
    server.settings.port = port
    if _is_loopback_host(host):
        server.settings.transport_security = _loopback_transport_security(host)
    else:
        server.settings.transport_security = None


def configure_http_auth(server: FastMCP, token: str) -> None:
    """Require clients of the streamable-http transport to send `token`.

    Call it after `configure_http_transport`. FastMCP takes its auth settings
    and token verifier as constructor arguments but only reads them when the
    transport starts, so, like the listen address, they are set here once the
    configuration is known. The token verifier has no public setter.

    FastMCP only checks tokens when it has auth settings, and those must name
    the authorization server that issues the tokens. A shared token has none,
    so the server names itself; nothing reads the value as long as no resource
    server URL is set.
    """
    host = _strip_ipv6_brackets(server.settings.host)
    if ":" in host:
        host = f"[{host}]"
    server.settings.auth = AuthSettings(
        issuer_url=f"http://{host}:{server.settings.port}",
        resource_server_url=None,
    )
    server._token_verifier = SharedTokenVerifier(token)


def configure_http_jwt_auth(server: FastMCP, auth: dict) -> None:
    """Require clients of the streamable-http transport to send a JWT.

    `auth` is what `parse_http_jwt_auth` returns. The settings are applied the
    same way and for the same reason as in `configure_http_auth`.
    """
    resource_url = auth["resource_url"]
    server.settings.auth = AuthSettings(
        issuer_url=auth["issuer"],
        resource_server_url=resource_url,
        required_scopes=auth["required_scopes"] or None,
        # The verifier checks the token's audience itself
        validate_token_resource=False if resource_url else None,
    )
    server._token_verifier = JWTTokenVerifier(
        issuer=auth["issuer"],
        audience=auth["audience"],
        jwks_url=auth["jwks_url"],
    )


# Initialize FastMCP server
mcp = FastMCP(
    "Redis MCP Server", dependencies=["redis", "python-dotenv", "numpy", "aiohttp"]
)

# Load tools
load_tools()

# Restrict the exposed tools when an allowlist is configured
apply_tool_allowlist(mcp, os.getenv(ALLOWED_TOOLS_ENV_VAR))
