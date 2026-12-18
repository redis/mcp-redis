import sys
import logging

import click

from src.common.config import (
    MCP_CFG,
    MCP_TRANSPORTS,
    parse_http_auth_token,
    parse_http_jwt_auth,
    parse_redis_uri,
    set_redis_config_from_cli,
    set_entraid_config_from_cli,
    set_mcp_config_from_cli,
)
from src.common.server import (
    LOOPBACK_HOSTS,
    configure_http_auth,
    configure_http_jwt_auth,
    configure_http_transport,
    mcp,
)
from src.common.logging_utils import configure_logging


class RedisMCPServer:
    def __init__(self):
        # Configure logging on server initialization (idempotent)
        configure_logging()
        self._logger = logging.getLogger(__name__)
        self._logger.info("Starting the Redis MCP Server")

    def run(self):
        transport = MCP_CFG["transport"]
        if transport not in MCP_TRANSPORTS:
            raise ValueError(
                f"Unsupported MCP transport: {transport!r}. "
                f"Supported transports: {', '.join(MCP_TRANSPORTS)}"
            )

        if transport == "streamable-http":
            host, port = MCP_CFG["http_host"], MCP_CFG["http_port"]
            token = parse_http_auth_token(MCP_CFG["http_auth_token"])
            jwt_auth = parse_http_jwt_auth(MCP_CFG)
            if token is not None and jwt_auth is not None:
                raise ValueError(
                    "Both a shared token (MCP_HTTP_AUTH_TOKEN) and JWT validation "
                    "(MCP_HTTP_AUTH_ISSUER) are configured. Use one of them."
                )
            if token is None and jwt_auth is None and host not in LOOPBACK_HOSTS:
                raise ValueError(
                    f"Refusing to serve MCP over HTTP on {host} without a token: "
                    "anyone who can reach it could call the exposed tools. "
                    "Set MCP_HTTP_AUTH_TOKEN (or --http-auth-token) to the token "
                    "clients must send, set MCP_HTTP_AUTH_ISSUER and "
                    "MCP_HTTP_AUTH_AUDIENCE to validate JWTs, or listen on a "
                    "loopback address."
                )

            configure_http_transport(mcp, host, port)
            if token is not None:
                configure_http_auth(mcp, token)
                requirement = "bearer token required"
            elif jwt_auth is not None:
                configure_http_jwt_auth(mcp, jwt_auth)
                requirement = (
                    f"JWT from {jwt_auth['issuer']} for audience "
                    f"{jwt_auth['audience']} required"
                )
            else:
                requirement = "no token required"
            self._logger.info(
                "Serving MCP over streamable HTTP at http://%s:%s%s (%s)",
                host,
                port,
                mcp.settings.streamable_http_path,
                requirement,
            )

        mcp.run(transport=transport)


@click.command()
@click.option(
    "--url",
    help="Redis connection URI (redis://user:pass@host:port/db or rediss:// for SSL)",
)
@click.option("--host", help="Redis host (env: REDIS_HOST, default 127.0.0.1)")
@click.option("--port", type=int, help="Redis port (env: REDIS_PORT, default 6379)")
@click.option("--db", type=int, help="Redis database number (env: REDIS_DB, default 0)")
@click.option("--username", help="Redis username")
@click.option("--password", help="Redis password")
@click.option("--ssl", is_flag=True, help="Use SSL connection")
@click.option("--ssl-ca-path", help="Path to CA certificate file")
@click.option("--ssl-keyfile", help="Path to SSL key file")
@click.option("--ssl-certfile", help="Path to SSL certificate file")
@click.option(
    "--ssl-cert-reqs",
    help="SSL certificate requirements (env: REDIS_SSL_CERT_REQS, default required)",
)
@click.option("--ssl-ca-certs", help="Path to CA certificates file")
@click.option("--cluster-mode", is_flag=True, help="Enable Redis cluster mode")
# MCP transport options
@click.option(
    "--transport",
    type=click.Choice(MCP_TRANSPORTS),
    help="MCP transport (env: MCP_TRANSPORT, default stdio)",
)
@click.option(
    "--http-host",
    help="Host the streamable-http transport listens on (env: MCP_HTTP_HOST, default 127.0.0.1)",
)
@click.option(
    "--http-port",
    type=int,
    help="Port the streamable-http transport listens on (env: MCP_HTTP_PORT, default 8000)",
)
@click.option(
    "--http-auth-token",
    help="Bearer token clients of the streamable-http transport must send, required unless --http-host is a loopback address or JWTs are validated (env: MCP_HTTP_AUTH_TOKEN)",
)
@click.option(
    "--http-auth-issuer",
    help="Require a JWT from this issuer on the streamable-http transport, instead of the shared token (env: MCP_HTTP_AUTH_ISSUER)",
)
@click.option(
    "--http-auth-audience",
    help="Audience the JWT must be issued for (env: MCP_HTTP_AUTH_AUDIENCE)",
)
@click.option(
    "--http-auth-required-scopes",
    help="Comma-separated scopes the JWT must carry (env: MCP_HTTP_AUTH_REQUIRED_SCOPES)",
)
@click.option(
    "--http-auth-jwks-url",
    help="URL of the issuer's signing keys, when not found through OpenID Connect discovery (env: MCP_HTTP_AUTH_JWKS_URL)",
)
@click.option(
    "--http-auth-resource-url",
    help="Public URL of this server, advertised to clients so they can find the issuer (env: MCP_HTTP_AUTH_RESOURCE_URL)",
)
# Entra ID Authentication Options
@click.option(
    "--entraid-auth-flow",
    type=click.Choice(["service_principal", "managed_identity", "default_credential"]),
    help="Entra ID authentication flow",
)
@click.option(
    "--entraid-client-id",
    help="Entra ID client ID (for service principal or user-assigned managed identity)",
)
@click.option(
    "--entraid-client-secret", help="Entra ID client secret (for service principal)"
)
@click.option("--entraid-tenant-id", help="Entra ID tenant ID (for service principal)")
@click.option(
    "--entraid-identity-type",
    type=click.Choice(["system_assigned", "user_assigned"]),
    help="Managed identity type (env: REDIS_ENTRAID_IDENTITY_TYPE, default system_assigned)",
)
@click.option(
    "--entraid-scopes",
    help="Entra ID scopes (comma-separated) (env: REDIS_ENTRAID_SCOPES, default https://redis.azure.com/.default)",
)
@click.option(
    "--entraid-resource",
    help="Entra ID resource (env: REDIS_ENTRAID_RESOURCE, default https://redis.azure.com/)",
)
@click.option(
    "--entraid-token-refresh-ratio",
    type=float,
    help="Token expiration refresh ratio (env: REDIS_ENTRAID_TOKEN_EXPIRATION_REFRESH_RATIO, default 0.9)",
)
@click.option(
    "--entraid-retry-max-attempts",
    type=int,
    help="Maximum retry attempts for token requests (env: REDIS_ENTRAID_RETRY_MAX_ATTEMPTS, default 3)",
)
@click.option(
    "--entraid-retry-delay-ms",
    type=int,
    help="Retry delay in milliseconds (env: REDIS_ENTRAID_RETRY_DELAY_MS, default 100)",
)
def cli(
    url,
    host,
    port,
    db,
    username,
    password,
    ssl,
    ssl_ca_path,
    ssl_keyfile,
    ssl_certfile,
    ssl_cert_reqs,
    ssl_ca_certs,
    cluster_mode,
    transport,
    http_host,
    http_port,
    http_auth_token,
    http_auth_issuer,
    http_auth_audience,
    http_auth_required_scopes,
    http_auth_jwks_url,
    http_auth_resource_url,
    entraid_auth_flow,
    entraid_client_id,
    entraid_client_secret,
    entraid_tenant_id,
    entraid_identity_type,
    entraid_scopes,
    entraid_resource,
    entraid_token_refresh_ratio,
    entraid_retry_max_attempts,
    entraid_retry_delay_ms,
):
    """Redis MCP Server - Model Context Protocol server for Redis."""

    # Handle Redis URI if provided (and not empty)
    # Note: gemini-cli passes the raw "${REDIS_URL}" string when the env var is not set

    if url and url.strip() and url.strip() != "${REDIS_URL}":
        try:
            config = parse_redis_uri(url)
        except ValueError as e:
            click.echo(f"Error parsing Redis URI: {e}", err=True)
            sys.exit(1)
    else:
        config = {}

    # Forward only options that were actually given, and only for keys the
    # URI did not already set. A redis:// or rediss:// URI always carries
    # host, port, db and ssl, so those stay as parsed. cluster_mode is never
    # part of the URI, and an ssl_* flag applies when the query omitted it.
    # Click defaults stay unset, so REDIS_* stands when there is no URI.
    if host is not None:
        config.setdefault("host", host)
    if port is not None:
        config.setdefault("port", port)
    if db is not None:
        config.setdefault("db", db)
    if ssl:
        config.setdefault("ssl", ssl)
    if cluster_mode:
        config.setdefault("cluster_mode", cluster_mode)
    if username:
        config.setdefault("username", username)
    if password:
        config.setdefault("password", password)
    if ssl_ca_path:
        config.setdefault("ssl_ca_path", ssl_ca_path)
    if ssl_keyfile:
        config.setdefault("ssl_keyfile", ssl_keyfile)
    if ssl_certfile:
        config.setdefault("ssl_certfile", ssl_certfile)
    if ssl_cert_reqs:
        config.setdefault("ssl_cert_reqs", ssl_cert_reqs)
    if ssl_ca_certs:
        config.setdefault("ssl_ca_certs", ssl_ca_certs)

    set_redis_config_from_cli(config)

    # Handle MCP transport configuration
    # Only forward options that were actually given, so that MCP_* env values
    # are not overridden by CLI defaults.
    mcp_config = {}
    if transport:
        mcp_config["transport"] = transport
    if http_host:
        mcp_config["http_host"] = http_host
    if http_port is not None:
        mcp_config["http_port"] = http_port
    for key, value in (
        ("http_auth_token", http_auth_token),
        ("http_auth_issuer", http_auth_issuer),
        ("http_auth_audience", http_auth_audience),
        ("http_auth_required_scopes", http_auth_required_scopes),
        ("http_auth_jwks_url", http_auth_jwks_url),
        ("http_auth_resource_url", http_auth_resource_url),
    ):
        if value is not None:
            mcp_config[key] = value

    if mcp_config:
        set_mcp_config_from_cli(mcp_config)

    # Handle Entra ID authentication configuration
    entraid_config = {}
    if entraid_auth_flow:
        entraid_config["auth_flow"] = entraid_auth_flow
    if entraid_client_id:
        entraid_config["client_id"] = entraid_client_id
    if entraid_client_secret:
        entraid_config["client_secret"] = entraid_client_secret
    if entraid_tenant_id:
        entraid_config["tenant_id"] = entraid_tenant_id
    if entraid_identity_type:
        entraid_config["identity_type"] = entraid_identity_type
    if entraid_scopes:
        entraid_config["scopes"] = entraid_scopes
    if entraid_resource:
        entraid_config["resource"] = entraid_resource
    if entraid_token_refresh_ratio is not None:
        entraid_config["token_expiration_refresh_ratio"] = entraid_token_refresh_ratio
    if entraid_retry_max_attempts is not None:
        entraid_config["retry_max_attempts"] = entraid_retry_max_attempts
    if entraid_retry_delay_ms is not None:
        entraid_config["retry_delay_ms"] = entraid_retry_delay_ms

    # For user-assigned managed identity, use client_id as user_assigned_identity_client_id
    if (
        entraid_auth_flow == "managed_identity"
        and entraid_identity_type == "user_assigned"
        and entraid_client_id
    ):
        entraid_config["user_assigned_identity_client_id"] = entraid_client_id

    if entraid_config:
        set_entraid_config_from_cli(entraid_config)

    # Start the server
    server = RedisMCPServer()
    server.run()


def main():
    """Legacy main function for backward compatibility."""
    server = RedisMCPServer()
    server.run()


if __name__ == "__main__":
    main()
