import ipaddress
import os
import urllib.parse
from typing import Optional

from dotenv import load_dotenv

load_dotenv()

# Default values for Entra ID authentication
DEFAULT_TOKEN_EXPIRATION_REFRESH_RATIO = 0.9
DEFAULT_LOWER_REFRESH_BOUND_MILLIS = 30000  # 30 seconds
DEFAULT_TOKEN_REQUEST_EXECUTION_TIMEOUT_MS = 10000  # 10 seconds
DEFAULT_RETRY_MAX_ATTEMPTS = 3
DEFAULT_RETRY_DELAY_MS = 100


def _env_flag(name: str) -> bool:
    """Read a boolean environment variable.

    "true", "1" and "t" turn it on, in any case and with surrounding spaces
    ignored, so `REDIS_SSL=True`, as the README writes it, works like
    `REDIS_SSL=true`. Anything else, or unset, leaves it off.
    """
    return os.getenv(name, "").strip().lower() in ("true", "1", "t")


REDIS_CFG = {
    "host": os.getenv("REDIS_HOST", "127.0.0.1"),
    "port": int(os.getenv("REDIS_PORT", 6379)),
    "username": os.getenv("REDIS_USERNAME", None),
    "password": os.getenv("REDIS_PWD", ""),
    "ssl": _env_flag("REDIS_SSL"),
    "ssl_ca_path": os.getenv("REDIS_SSL_CA_PATH", None),
    "ssl_keyfile": os.getenv("REDIS_SSL_KEYFILE", None),
    "ssl_certfile": os.getenv("REDIS_SSL_CERTFILE", None),
    "ssl_cert_reqs": os.getenv("REDIS_SSL_CERT_REQS", "required"),
    "ssl_ca_certs": os.getenv("REDIS_SSL_CA_CERTS", None),
    "cluster_mode": _env_flag("REDIS_CLUSTER_MODE"),
    "db": int(os.getenv("REDIS_DB", 0)),
}

# Entra ID Authentication Configuration
ENTRAID_CFG = {
    # Authentication flow selection
    "auth_flow": os.getenv(
        "REDIS_ENTRAID_AUTH_FLOW", None
    ),  # service_principal, managed_identity, default_credential
    # Service Principal Authentication
    "client_id": os.getenv("REDIS_ENTRAID_CLIENT_ID", None),
    "client_secret": os.getenv("REDIS_ENTRAID_CLIENT_SECRET", None),
    "tenant_id": os.getenv("REDIS_ENTRAID_TENANT_ID", None),
    # Managed Identity Authentication
    "identity_type": os.getenv(
        "REDIS_ENTRAID_IDENTITY_TYPE", "system_assigned"
    ),  # system_assigned, user_assigned
    "user_assigned_identity_client_id": os.getenv(
        "REDIS_ENTRAID_USER_ASSIGNED_CLIENT_ID", None
    ),
    # Default Azure Credential Authentication
    "scopes": os.getenv("REDIS_ENTRAID_SCOPES", "https://redis.azure.com/.default"),
    # Token lifecycle configuration
    "token_expiration_refresh_ratio": float(
        os.getenv(
            "REDIS_ENTRAID_TOKEN_EXPIRATION_REFRESH_RATIO",
            DEFAULT_TOKEN_EXPIRATION_REFRESH_RATIO,
        )
    ),
    "lower_refresh_bound_millis": int(
        os.getenv(
            "REDIS_ENTRAID_LOWER_REFRESH_BOUND_MILLIS",
            DEFAULT_LOWER_REFRESH_BOUND_MILLIS,
        )
    ),
    "token_request_execution_timeout_ms": int(
        os.getenv(
            "REDIS_ENTRAID_TOKEN_REQUEST_EXECUTION_TIMEOUT_MS",
            DEFAULT_TOKEN_REQUEST_EXECUTION_TIMEOUT_MS,
        )
    ),
    # Retry configuration
    "retry_max_attempts": int(
        os.getenv("REDIS_ENTRAID_RETRY_MAX_ATTEMPTS", DEFAULT_RETRY_MAX_ATTEMPTS)
    ),
    "retry_delay_ms": int(
        os.getenv("REDIS_ENTRAID_RETRY_DELAY_MS", DEFAULT_RETRY_DELAY_MS)
    ),
    # Resource configuration
    "resource": os.getenv("REDIS_ENTRAID_RESOURCE", "https://redis.azure.com/"),
}

# MCP transport configuration
MCP_TRANSPORTS = ("stdio", "streamable-http")

MCP_CFG = {
    "transport": os.getenv("MCP_TRANSPORT", "stdio"),
    # Only used by the streamable-http transport
    "http_host": os.getenv("MCP_HTTP_HOST", "127.0.0.1"),
    "http_port": int(os.getenv("MCP_HTTP_PORT", 8000)),
    # Bearer token clients must send, required unless bound to loopback
    "http_auth_token": os.getenv("MCP_HTTP_AUTH_TOKEN"),
    # JWT validation, the alternative to the shared token
    "http_auth_issuer": os.getenv("MCP_HTTP_AUTH_ISSUER"),
    "http_auth_audience": os.getenv("MCP_HTTP_AUTH_AUDIENCE"),
    "http_auth_required_scopes": os.getenv("MCP_HTTP_AUTH_REQUIRED_SCOPES"),
    "http_auth_jwks_url": os.getenv("MCP_HTTP_AUTH_JWKS_URL"),
    "http_auth_resource_url": os.getenv("MCP_HTTP_AUTH_RESOURCE_URL"),
}

# ConvAI API configuration
MCP_DOCS_SEARCH_URL = os.getenv(
    "MCP_DOCS_SEARCH_URL", "https://redis.io/convai/api/docs/search"
)


def parse_redis_uri(uri: str) -> dict:
    """Parse a Redis URI and return connection parameters."""
    parsed = urllib.parse.urlparse(uri)

    config = {}

    # Scheme determines SSL
    if parsed.scheme == "rediss":
        config["ssl"] = True
    elif parsed.scheme == "redis":
        config["ssl"] = False
    else:
        raise ValueError(f"Unsupported scheme: {parsed.scheme}")

    # Host and port
    config["host"] = parsed.hostname or "127.0.0.1"
    config["port"] = parsed.port or 6379

    # Database
    if parsed.path and parsed.path != "/":
        try:
            config["db"] = int(parsed.path.lstrip("/"))
        except ValueError:
            config["db"] = 0
    else:
        config["db"] = 0

    # Authentication. Characters such as "@", ":" or "/" in a username or
    # password have to be percent-encoded in a URI, so decode them here, as
    # redis-py's Redis.from_url does.
    if parsed.username:
        config["username"] = urllib.parse.unquote(parsed.username)
    if parsed.password:
        config["password"] = urllib.parse.unquote(parsed.password)

    # Parse query parameters for SSL and other options
    if parsed.query:
        query_params = urllib.parse.parse_qs(parsed.query)

        # Handle SSL parameters
        if "ssl_cert_reqs" in query_params:
            config["ssl_cert_reqs"] = query_params["ssl_cert_reqs"][0]
        if "ssl_ca_certs" in query_params:
            config["ssl_ca_certs"] = query_params["ssl_ca_certs"][0]
        if "ssl_ca_path" in query_params:
            config["ssl_ca_path"] = query_params["ssl_ca_path"][0]
        if "ssl_keyfile" in query_params:
            config["ssl_keyfile"] = query_params["ssl_keyfile"][0]
        if "ssl_certfile" in query_params:
            config["ssl_certfile"] = query_params["ssl_certfile"][0]

        # Handle other parameters. According to https://www.iana.org/assignments/uri-schemes/prov/redis,
        # The database number to use for the Redis SELECT command comes from
        #   either the "db-number" portion of the URI (described in the previous
        #   section) or the value from the key-value pair from the "query" URI
        #   field with the key "db".  If neither of these are present, the
        #   default database number is 0.
        if "db" in query_params:
            try:
                config["db"] = int(query_params["db"][0])
            except ValueError:
                pass

    return config


def set_redis_config_from_cli(config: dict):
    for key, value in config.items():
        if key in ["port", "db"]:
            # Keep port and db as integers
            REDIS_CFG[key] = int(value)
        elif key == "ssl" or key == "cluster_mode":
            # Keep ssl and cluster_mode as booleans
            REDIS_CFG[key] = bool(value)
        elif isinstance(value, bool):
            # Convert other booleans to strings for environment compatibility
            REDIS_CFG[key] = "true" if value else "false"
        else:
            # Convert other values to strings
            REDIS_CFG[key] = str(value) if value is not None else None


def set_mcp_config_from_cli(config: dict):
    """Update the MCP transport configuration from CLI parameters."""
    for key, value in config.items():
        if value is not None:
            MCP_CFG[key] = int(value) if key == "http_port" else str(value)


def parse_http_auth_token(token: Optional[str]) -> Optional[str]:
    """Return the token clients must send on the streamable-http transport.

    Returns None when no token is configured.

    Raises:
        ValueError: if a token is configured but blank. That is what an unset
            shell variable expands to, and reading it as "no token" would
            start a server that was meant to check one without it.
    """
    if token is None:
        return None

    token = token.strip()
    if not token:
        raise ValueError(
            "MCP_HTTP_AUTH_TOKEN is set but empty. "
            "Set it to the token clients must send, or unset it."
        )
    return token


JWT_AUTH_SETTINGS = (
    "issuer",
    "audience",
    "required_scopes",
    "jwks_url",
    "resource_url",
)


def _is_http_url(value: str) -> bool:
    parsed = urllib.parse.urlparse(value)
    return parsed.scheme in ("http", "https") and bool(parsed.netloc)


def is_secure_url(value: str) -> bool:
    """Whether what is fetched from this URL can be trusted to come from it.

    That takes HTTPS. Plain HTTP is allowed to this machine only, where there
    is no network in between, so that a local identity provider can be used.
    """
    parsed = urllib.parse.urlparse(value)
    if parsed.scheme == "https":
        return bool(parsed.netloc)
    if parsed.scheme != "http" or not parsed.hostname:
        return False
    if parsed.hostname == "localhost":
        return True
    try:
        return ipaddress.ip_address(parsed.hostname).is_loopback
    except ValueError:
        return False


def parse_http_jwt_auth(config: dict) -> Optional[dict]:
    """Return the JWT validation settings of the streamable-http transport.

    `config` is `MCP_CFG`. Returns None when no MCP_HTTP_AUTH_* setting other
    than the shared token is given, meaning JWTs are not validated.

    Raises:
        ValueError: if some settings are given but they do not add up to a
            working check. A blank issuer is the case that matters most: it is
            what an unset shell variable expands to, and reading it as "off"
            would start a server that was meant to validate tokens without it.
    """
    auth = {name: config.get(f"http_auth_{name}") for name in JWT_AUTH_SETTINGS}
    if all(value is None for value in auth.values()):
        return None

    auth = {name: (value or "").strip() for name, value in auth.items()}

    for name in ("issuer", "audience"):
        if not auth[name]:
            raise ValueError(
                f"MCP_HTTP_AUTH_{name.upper()} is required to validate JWTs. Set it, "
                "or unset MCP_HTTP_AUTH_ISSUER, MCP_HTTP_AUTH_AUDIENCE, "
                "MCP_HTTP_AUTH_REQUIRED_SCOPES, MCP_HTTP_AUTH_JWKS_URL and "
                "MCP_HTTP_AUTH_RESOURCE_URL."
            )

    # The signing keys are what tokens are trusted by, so the issuer and the
    # key URL must not be reachable over plain HTTP, where they can be replaced.
    for name in ("issuer", "jwks_url"):
        if auth[name] and not is_secure_url(auth[name]):
            raise ValueError(
                f"MCP_HTTP_AUTH_{name.upper()} must be an https URL (http is "
                f"allowed for a loopback address only), got {auth[name]!r}"
            )

    if auth["resource_url"] and not _is_http_url(auth["resource_url"]):
        raise ValueError(
            "MCP_HTTP_AUTH_RESOURCE_URL must be an http(s) URL, "
            f"got {auth['resource_url']!r}"
        )

    return {
        "issuer": auth["issuer"],
        "audience": auth["audience"],
        "required_scopes": auth["required_scopes"].replace(",", " ").split(),
        "jwks_url": auth["jwks_url"] or None,
        "resource_url": auth["resource_url"] or None,
    }


def set_entraid_config_from_cli(config: dict):
    """Update Entra ID configuration from CLI parameters."""
    for key, value in config.items():
        if value is not None:
            if key in ["token_expiration_refresh_ratio"]:
                # Keep float values as floats
                ENTRAID_CFG[key] = float(value)
            elif key in [
                "lower_refresh_bound_millis",
                "token_request_execution_timeout_ms",
                "retry_max_attempts",
                "retry_delay_ms",
            ]:
                # Keep integer values as integers
                ENTRAID_CFG[key] = int(value)
            else:
                # Convert other values to strings
                ENTRAID_CFG[key] = str(value)

    # For user-assigned managed identity, use client_id as user_assigned_identity_client_id.
    # The flow and the identity type can also come from REDIS_ENTRAID_* env values.
    if (
        config.get("client_id")
        and ENTRAID_CFG["auth_flow"] == "managed_identity"
        and ENTRAID_CFG["identity_type"] == "user_assigned"
    ):
        ENTRAID_CFG["user_assigned_identity_client_id"] = str(config["client_id"])


def is_entraid_auth_enabled() -> bool:
    """Check if Entra ID authentication is enabled."""
    return ENTRAID_CFG["auth_flow"] is not None


def get_entraid_auth_flow() -> str:
    """Get the configured Entra ID authentication flow."""
    return ENTRAID_CFG["auth_flow"]


def validate_entraid_config() -> tuple[bool, str]:
    """Validate Entra ID configuration based on the selected auth flow.

    Returns:
        tuple: (is_valid, error_message)
    """
    auth_flow = ENTRAID_CFG["auth_flow"]

    if not auth_flow:
        return True, ""  # No Entra ID auth configured, which is valid

    if auth_flow == "service_principal":
        required_fields = ["client_id", "client_secret", "tenant_id"]
        missing_fields = [field for field in required_fields if not ENTRAID_CFG[field]]
        if missing_fields:
            return (
                False,
                f"Service principal authentication requires: {', '.join(missing_fields)}",
            )

    elif auth_flow == "managed_identity":
        identity_type = ENTRAID_CFG["identity_type"]
        if (
            identity_type == "user_assigned"
            and not ENTRAID_CFG["user_assigned_identity_client_id"]
        ):
            return (
                False,
                "User-assigned managed identity requires user_assigned_identity_client_id",
            )

    elif auth_flow == "default_credential":
        # Default credential doesn't require specific configuration
        pass

    else:
        return (
            False,
            f"Invalid auth_flow: {auth_flow}. Must be one of: service_principal, managed_identity, default_credential",
        )

    return True, ""
