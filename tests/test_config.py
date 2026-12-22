"""
Unit tests for src/common/config.py
"""

import os
from unittest.mock import patch

import pytest

from src.common import config as cfg
from src.common.config import REDIS_CFG, parse_redis_uri, set_redis_config_from_cli
from src.common.entraid_auth import create_credential_provider


class TestParseRedisURI:
    """Test cases for parse_redis_uri function."""

    def test_parse_basic_redis_uri(self):
        """Test parsing basic Redis URI."""
        uri = "redis://localhost:6379/0"
        result = parse_redis_uri(uri)

        expected = {"ssl": False, "host": "localhost", "port": 6379, "db": 0}
        assert result == expected

    def test_parse_redis_uri_with_auth(self):
        """Test parsing Redis URI with authentication."""
        uri = "redis://user:pass@localhost:6379/1"
        result = parse_redis_uri(uri)

        expected = {
            "ssl": False,
            "host": "localhost",
            "port": 6379,
            "db": 1,
            "username": "user",
            "password": "pass",
        }
        assert result == expected

    def test_parse_redis_uri_with_percent_encoded_auth(self):
        """Test that a percent-encoded username and password are decoded."""
        uri = "redis://us%40er:p%40ss%3Aw%2Frd%25@localhost:6379/0"
        result = parse_redis_uri(uri)

        assert result["username"] == "us@er"
        assert result["password"] == "p@ss:w/rd%"

    def test_parse_rediss_uri(self):
        """Test parsing Redis SSL URI."""
        uri = "rediss://user:pass@redis.example.com:6380/2"
        result = parse_redis_uri(uri)

        expected = {
            "ssl": True,
            "host": "redis.example.com",
            "port": 6380,
            "db": 2,
            "username": "user",
            "password": "pass",
        }
        assert result == expected

    def test_parse_uri_with_query_parameters(self):
        """Test parsing URI with query parameters."""
        uri = "redis://localhost:6379/0?ssl_cert_reqs=optional&ssl_ca_certs=/path/to/ca.pem"
        result = parse_redis_uri(uri)

        assert result["ssl"] is False
        assert result["host"] == "localhost"
        assert result["port"] == 6379
        assert result["db"] == 0
        assert result["ssl_cert_reqs"] == "optional"
        assert result["ssl_ca_certs"] == "/path/to/ca.pem"

    def test_parse_uri_with_db_in_query(self):
        """Test parsing URI with database number in query parameters."""
        uri = "redis://localhost:6379?db=5"
        result = parse_redis_uri(uri)

        assert result["db"] == 5

    def test_parse_uri_with_ssl_parameters(self):
        """Test parsing URI with SSL-related query parameters."""
        uri = "rediss://localhost:6379/0?ssl_keyfile=/key.pem&ssl_certfile=/cert.pem&ssl_ca_path=/ca.pem"
        result = parse_redis_uri(uri)

        assert result["ssl"] is True
        assert result["ssl_keyfile"] == "/key.pem"
        assert result["ssl_certfile"] == "/cert.pem"
        assert result["ssl_ca_path"] == "/ca.pem"

    def test_parse_uri_defaults(self):
        """Test parsing URI with default values."""
        uri = "redis://example.com"
        result = parse_redis_uri(uri)

        assert result["host"] == "example.com"
        assert result["port"] == 6379  # Default port
        assert result["db"] == 0  # Default database

    def test_parse_uri_no_path(self):
        """Test parsing URI without path."""
        uri = "redis://localhost:6379"
        result = parse_redis_uri(uri)

        assert result["db"] == 0

    def test_parse_uri_root_path(self):
        """Test parsing URI with root path."""
        uri = "redis://localhost:6379/"
        result = parse_redis_uri(uri)

        assert result["db"] == 0

    def test_parse_uri_invalid_db_in_path(self):
        """Test parsing URI with invalid database number in path."""
        uri = "redis://localhost:6379/invalid"
        result = parse_redis_uri(uri)

        assert result["db"] == 0  # Should default to 0

    def test_parse_uri_invalid_db_in_query(self):
        """Test parsing URI with invalid database number in query."""
        uri = "redis://localhost:6379?db=invalid"
        result = parse_redis_uri(uri)

        # Should not have db key or should be handled gracefully
        assert "db" not in result or result["db"] == 0

    def test_parse_uri_unsupported_scheme(self):
        """Test parsing URI with unsupported scheme."""
        uri = "http://localhost:6379/0"

        with pytest.raises(ValueError, match="Unsupported scheme: http"):
            parse_redis_uri(uri)


class TestSetRedisConfigFromCLI:
    """Test cases for set_redis_config_from_cli function."""

    def setup_method(self):
        """Set up test fixtures."""
        # Store original config
        self.original_config = REDIS_CFG.copy()

    def teardown_method(self):
        """Restore original config."""
        REDIS_CFG.clear()
        REDIS_CFG.update(self.original_config)

    def test_set_string_values(self):
        """Test setting string configuration values."""
        config = {
            "host": "redis.example.com",
            "username": "testuser",
            "password": "testpass",
        }

        set_redis_config_from_cli(config)

        assert REDIS_CFG["host"] == "redis.example.com"
        assert REDIS_CFG["username"] == "testuser"
        assert REDIS_CFG["password"] == "testpass"

    def test_set_integer_values(self):
        """Test setting integer configuration values."""
        config = {"port": 6380, "db": 2}

        set_redis_config_from_cli(config)

        assert REDIS_CFG["port"] == 6380
        assert isinstance(REDIS_CFG["port"], int)
        assert REDIS_CFG["db"] == 2
        assert isinstance(REDIS_CFG["db"], int)

    def test_set_boolean_values(self):
        """Test setting boolean configuration values."""
        config = {"ssl": True, "cluster_mode": False}

        set_redis_config_from_cli(config)

        assert REDIS_CFG["ssl"] is True
        assert isinstance(REDIS_CFG["ssl"], bool)
        assert REDIS_CFG["cluster_mode"] is False
        assert isinstance(REDIS_CFG["cluster_mode"], bool)

    def test_set_none_values(self):
        """Test setting None configuration values."""
        config = {"ssl_ca_path": None, "ssl_keyfile": None}

        set_redis_config_from_cli(config)

        assert REDIS_CFG["ssl_ca_path"] is None
        assert REDIS_CFG["ssl_keyfile"] is None

    def test_set_mixed_values(self):
        """Test setting mixed configuration values."""
        config = {
            "host": "localhost",
            "port": 6379,
            "ssl": True,
            "ssl_ca_path": "/path/to/ca.pem",
            "cluster_mode": False,
            "username": None,
        }

        set_redis_config_from_cli(config)

        assert REDIS_CFG["host"] == "localhost"
        assert REDIS_CFG["port"] == 6379
        assert REDIS_CFG["ssl"] is True
        assert REDIS_CFG["ssl_ca_path"] == "/path/to/ca.pem"
        assert REDIS_CFG["cluster_mode"] is False
        assert REDIS_CFG["username"] is None

    def test_convert_string_integers(self):
        """Test converting string integers to integers."""
        config = {"port": "6380", "db": "1"}

        set_redis_config_from_cli(config)

        assert REDIS_CFG["port"] == 6380
        assert isinstance(REDIS_CFG["port"], int)
        assert REDIS_CFG["db"] == 1
        assert isinstance(REDIS_CFG["db"], int)

    def test_convert_other_booleans_to_strings(self):
        """Test converting non-ssl/cluster_mode booleans to strings."""
        # This tests the behavior where other boolean values are converted to strings
        # for environment compatibility
        config = {"some_other_bool": True}

        set_redis_config_from_cli(config)

        # This would be converted to string for environment compatibility
        assert REDIS_CFG["some_other_bool"] == "true"

    def test_empty_config(self):
        """Test setting empty configuration."""
        original_config = REDIS_CFG.copy()
        config = {}

        set_redis_config_from_cli(config)

        # Config should remain unchanged
        assert REDIS_CFG == original_config


@patch.dict(os.environ, {}, clear=True)
class TestRedisConfigDefaults:
    """Test cases for REDIS_CFG default values."""

    @patch("src.common.config.load_dotenv")
    def test_default_config_values(self, mock_load_dotenv):
        """Test default configuration values when no environment variables are set."""
        # Re-import to get fresh config
        import importlib

        import src.common.config

        importlib.reload(src.common.config)

        config = src.common.config.REDIS_CFG

        assert config["host"] == "127.0.0.1"
        assert config["port"] == 6379
        assert config["username"] is None
        assert config["password"] == ""
        assert config["ssl"] is False
        assert config["cluster_mode"] is False
        assert config["db"] == 0

    @patch.dict(
        os.environ,
        {
            "REDIS_HOST": "redis.example.com",
            "REDIS_PORT": "6380",
            "REDIS_SSL": "true",
            "REDIS_CLUSTER_MODE": "1",
        },
    )
    @patch("src.common.config.load_dotenv")
    def test_config_from_environment(self, mock_load_dotenv):
        """Test configuration loading from environment variables."""
        # Re-import to get fresh config
        import importlib

        import src.common.config

        importlib.reload(src.common.config)

        config = src.common.config.REDIS_CFG

        assert config["host"] == "redis.example.com"
        assert config["port"] == 6380
        assert config["ssl"] is True
        assert config["cluster_mode"] is True


class TestSetMCPConfigFromCLI:
    """Test cases for set_mcp_config_from_cli function."""

    def setup_method(self):
        self.original_config = cfg.MCP_CFG.copy()

    def teardown_method(self):
        cfg.MCP_CFG.clear()
        cfg.MCP_CFG.update(self.original_config)

    def test_set_transport_host_and_port(self):
        cfg.set_mcp_config_from_cli(
            {"transport": "streamable-http", "http_host": "0.0.0.0", "http_port": 9000}
        )

        assert cfg.MCP_CFG["transport"] == "streamable-http"
        assert cfg.MCP_CFG["http_host"] == "0.0.0.0"
        assert cfg.MCP_CFG["http_port"] == 9000

    def test_port_is_kept_as_integer(self):
        cfg.set_mcp_config_from_cli({"http_port": "9000"})

        assert cfg.MCP_CFG["http_port"] == 9000

    def test_none_values_leave_config_untouched(self):
        cfg.set_mcp_config_from_cli(
            {
                "transport": None,
                "http_host": None,
                "http_port": None,
                "http_auth_token": None,
            }
        )

        assert cfg.MCP_CFG == self.original_config

    def test_set_auth_token(self):
        cfg.set_mcp_config_from_cli({"http_auth_token": "s3cret"})

        assert cfg.MCP_CFG["http_auth_token"] == "s3cret"


class TestParseHTTPAuthToken:
    """Test cases for parse_http_auth_token function."""

    def test_no_token_configured(self):
        assert cfg.parse_http_auth_token(None) is None

    def test_returns_configured_token(self):
        assert cfg.parse_http_auth_token("s3cret") == "s3cret"

    def test_surrounding_whitespace_is_dropped(self):
        """A trailing newline is what reading the token from a file leaves."""
        assert cfg.parse_http_auth_token(" s3cret\n") == "s3cret"

    @pytest.mark.parametrize("blank", ["", " ", "\n"])
    def test_blank_token_is_rejected(self, blank):
        """A blank token is an unset variable, and must not read as "no token"."""
        with pytest.raises(ValueError, match="MCP_HTTP_AUTH_TOKEN is set but empty"):
            cfg.parse_http_auth_token(blank)


def _jwt_settings(**settings):
    """A configuration with only the given JWT validation settings."""
    return {f"http_auth_{name}": settings.get(name) for name in cfg.JWT_AUTH_SETTINGS}


class TestParseHTTPJWTAuth:
    """Test cases for parse_http_jwt_auth function."""

    def test_off_when_nothing_is_set(self):
        assert cfg.parse_http_jwt_auth(_jwt_settings()) is None

    def test_the_shared_token_does_not_turn_it_on(self):
        config = {**_jwt_settings(), "http_auth_token": "s3cret"}

        assert cfg.parse_http_jwt_auth(config) is None

    def test_issuer_and_audience(self):
        config = _jwt_settings(
            issuer="https://issuer.example.com", audience="api://redis-mcp"
        )

        assert cfg.parse_http_jwt_auth(config) == {
            "issuer": "https://issuer.example.com",
            "audience": "api://redis-mcp",
            "required_scopes": [],
            "jwks_url": None,
            "resource_url": None,
        }

    def test_all_settings(self):
        config = _jwt_settings(
            issuer=" https://issuer.example.com ",
            audience="api://redis-mcp",
            required_scopes="redis.read, redis.write",
            jwks_url="https://issuer.example.com/keys",
            resource_url="https://redis-mcp.example.com/mcp",
        )

        assert cfg.parse_http_jwt_auth(config) == {
            "issuer": "https://issuer.example.com",
            "audience": "api://redis-mcp",
            "required_scopes": ["redis.read", "redis.write"],
            "jwks_url": "https://issuer.example.com/keys",
            "resource_url": "https://redis-mcp.example.com/mcp",
        }

    @pytest.mark.parametrize(
        "settings, missing",
        [
            ({"issuer": "https://issuer.example.com"}, "MCP_HTTP_AUTH_AUDIENCE"),
            ({"audience": "api://redis-mcp"}, "MCP_HTTP_AUTH_ISSUER"),
            ({"required_scopes": "redis.read"}, "MCP_HTTP_AUTH_ISSUER"),
            ({"issuer": "", "audience": "api://redis-mcp"}, "MCP_HTTP_AUTH_ISSUER"),
            (
                {"issuer": "https://issuer.example.com", "audience": " "},
                "MCP_HTTP_AUTH_AUDIENCE",
            ),
        ],
        ids=[
            "issuer only",
            "audience only",
            "scopes only",
            "blank issuer",
            "blank audience",
        ],
    )
    def test_incomplete_settings_are_an_error(self, settings, missing):
        """A half-configured check must stop the start, not run without one."""
        with pytest.raises(ValueError, match=f"{missing} is required"):
            cfg.parse_http_jwt_auth(_jwt_settings(**settings))

    @pytest.mark.parametrize("name", ["issuer", "jwks_url", "resource_url"])
    def test_urls_must_be_http(self, name):
        settings = {
            "issuer": "https://issuer.example.com",
            "audience": "api://redis-mcp",
            name: "file:///etc/passwd",
        }

        with pytest.raises(ValueError, match=f"MCP_HTTP_AUTH_{name.upper()} must be"):
            cfg.parse_http_jwt_auth(_jwt_settings(**settings))

    @pytest.mark.parametrize("name", ["issuer", "jwks_url"])
    @pytest.mark.parametrize(
        "url",
        ["http://issuer.example.com", "http://10.0.0.5:8080", "http://keycloak"],
    )
    def test_issuer_and_key_url_must_be_https(self, name, url):
        settings = {
            "issuer": "https://issuer.example.com",
            "audience": "api://redis-mcp",
            name: url,
        }

        with pytest.raises(
            ValueError, match=f"MCP_HTTP_AUTH_{name.upper()} must be an https URL"
        ):
            cfg.parse_http_jwt_auth(_jwt_settings(**settings))

    @pytest.mark.parametrize("name", ["issuer", "jwks_url"])
    @pytest.mark.parametrize(
        "url",
        ["http://127.0.0.1:8080", "http://localhost:8080", "http://[::1]:8080"],
    )
    def test_http_is_allowed_on_loopback(self, name, url):
        settings = {
            "issuer": "https://issuer.example.com",
            "audience": "api://redis-mcp",
            name: url,
        }

        assert cfg.parse_http_jwt_auth(_jwt_settings(**settings))[name] == url

    def test_resource_url_may_be_http(self):
        config = _jwt_settings(
            issuer="https://issuer.example.com",
            audience="api://redis-mcp",
            resource_url="http://redis-mcp.internal/mcp",
        )

        auth = cfg.parse_http_jwt_auth(config)

        assert auth["resource_url"] == "http://redis-mcp.internal/mcp"


@patch.dict(os.environ, {}, clear=True)
class TestMCPConfigDefaults:
    """Test cases for MCP_CFG default values."""

    @patch("src.common.config.load_dotenv")
    def test_default_config_values(self, mock_load_dotenv):
        """stdio stays the default transport, and HTTP binds to loopback."""
        import importlib

        import src.common.config

        importlib.reload(src.common.config)

        config = src.common.config.MCP_CFG

        assert config["transport"] == "stdio"
        assert config["http_host"] == "127.0.0.1"
        assert config["http_port"] == 8000
        assert config["http_auth_token"] is None

    @patch.dict(
        os.environ,
        {
            "MCP_TRANSPORT": "streamable-http",
            "MCP_HTTP_HOST": "0.0.0.0",
            "MCP_HTTP_PORT": "9000",
            "MCP_HTTP_AUTH_TOKEN": "s3cret",
        },
    )
    @patch("src.common.config.load_dotenv")
    def test_config_from_environment(self, mock_load_dotenv):
        import importlib

        import src.common.config

        importlib.reload(src.common.config)

        config = src.common.config.MCP_CFG

        assert config["transport"] == "streamable-http"
        assert config["http_host"] == "0.0.0.0"
        assert config["http_port"] == 9000
        assert config["http_auth_token"] == "s3cret"


class TestEnvFlags:
    """REDIS_SSL and REDIS_CLUSTER_MODE accept the spellings the README shows."""

    @pytest.fixture(autouse=True)
    def _restore_config(self):
        yield
        # Reloading under a patched environment leaves the module-level
        # config with the test's values; reload it once more with the real one.
        import importlib

        importlib.reload(cfg)

    @staticmethod
    def _load(**env):
        import importlib

        with patch.dict(os.environ, env, clear=True):
            with patch("src.common.config.load_dotenv"):
                importlib.reload(cfg)
        return cfg.REDIS_CFG

    @pytest.mark.parametrize("value", ["true", "True", "TRUE", "1", "t", "T", " true "])
    def test_true_spellings_enable_ssl_and_cluster_mode(self, value):
        config = self._load(REDIS_SSL=value, REDIS_CLUSTER_MODE=value)

        assert config["ssl"] is True
        assert config["cluster_mode"] is True

    @pytest.mark.parametrize("value", ["false", "False", "FALSE", "0", "f", ""])
    def test_false_spellings_leave_ssl_and_cluster_mode_off(self, value):
        config = self._load(REDIS_SSL=value, REDIS_CLUSTER_MODE=value)

        assert config["ssl"] is False
        assert config["cluster_mode"] is False


class TestEntraIDAuthEnabled:
    """REDIS_ENTRAID_AUTH_FLOW selects a flow; unset or empty means no Entra ID."""

    @pytest.mark.parametrize("value", [None, ""])
    def test_disabled_without_auth_flow(self, value):
        with patch.dict(cfg.ENTRAID_CFG, {"auth_flow": value}):
            assert cfg.is_entraid_auth_enabled() is False
            assert create_credential_provider() is None

    @pytest.mark.parametrize("value", ["service_principal", "unsupported_flow"])
    def test_enabled_with_auth_flow(self, value):
        with patch.dict(cfg.ENTRAID_CFG, {"auth_flow": value}):
            assert cfg.is_entraid_auth_enabled() is True
