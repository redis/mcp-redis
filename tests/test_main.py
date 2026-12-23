"""
Unit tests for src/main.py
"""

import logging

from unittest.mock import Mock, patch

import pytest
from click.testing import CliRunner

from src.main import RedisMCPServer, cli


class TestRedisMCPServer:
    """Test cases for RedisMCPServer class."""

    def test_init_logs_startup_message(self, capsys, caplog, monkeypatch):
        """Startup should emit an INFO log; client may route it via handlers.
        Accept either stderr output or log record text.
        """
        monkeypatch.setenv("MCP_REDIS_LOG_LEVEL", "INFO")

        with caplog.at_level(logging.INFO):
            server = RedisMCPServer()
            assert server is not None

        captured = capsys.readouterr()
        stderr_text = captured.err or ""
        log_text = caplog.text or ""  # collected by pytest logging handler
        combined = stderr_text + "\n" + log_text
        assert "Starting the Redis MCP Server" in combined

    @patch("src.main.mcp.run")
    def test_run_calls_mcp_run(self, mock_mcp_run):
        """Test that RedisMCPServer.run() calls mcp.run()."""
        server = RedisMCPServer()
        server.run()
        mock_mcp_run.assert_called_once()

    @patch("src.main.configure_http_transport")
    @patch("src.main.mcp.run")
    def test_run_defaults_to_stdio(self, mock_mcp_run, mock_configure_http):
        """Without any transport configuration the server runs over stdio."""
        server = RedisMCPServer()
        server.run()

        mock_mcp_run.assert_called_once_with(transport="stdio")
        mock_configure_http.assert_not_called()

    @patch("src.main.configure_http_auth")
    @patch("src.main.configure_http_transport")
    @patch("src.main.mcp.run")
    def test_run_streamable_http_binds_configured_address(
        self, mock_mcp_run, mock_configure_http, mock_configure_auth
    ):
        """The configured host and port are applied before the transport starts."""
        from src.main import mcp

        with patch.dict(
            "src.main.MCP_CFG",
            {
                "transport": "streamable-http",
                "http_host": "127.0.0.1",
                "http_port": 9000,
                "http_auth_token": None,
            },
        ):
            RedisMCPServer().run()

        mock_configure_http.assert_called_once_with(mcp, "127.0.0.1", 9000)
        mock_configure_auth.assert_not_called()
        mock_mcp_run.assert_called_once_with(transport="streamable-http")

    @pytest.mark.parametrize("host", ["0.0.0.0", "::", "10.0.0.5", "redis-mcp"])
    @patch("src.main.configure_http_auth")
    @patch("src.main.configure_http_transport")
    @patch("src.main.mcp.run")
    def test_run_refuses_other_host_without_token(
        self, mock_mcp_run, mock_configure_http, mock_configure_auth, host
    ):
        """Without a token, anyone who can reach the address could call the
        tools, so the server does not start there at all."""
        with patch.dict(
            "src.main.MCP_CFG",
            {
                "transport": "streamable-http",
                "http_host": host,
                "http_port": 9000,
                "http_auth_token": None,
            },
        ):
            with pytest.raises(ValueError, match="without a token"):
                RedisMCPServer().run()

        mock_configure_http.assert_not_called()
        mock_mcp_run.assert_not_called()

    @patch("src.main.configure_http_auth")
    @patch("src.main.configure_http_transport")
    @patch("src.main.mcp.run")
    def test_run_other_host_with_token_requires_it(
        self, mock_mcp_run, mock_configure_http, mock_configure_auth
    ):
        from src.main import mcp

        with patch.dict(
            "src.main.MCP_CFG",
            {
                "transport": "streamable-http",
                "http_host": "0.0.0.0",
                "http_port": 9000,
                "http_auth_token": "s3cret",
            },
        ):
            RedisMCPServer().run()

        mock_configure_http.assert_called_once_with(mcp, "0.0.0.0", 9000)
        mock_configure_auth.assert_called_once_with(mcp, "s3cret")
        mock_mcp_run.assert_called_once_with(transport="streamable-http")

    @patch("src.main.configure_http_auth")
    @patch("src.main.configure_http_transport")
    @patch("src.main.mcp.run")
    def test_run_loopback_with_token_requires_it(
        self, mock_mcp_run, mock_configure_http, mock_configure_auth
    ):
        """A token is optional on loopback, but checked when one is set."""
        from src.main import mcp

        with patch.dict(
            "src.main.MCP_CFG",
            {
                "transport": "streamable-http",
                "http_host": "127.0.0.1",
                "http_port": 8000,
                "http_auth_token": "s3cret",
            },
        ):
            RedisMCPServer().run()

        mock_configure_auth.assert_called_once_with(mcp, "s3cret")

    @pytest.mark.parametrize("host", ["127.0.0.1", "0.0.0.0"])
    @patch("src.main.configure_http_auth")
    @patch("src.main.configure_http_transport")
    @patch("src.main.mcp.run")
    def test_run_refuses_blank_token(
        self, mock_mcp_run, mock_configure_http, mock_configure_auth, host
    ):
        """A blank token is an unset variable, not a decision to run without one."""
        with patch.dict(
            "src.main.MCP_CFG",
            {
                "transport": "streamable-http",
                "http_host": host,
                "http_port": 8000,
                "http_auth_token": " ",
            },
        ):
            with pytest.raises(
                ValueError, match="MCP_HTTP_AUTH_TOKEN is set but empty"
            ):
                RedisMCPServer().run()

        mock_mcp_run.assert_not_called()

    @patch("src.main.configure_http_jwt_auth")
    @patch("src.main.configure_http_auth")
    @patch("src.main.configure_http_transport")
    @patch("src.main.mcp.run")
    def test_run_other_host_with_jwt_settings_requires_a_jwt(
        self, mock_mcp_run, mock_configure_http, mock_configure_auth, mock_configure_jwt
    ):
        """JWT validation is the other way to be allowed off loopback."""
        from src.main import mcp

        with patch.dict(
            "src.main.MCP_CFG",
            {
                "transport": "streamable-http",
                "http_host": "0.0.0.0",
                "http_port": 9000,
                "http_auth_token": None,
                "http_auth_issuer": "https://issuer.example.com",
                "http_auth_audience": "api://redis-mcp",
            },
        ):
            RedisMCPServer().run()

        mock_configure_auth.assert_not_called()
        mock_configure_jwt.assert_called_once_with(
            mcp,
            {
                "issuer": "https://issuer.example.com",
                "audience": "api://redis-mcp",
                "required_scopes": [],
                "jwks_url": None,
                "resource_url": None,
            },
        )
        mock_mcp_run.assert_called_once_with(transport="streamable-http")

    @patch("src.main.configure_http_jwt_auth")
    @patch("src.main.configure_http_auth")
    @patch("src.main.configure_http_transport")
    @patch("src.main.mcp.run")
    def test_run_refuses_shared_token_together_with_jwt_settings(
        self, mock_mcp_run, mock_configure_http, mock_configure_auth, mock_configure_jwt
    ):
        with patch.dict(
            "src.main.MCP_CFG",
            {
                "transport": "streamable-http",
                "http_host": "127.0.0.1",
                "http_port": 8000,
                "http_auth_token": "s3cret",
                "http_auth_issuer": "https://issuer.example.com",
                "http_auth_audience": "api://redis-mcp",
            },
        ):
            with pytest.raises(ValueError, match="Use one of them"):
                RedisMCPServer().run()

        mock_mcp_run.assert_not_called()

    @pytest.mark.parametrize("host", ["127.0.0.1", "0.0.0.0"])
    @patch("src.main.configure_http_transport")
    @patch("src.main.mcp.run")
    def test_run_stops_on_incomplete_jwt_settings(
        self, mock_mcp_run, mock_configure_http, host
    ):
        with patch.dict(
            "src.main.MCP_CFG",
            {
                "transport": "streamable-http",
                "http_host": host,
                "http_port": 8000,
                "http_auth_token": None,
                "http_auth_issuer": "https://issuer.example.com",
                "http_auth_audience": None,
            },
        ):
            with pytest.raises(ValueError, match="MCP_HTTP_AUTH_AUDIENCE is required"):
                RedisMCPServer().run()

        mock_mcp_run.assert_not_called()

    @patch("src.main.configure_http_jwt_auth")
    @patch("src.main.configure_http_auth")
    @patch("src.main.mcp.run")
    def test_run_ignores_auth_settings_over_stdio(
        self, mock_mcp_run, mock_configure_auth, mock_configure_jwt
    ):
        with patch.dict(
            "src.main.MCP_CFG",
            {
                "transport": "stdio",
                "http_auth_token": "s3cret",
                "http_auth_issuer": "https://issuer.example.com",
            },
        ):
            RedisMCPServer().run()

        mock_configure_auth.assert_not_called()
        mock_configure_jwt.assert_not_called()
        mock_mcp_run.assert_called_once_with(transport="stdio")

    @patch("src.main.configure_http_auth")
    @patch("src.main.configure_http_transport")
    @patch("src.main.mcp.run")
    def test_run_does_not_log_the_token(
        self, mock_mcp_run, mock_configure_http, mock_configure_auth, caplog
    ):
        with patch.dict(
            "src.main.MCP_CFG",
            {
                "transport": "streamable-http",
                "http_host": "0.0.0.0",
                "http_port": 9000,
                "http_auth_token": "s3cret",
            },
        ):
            # Creating the server configures logging, which resets the levels
            server = RedisMCPServer()
            with caplog.at_level(logging.DEBUG, logger="src.main"):
                server.run()

        assert "bearer token required" in caplog.text
        assert "s3cret" not in caplog.text

    @patch("src.main.mcp.run")
    def test_run_rejects_unknown_transport(self, mock_mcp_run):
        """An unsupported MCP_TRANSPORT value stops the start instead of
        silently falling back to another transport."""
        with patch.dict("src.main.MCP_CFG", {"transport": "sse"}):
            with pytest.raises(ValueError, match="Unsupported MCP transport: 'sse'"):
                RedisMCPServer().run()

        mock_mcp_run.assert_not_called()

    @patch("src.main.mcp.run")
    def test_run_propagates_exceptions(self, mock_mcp_run):
        """Test that exceptions from mcp.run() are propagated."""
        mock_mcp_run.side_effect = Exception("MCP run failed")
        server = RedisMCPServer()

        with pytest.raises(Exception, match="MCP run failed"):
            server.run()


class TestCLI:
    """Test cases for CLI interface."""

    def setup_method(self):
        """Set up test fixtures."""
        self.runner = CliRunner()

    @patch("src.main.parse_redis_uri")
    @patch("src.main.set_redis_config_from_cli")
    @patch("src.main.RedisMCPServer")
    def test_cli_with_url_parameter(
        self, mock_server_class, mock_set_config, mock_parse_uri
    ):
        """Test CLI with --url parameter."""
        mock_parse_uri.return_value = {"host": "localhost", "port": 6379}
        mock_server = Mock()
        mock_server_class.return_value = mock_server

        result = self.runner.invoke(cli, ["--url", "redis://localhost:6379/0"])

        assert result.exit_code == 0
        mock_parse_uri.assert_called_once_with("redis://localhost:6379/0")
        mock_set_config.assert_called_once_with({"host": "localhost", "port": 6379})
        mock_server_class.assert_called_once()
        mock_server.run.assert_called_once()

    @patch("src.main.set_redis_config_from_cli")
    @patch("src.main.RedisMCPServer")
    def test_cli_with_individual_parameters(self, mock_server_class, mock_set_config):
        """Test CLI with individual connection parameters."""
        mock_server = Mock()
        mock_server_class.return_value = mock_server

        result = self.runner.invoke(
            cli,
            [
                "--host",
                "redis.example.com",
                "--port",
                "6380",
                "--db",
                "1",
                "--username",
                "testuser",
                "--password",
                "testpass",
                "--ssl",
            ],
        )

        assert result.exit_code == 0
        mock_set_config.assert_called_once()

        # Verify the config passed to set_redis_config_from_cli
        call_args = mock_set_config.call_args[0][0]
        assert call_args["host"] == "redis.example.com"
        assert call_args["port"] == 6380
        assert call_args["db"] == 1
        assert call_args["username"] == "testuser"
        assert call_args["password"] == "testpass"
        assert call_args["ssl"] is True

    @patch("src.main.set_redis_config_from_cli")
    @patch("src.main.RedisMCPServer")
    def test_cli_with_ssl_parameters(self, mock_server_class, mock_set_config):
        """Test CLI with SSL-specific parameters."""
        mock_server = Mock()
        mock_server_class.return_value = mock_server

        result = self.runner.invoke(
            cli,
            [
                "--ssl",
                "--ssl-ca-path",
                "/path/to/ca.pem",
                "--ssl-keyfile",
                "/path/to/key.pem",
                "--ssl-certfile",
                "/path/to/cert.pem",
                "--ssl-cert-reqs",
                "optional",
                "--ssl-ca-certs",
                "/path/to/ca-bundle.pem",
            ],
        )

        assert result.exit_code == 0
        call_args = mock_set_config.call_args[0][0]
        assert call_args["ssl"] is True
        assert call_args["ssl_ca_path"] == "/path/to/ca.pem"
        assert call_args["ssl_keyfile"] == "/path/to/key.pem"
        assert call_args["ssl_certfile"] == "/path/to/cert.pem"
        assert call_args["ssl_cert_reqs"] == "optional"
        assert call_args["ssl_ca_certs"] == "/path/to/ca-bundle.pem"

    @patch("src.main.set_redis_config_from_cli")
    @patch("src.main.RedisMCPServer")
    def test_cli_with_cluster_mode(self, mock_server_class, mock_set_config):
        """Test CLI with cluster mode enabled."""
        mock_server = Mock()
        mock_server_class.return_value = mock_server

        result = self.runner.invoke(cli, ["--cluster-mode"])

        assert result.exit_code == 0
        call_args = mock_set_config.call_args[0][0]
        assert call_args["cluster_mode"] is True

    @patch("src.main.parse_redis_uri")
    def test_cli_with_invalid_url(self, mock_parse_uri):
        """Test CLI with invalid Redis URL."""
        mock_parse_uri.side_effect = ValueError("Invalid Redis URI")

        result = self.runner.invoke(cli, ["--url", "invalid://url"])

        assert result.exit_code != 0
        assert "Invalid Redis URI" in result.output

    @patch("src.main.RedisMCPServer")
    def test_cli_server_initialization_failure(self, mock_server_class):
        """Test CLI when server initialization fails."""
        mock_server_class.side_effect = Exception("Server init failed")

        result = self.runner.invoke(cli, [])

        assert result.exit_code != 0

    @patch("src.main.RedisMCPServer")
    def test_cli_server_run_failure(self, mock_server_class):
        """Test CLI when server run fails."""
        mock_server = Mock()
        mock_server.run.side_effect = Exception("Server run failed")
        mock_server_class.return_value = mock_server

        result = self.runner.invoke(cli, [])

        assert result.exit_code != 0

    def test_cli_help(self):
        """Test CLI help output."""
        result = self.runner.invoke(cli, ["--help"])

        assert result.exit_code == 0
        assert "Redis connection URI" in result.output
        assert "--host" in result.output
        assert "--port" in result.output
        assert "--ssl" in result.output

    @patch("src.main.set_redis_config_from_cli")
    @patch("src.main.RedisMCPServer")
    def test_cli_default_values(self, mock_server_class, mock_set_config):
        """Test CLI with default values."""
        mock_server = Mock()
        mock_server_class.return_value = mock_server

        result = self.runner.invoke(cli, [])

        assert result.exit_code == 0
        # Should be called with empty config when no parameters provided
        mock_set_config.assert_called_once()
        call_args = mock_set_config.call_args[0][0]

        # Check that only non-None values are in the config
        for key, value in call_args.items():
            if value is not None:
                # These should be the default values or explicitly set values
                assert isinstance(value, (str, int, bool))

    @patch("src.main.parse_redis_uri")
    @patch("src.main.set_redis_config_from_cli")
    @patch("src.main.RedisMCPServer")
    def test_cli_url_overrides_individual_params(
        self, mock_server_class, mock_set_config, mock_parse_uri
    ):
        """Test that --url parameter takes precedence over individual parameters."""
        mock_parse_uri.return_value = {"host": "uri-host", "port": 9999}
        mock_server = Mock()
        mock_server_class.return_value = mock_server

        result = self.runner.invoke(
            cli,
            [
                "--url",
                "redis://uri-host:9999/0",
                "--host",
                "individual-host",
                "--port",
                "6379",
            ],
        )

        assert result.exit_code == 0
        mock_parse_uri.assert_called_once_with("redis://uri-host:9999/0")
        # Should use URI config, not individual parameters
        call_args = mock_set_config.call_args[0][0]
        assert call_args["host"] == "uri-host"
        assert call_args["port"] == 9999

    @patch("src.main.set_redis_config_from_cli")
    @patch("src.main.RedisMCPServer")
    def test_url_flags_cluster_mode_and_missing_ssl(
        self, mock_server_class, mock_set_config
    ):
        """--cluster-mode and an ssl_* key absent from the URI are applied."""
        mock_server = Mock()
        mock_server_class.return_value = mock_server

        result = self.runner.invoke(
            cli,
            [
                "--url",
                "redis://uri-host:9999/0",
                "--cluster-mode",
                "--ssl-ca-certs",
                "/from/flag.pem",
            ],
        )

        assert result.exit_code == 0
        call_args = mock_set_config.call_args[0][0]
        assert call_args["host"] == "uri-host"
        assert call_args["port"] == 9999
        assert call_args["db"] == 0
        assert call_args["ssl"] is False
        assert call_args["cluster_mode"] is True
        assert call_args["ssl_ca_certs"] == "/from/flag.pem"

    @patch("src.main.set_redis_config_from_cli")
    @patch("src.main.RedisMCPServer")
    def test_url_flags_omitted_keep_uri(self, mock_server_class, mock_set_config):
        """Click defaults must not clear values parsed from --url."""
        mock_server = Mock()
        mock_server_class.return_value = mock_server

        result = self.runner.invoke(
            cli, ["--url", "rediss://db.example:6380/2?ssl_cert_reqs=optional"]
        )

        assert result.exit_code == 0
        call_args = mock_set_config.call_args[0][0]
        assert call_args["host"] == "db.example"
        assert call_args["port"] == 6380
        assert call_args["db"] == 2
        assert call_args["ssl"] is True
        assert call_args["ssl_cert_reqs"] == "optional"
        assert "cluster_mode" not in call_args
        assert "ssl_ca_certs" not in call_args


class TestCLIDefaultsDoNotOverrideEnv:
    """CLI options that are not passed must not override REDIS_* env config (#156)."""

    def setup_method(self):
        self.runner = CliRunner()

    @patch("src.main.set_redis_config_from_cli")
    @patch("src.main.RedisMCPServer")
    def test_unset_options_are_not_forwarded(self, mock_server_class, mock_set_config):
        result = self.runner.invoke(cli, [])

        assert result.exit_code == 0
        config = mock_set_config.call_args[0][0]
        for key in ("host", "port", "db", "ssl", "cluster_mode", "ssl_cert_reqs"):
            assert key not in config

    @patch("src.main.set_redis_config_from_cli")
    @patch("src.main.RedisMCPServer")
    def test_env_values_survive_cli_without_flags(
        self, mock_server_class, mock_set_config, monkeypatch
    ):
        from src.common import config as cfg

        monkeypatch.setitem(cfg.REDIS_CFG, "host", "redis.example.com")
        monkeypatch.setitem(cfg.REDIS_CFG, "port", 6380)
        monkeypatch.setitem(cfg.REDIS_CFG, "ssl", True)
        mock_set_config.side_effect = cfg.set_redis_config_from_cli

        result = self.runner.invoke(cli, [])

        assert result.exit_code == 0
        assert cfg.REDIS_CFG["host"] == "redis.example.com"
        assert cfg.REDIS_CFG["port"] == 6380
        assert cfg.REDIS_CFG["ssl"] is True


class TestCLIDefaultsDoNotOverrideEntraIDEnv:
    """Unset --entraid-* options must not override REDIS_ENTRAID_* config (#207)."""

    def setup_method(self):
        self.runner = CliRunner()

    @patch("src.main.set_entraid_config_from_cli")
    @patch("src.main.RedisMCPServer")
    def test_unset_options_are_not_forwarded(self, mock_server_class, mock_set_config):
        result = self.runner.invoke(cli, [])

        assert result.exit_code == 0
        mock_set_config.assert_not_called()

    @patch("src.main.RedisMCPServer")
    def test_env_values_survive_cli_without_flags(self, mock_server_class, monkeypatch):
        from src.common import config as cfg

        env_values = {
            "identity_type": "user_assigned",
            "scopes": "custom-scope",
            "resource": "https://custom/",
            "token_expiration_refresh_ratio": 0.5,
            "retry_max_attempts": 9,
            "retry_delay_ms": 500,
        }
        for key, value in env_values.items():
            monkeypatch.setitem(cfg.ENTRAID_CFG, key, value)

        result = self.runner.invoke(cli, [])

        assert result.exit_code == 0
        for key, value in env_values.items():
            assert cfg.ENTRAID_CFG[key] == value


class TestCLIUserAssignedIdentity:
    """--entraid-client-id names a user-assigned managed identity, no matter
    whether options or REDIS_ENTRAID_* select the flow and the identity type."""

    @pytest.mark.parametrize(
        "args",
        [
            [],
            ["--entraid-auth-flow", "managed_identity"],
            ["--entraid-identity-type", "user_assigned"],
            [
                "--entraid-auth-flow",
                "managed_identity",
                "--entraid-identity-type",
                "user_assigned",
            ],
        ],
    )
    @patch("src.main.RedisMCPServer")
    def test_client_id_is_used(self, mock_server_class, monkeypatch, args):
        from src.common import config as cfg

        for key, value in {
            "auth_flow": None if "--entraid-auth-flow" in args else "managed_identity",
            "identity_type": "system_assigned"
            if "--entraid-identity-type" in args
            else "user_assigned",
            "client_id": None,
            "user_assigned_identity_client_id": None,
        }.items():
            monkeypatch.setitem(cfg.ENTRAID_CFG, key, value)

        result = CliRunner().invoke(cli, ["--entraid-client-id", "my-id", *args])

        assert result.exit_code == 0
        assert cfg.ENTRAID_CFG["user_assigned_identity_client_id"] == "my-id"
        assert cfg.validate_entraid_config() == (True, "")

    @patch("src.main.RedisMCPServer")
    def test_client_id_of_service_principal(self, mock_server_class, monkeypatch):
        from src.common import config as cfg

        monkeypatch.setitem(cfg.ENTRAID_CFG, "auth_flow", "service_principal")
        monkeypatch.setitem(cfg.ENTRAID_CFG, "client_id", None)
        monkeypatch.setitem(cfg.ENTRAID_CFG, "user_assigned_identity_client_id", None)

        result = CliRunner().invoke(cli, ["--entraid-client-id", "my-id"])

        assert result.exit_code == 0
        assert cfg.ENTRAID_CFG["client_id"] == "my-id"
        assert cfg.ENTRAID_CFG["user_assigned_identity_client_id"] is None


class TestCLITransportOptions:
    """--transport, --http-host, --http-port and --http-auth-token select how
    the server is reached."""

    def setup_method(self):
        self.runner = CliRunner()

    @patch("src.main.set_mcp_config_from_cli")
    @patch("src.main.RedisMCPServer")
    def test_transport_options_are_forwarded(self, mock_server_class, mock_set_config):
        result = self.runner.invoke(
            cli,
            [
                "--transport",
                "streamable-http",
                "--http-host",
                "0.0.0.0",
                "--http-port",
                "9000",
                "--http-auth-token",
                "s3cret",
            ],
        )

        assert result.exit_code == 0
        mock_set_config.assert_called_once_with(
            {
                "transport": "streamable-http",
                "http_host": "0.0.0.0",
                "http_port": 9000,
                "http_auth_token": "s3cret",
            }
        )
        mock_server_class.return_value.run.assert_called_once()

    @patch("src.main.set_mcp_config_from_cli")
    @patch("src.main.RedisMCPServer")
    def test_unset_options_are_not_forwarded(self, mock_server_class, mock_set_config):
        """Unset options must not override MCP_* env config."""
        result = self.runner.invoke(cli, [])

        assert result.exit_code == 0
        mock_set_config.assert_not_called()

    @patch("src.main.RedisMCPServer")
    def test_unknown_transport_is_rejected(self, mock_server_class):
        result = self.runner.invoke(cli, ["--transport", "sse"])

        assert result.exit_code != 0
        assert "Invalid value for '--transport'" in result.output
        mock_server_class.assert_not_called()

    @patch("src.main.set_mcp_config_from_cli")
    @patch("src.main.RedisMCPServer")
    def test_jwt_options_are_forwarded(self, mock_server_class, mock_set_config):
        result = self.runner.invoke(
            cli,
            [
                "--http-auth-issuer",
                "https://issuer.example.com",
                "--http-auth-audience",
                "api://redis-mcp",
                "--http-auth-required-scopes",
                "redis.read,redis.write",
                "--http-auth-jwks-url",
                "https://issuer.example.com/keys",
                "--http-auth-resource-url",
                "https://redis-mcp.example.com/mcp",
            ],
        )

        assert result.exit_code == 0
        mock_set_config.assert_called_once_with(
            {
                "http_auth_issuer": "https://issuer.example.com",
                "http_auth_audience": "api://redis-mcp",
                "http_auth_required_scopes": "redis.read,redis.write",
                "http_auth_jwks_url": "https://issuer.example.com/keys",
                "http_auth_resource_url": "https://redis-mcp.example.com/mcp",
            }
        )

    @patch("src.main.set_mcp_config_from_cli")
    @patch("src.main.RedisMCPServer")
    def test_blank_issuer_is_forwarded(self, mock_server_class, mock_set_config):
        """A blank issuer has to reach the configuration, where it is an error,
        rather than be dropped and leave the check off."""
        result = self.runner.invoke(cli, ["--http-auth-issuer", ""])

        assert result.exit_code == 0
        mock_set_config.assert_called_once_with({"http_auth_issuer": ""})

    def test_help_lists_transport_options(self):
        result = self.runner.invoke(cli, ["--help"])

        assert result.exit_code == 0
        assert "--transport" in result.output
        assert "--http-host" in result.output
        assert "--http-port" in result.output
        assert "--http-auth-token" in result.output
        assert "--http-auth-issuer" in result.output
        assert "--http-auth-audience" in result.output
