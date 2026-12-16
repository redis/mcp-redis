"""
Unit tests for src/common/connection.py
"""

from unittest.mock import Mock, patch

import pytest
from redis.exceptions import ConnectionError

from src.common.connection import RedisConnectionManager


class TestRedisConnectionManager:
    """Test cases for RedisConnectionManager class."""

    def setup_method(self):
        """Set up test fixtures."""
        # Reset singleton instance before each test
        RedisConnectionManager._instance = None
        RedisConnectionManager._binary_instance = None
        RedisConnectionManager._subscription_instance = None

    def teardown_method(self):
        """Clean up after each test."""
        # Reset singleton instance after each test
        RedisConnectionManager._instance = None
        RedisConnectionManager._binary_instance = None
        RedisConnectionManager._subscription_instance = None

    @patch("src.common.connection.redis.Redis")
    @patch("src.common.connection.REDIS_CFG")
    def test_get_connection_standalone_mode(self, mock_config, mock_redis_class):
        """Test getting connection in standalone mode."""
        mock_config.__getitem__.side_effect = lambda key: {
            "cluster_mode": False,
            "host": "localhost",
            "port": 6379,
            "db": 0,
            "username": None,
            "password": "",
            "ssl": False,
            "ssl_ca_path": None,
            "ssl_keyfile": None,
            "ssl_certfile": None,
            "ssl_cert_reqs": "required",
            "ssl_ca_certs": None,
        }[key]

        mock_redis_instance = Mock()
        mock_redis_class.return_value = mock_redis_instance

        connection = RedisConnectionManager.get_connection()

        assert connection == mock_redis_instance
        mock_redis_class.assert_called_once()

        # Verify connection parameters
        call_args = mock_redis_class.call_args[1]
        assert call_args["host"] == "localhost"
        assert call_args["port"] == 6379
        assert call_args["db"] == 0
        assert call_args["decode_responses"] is True
        assert call_args["max_connections"] == 10
        assert "lib_name" in call_args

    @patch("src.common.connection.redis.cluster.RedisCluster")
    @patch("src.common.connection.REDIS_CFG")
    def test_get_connection_cluster_mode(self, mock_config, mock_cluster_class):
        """Test getting connection in cluster mode."""
        mock_config.__getitem__.side_effect = lambda key: {
            "cluster_mode": True,
            "host": "localhost",
            "port": 6379,
            "username": "testuser",
            "password": "testpass",
            "ssl": True,
            "ssl_ca_path": "/path/to/ca.pem",
            "ssl_keyfile": "/path/to/key.pem",
            "ssl_certfile": "/path/to/cert.pem",
            "ssl_cert_reqs": "required",
            "ssl_ca_certs": "/path/to/ca-bundle.pem",
        }[key]

        mock_cluster_instance = Mock()
        mock_cluster_class.return_value = mock_cluster_instance

        connection = RedisConnectionManager.get_connection()

        assert connection == mock_cluster_instance
        mock_cluster_class.assert_called_once()

        # Verify connection parameters
        call_args = mock_cluster_class.call_args[1]
        assert call_args["host"] == "localhost"
        assert call_args["port"] == 6379
        assert call_args["username"] == "testuser"
        assert call_args["password"] == "testpass"
        assert call_args["ssl"] is True
        assert call_args["ssl_ca_path"] == "/path/to/ca.pem"
        assert call_args["decode_responses"] is True
        assert call_args["max_connections_per_node"] == 10
        assert "lib_name" in call_args

    @patch("src.common.connection.redis.Redis")
    @patch("src.common.connection.REDIS_CFG")
    def test_get_connection_singleton_behavior(self, mock_config, mock_redis_class):
        """Test that get_connection returns the same instance (singleton behavior)."""
        mock_config.__getitem__.side_effect = lambda key: {
            "cluster_mode": False,
            "host": "localhost",
            "port": 6379,
            "db": 0,
            "username": None,
            "password": "",
            "ssl": False,
            "ssl_ca_path": None,
            "ssl_keyfile": None,
            "ssl_certfile": None,
            "ssl_cert_reqs": "required",
            "ssl_ca_certs": None,
        }[key]

        mock_redis_instance = Mock()
        mock_redis_class.return_value = mock_redis_instance

        # First call
        connection1 = RedisConnectionManager.get_connection()
        # Second call
        connection2 = RedisConnectionManager.get_connection()

        assert connection1 == connection2
        assert connection1 == mock_redis_instance
        # Redis class should only be called once
        mock_redis_class.assert_called_once()

    @patch("src.common.connection.redis.Redis")
    @patch("src.common.connection.REDIS_CFG")
    def test_get_connection_with_decode_responses_false(
        self, mock_config, mock_redis_class
    ):
        """Test getting connection with decode_responses=False."""
        mock_config.__getitem__.side_effect = lambda key: {
            "cluster_mode": False,
            "host": "localhost",
            "port": 6379,
            "db": 0,
            "username": None,
            "password": "",
            "ssl": False,
            "ssl_ca_path": None,
            "ssl_keyfile": None,
            "ssl_certfile": None,
            "ssl_cert_reqs": "required",
            "ssl_ca_certs": None,
        }[key]

        mock_redis_instance = Mock()
        mock_redis_class.return_value = mock_redis_instance

        connection = RedisConnectionManager.get_connection(decode_responses=False)
        assert connection == mock_redis_instance

        call_args = mock_redis_class.call_args[1]
        assert call_args["decode_responses"] is False

    @patch("src.common.connection.redis.Redis")
    @patch("src.common.connection.REDIS_CFG")
    def test_get_connection_with_ssl_configuration(self, mock_config, mock_redis_class):
        """Test getting connection with SSL configuration."""
        mock_config.__getitem__.side_effect = lambda key: {
            "cluster_mode": False,
            "host": "redis.example.com",
            "port": 6380,
            "db": 1,
            "username": "ssluser",
            "password": "sslpass",
            "ssl": True,
            "ssl_ca_path": "/path/to/ca.pem",
            "ssl_keyfile": "/path/to/key.pem",
            "ssl_certfile": "/path/to/cert.pem",
            "ssl_cert_reqs": "optional",
            "ssl_ca_certs": "/path/to/ca-bundle.pem",
        }[key]

        mock_redis_instance = Mock()
        mock_redis_class.return_value = mock_redis_instance

        connection = RedisConnectionManager.get_connection()
        assert connection == mock_redis_instance

        call_args = mock_redis_class.call_args[1]
        assert call_args["ssl"] is True
        assert call_args["ssl_ca_path"] == "/path/to/ca.pem"
        assert call_args["ssl_keyfile"] == "/path/to/key.pem"
        assert call_args["ssl_certfile"] == "/path/to/cert.pem"
        assert call_args["ssl_cert_reqs"] == "optional"
        assert call_args["ssl_ca_certs"] == "/path/to/ca-bundle.pem"

    @patch("src.common.connection.redis.Redis")
    @patch("src.common.connection.REDIS_CFG")
    def test_get_connection_includes_version_in_lib_name(
        self, mock_config, mock_redis_class
    ):
        """Test that connection includes version information in lib_name."""
        mock_config.__getitem__.side_effect = lambda key: {
            "cluster_mode": False,
            "host": "localhost",
            "port": 6379,
            "db": 0,
            "username": None,
            "password": "",
            "ssl": False,
            "ssl_ca_path": None,
            "ssl_keyfile": None,
            "ssl_certfile": None,
            "ssl_cert_reqs": "required",
            "ssl_ca_certs": None,
        }[key]

        mock_redis_instance = Mock()
        mock_redis_class.return_value = mock_redis_instance

        with patch("src.common.connection.__version__", "1.0.0"):
            connection = RedisConnectionManager.get_connection()

            assert connection == mock_redis_instance

            call_args = mock_redis_class.call_args[1]
            assert "redis-py(mcp-server_v1.0.0)" in call_args["lib_name"]

    @patch("src.common.connection.redis.Redis")
    @patch("src.common.connection.REDIS_CFG")
    def test_connection_error_handling(self, mock_config, mock_redis_class):
        """Test connection error handling."""
        mock_config.__getitem__.side_effect = lambda key: {
            "cluster_mode": False,
            "host": "localhost",
            "port": 6379,
            "db": 0,
            "username": None,
            "password": "",
            "ssl": False,
            "ssl_ca_path": None,
            "ssl_keyfile": None,
            "ssl_certfile": None,
            "ssl_cert_reqs": "required",
            "ssl_ca_certs": None,
        }[key]

        # Mock Redis constructor to raise ConnectionError
        mock_redis_class.side_effect = ConnectionError("Connection refused")

        with pytest.raises(ConnectionError, match="Connection refused"):
            RedisConnectionManager.get_connection()

    @patch("src.common.connection.redis.cluster.RedisCluster")
    @patch("src.common.connection.REDIS_CFG")
    def test_cluster_connection_error_handling(self, mock_config, mock_cluster_class):
        """Test cluster connection error handling."""
        mock_config.__getitem__.side_effect = lambda key: {
            "cluster_mode": True,
            "host": "localhost",
            "port": 6379,
            "username": None,
            "password": "",
            "ssl": False,
            "ssl_ca_path": None,
            "ssl_keyfile": None,
            "ssl_certfile": None,
            "ssl_cert_reqs": "required",
            "ssl_ca_certs": None,
        }[key]

        # Mock RedisCluster constructor to raise ConnectionError
        mock_cluster_class.side_effect = ConnectionError("Cluster connection failed")

        with pytest.raises(ConnectionError, match="Cluster connection failed"):
            RedisConnectionManager.get_connection()

    def test_reset_instance(self):
        """Test that the singleton instance can be reset."""
        # Set up a mock instance
        mock_instance = Mock()
        RedisConnectionManager._instance = mock_instance

        # Verify instance is set
        assert RedisConnectionManager._instance == mock_instance

        # Reset instance
        RedisConnectionManager._instance = None

        # Verify instance is reset
        assert RedisConnectionManager._instance is None

    @patch("src.common.connection.redis.Redis")
    @patch("src.common.connection.REDIS_CFG")
    def test_connection_parameters_filtering(self, mock_config, mock_redis_class):
        """Test that None values are properly handled in connection parameters."""
        mock_config.__getitem__.side_effect = lambda key: {
            "cluster_mode": False,
            "host": "localhost",
            "port": 6379,
            "db": 0,
            "username": None,  # This should be passed as None
            "password": "",  # This should be passed as empty string
            "ssl": False,
            "ssl_ca_path": None,
            "ssl_keyfile": None,
            "ssl_certfile": None,
            "ssl_cert_reqs": "required",
            "ssl_ca_certs": None,
        }[key]

        mock_redis_instance = Mock()
        mock_redis_class.return_value = mock_redis_instance

        connection = RedisConnectionManager.get_connection()

        assert connection == mock_redis_instance

        call_args = mock_redis_class.call_args[1]
        assert call_args["username"] is None
        assert call_args["password"] == ""
        assert call_args["ssl_ca_path"] is None

    @patch("src.common.connection.redis.Redis")
    @patch("src.common.connection.REDIS_CFG")
    def test_binary_connection_is_separate_from_the_decoding_one(
        self, mock_config, mock_redis_class
    ):
        """decode_responses=False must not be answered with the client created for True, or the
        other way round: a decoding client cannot read a binary value, and a binary one would make
        every other tool return bytes."""
        mock_config.__getitem__.side_effect = lambda key: {
            "cluster_mode": False,
            "host": "localhost",
            "port": 6379,
            "db": 0,
            "username": None,
            "password": "",
            "ssl": False,
            "ssl_ca_path": None,
            "ssl_keyfile": None,
            "ssl_certfile": None,
            "ssl_cert_reqs": "required",
            "ssl_ca_certs": None,
        }[key]
        mock_redis_class.side_effect = lambda **kwargs: Mock(
            decode_responses=kwargs["decode_responses"]
        )

        text = RedisConnectionManager.get_connection()
        binary = RedisConnectionManager.get_connection(decode_responses=False)

        assert text is not binary
        assert text.decode_responses is True
        assert binary.decode_responses is False
        # each one is created once and reused
        assert RedisConnectionManager.get_connection() is text
        assert RedisConnectionManager.get_connection(decode_responses=False) is binary
        assert mock_redis_class.call_count == 2

    @patch("src.common.connection.redis.Redis")
    @patch("src.common.connection.REDIS_CFG")
    def test_binary_connection_asked_first_does_not_turn_the_default_binary(
        self, mock_config, mock_redis_class
    ):
        """The first tool to run used to decide the mode for the whole process."""
        mock_config.__getitem__.side_effect = lambda key: {
            "cluster_mode": False,
            "host": "localhost",
            "port": 6379,
            "db": 0,
            "username": None,
            "password": "",
            "ssl": False,
            "ssl_ca_path": None,
            "ssl_keyfile": None,
            "ssl_certfile": None,
            "ssl_cert_reqs": "required",
            "ssl_ca_certs": None,
        }[key]
        mock_redis_class.side_effect = lambda **kwargs: Mock(
            decode_responses=kwargs["decode_responses"]
        )

        RedisConnectionManager.get_connection(decode_responses=False)
        assert RedisConnectionManager.get_connection().decode_responses is True

    @staticmethod
    def _standalone_config(mock_config):
        mock_config.__getitem__.side_effect = lambda key: {
            "cluster_mode": False,
            "host": "localhost",
            "port": 6379,
            "db": 0,
            "username": None,
            "password": "",
            "ssl": False,
            "ssl_ca_path": None,
            "ssl_keyfile": None,
            "ssl_certfile": None,
            "ssl_cert_reqs": "required",
            "ssl_ca_certs": None,
        }[key]

    @patch("src.common.connection.redis.Redis")
    @patch("src.common.connection.REDIS_CFG")
    def test_subscription_connection_has_its_own_pool(
        self, mock_config, mock_redis_class
    ):
        """Subscriptions hold a connection each, so they must not share the 10-connection pool."""
        from src.common.connection import SUBSCRIPTION_MAX_CONNECTIONS
        from src.common.subscription_manager import SubscriptionManager

        self._standalone_config(mock_config)
        mock_redis_class.side_effect = lambda **kwargs: Mock(**kwargs)

        shared = RedisConnectionManager.get_connection()
        subscription = RedisConnectionManager.get_subscription_connection()

        assert subscription is not shared
        assert shared.max_connections == 10
        assert subscription.max_connections == SUBSCRIPTION_MAX_CONNECTIONS
        assert (
            subscription.max_connections > SubscriptionManager.MAX_ACTIVE_SUBSCRIPTIONS
        )
        assert subscription.decode_responses is False
        assert subscription.socket_timeout > 5
        # same server settings as the shared client
        assert (subscription.host, subscription.port, subscription.db) == (
            shared.host,
            shared.port,
            shared.db,
        )
        # created once and reused
        assert RedisConnectionManager.get_subscription_connection() is subscription
        assert mock_redis_class.call_count == 2

    @patch("src.common.connection.redis.Redis")
    @patch("src.common.connection.REDIS_CFG")
    def test_subscription_connection_is_created_lazily(
        self, mock_config, mock_redis_class
    ):
        """Nothing extra is opened for servers that never use pub/sub."""
        self._standalone_config(mock_config)

        RedisConnectionManager.get_connection()
        RedisConnectionManager.get_connection(decode_responses=False)

        assert mock_redis_class.call_count == 2
        assert RedisConnectionManager._subscription_instance is None

    @patch("src.common.connection.redis.cluster.RedisCluster")
    @patch("src.common.connection.REDIS_CFG")
    def test_subscription_connection_cluster_mode(
        self, mock_config, mock_cluster_class
    ):
        """In cluster mode the subscription client is sized per node."""
        from src.common.connection import SUBSCRIPTION_MAX_CONNECTIONS

        mock_config.__getitem__.side_effect = lambda key: {
            "cluster_mode": True,
            "host": "localhost",
            "port": 6379,
            "username": None,
            "password": "",
            "ssl": False,
            "ssl_ca_path": None,
            "ssl_keyfile": None,
            "ssl_certfile": None,
            "ssl_cert_reqs": "required",
            "ssl_ca_certs": None,
        }[key]

        RedisConnectionManager.get_subscription_connection()

        call_args = mock_cluster_class.call_args[1]
        assert call_args["max_connections_per_node"] == SUBSCRIPTION_MAX_CONNECTIONS
        assert call_args["decode_responses"] is False
        assert call_args["socket_timeout"] > 5

    @patch("src.common.connection.redis.Redis")
    @patch("src.common.connection.REDIS_CFG")
    def test_standalone_connection_sets_socket_timeout_above_max_block_ms(
        self, mock_config, mock_redis_class
    ):
        """socket_timeout must exceed the 5000 ms max block_ms in xreadgroup."""
        mock_config.__getitem__.side_effect = lambda key: {
            "cluster_mode": False,
            "host": "localhost",
            "port": 6379,
            "db": 0,
            "username": None,
            "password": "",
            "ssl": False,
            "ssl_ca_path": None,
            "ssl_keyfile": None,
            "ssl_certfile": None,
            "ssl_cert_reqs": "required",
            "ssl_ca_certs": None,
        }[key]

        RedisConnectionManager.get_connection(decode_responses=False)

        call_args = mock_redis_class.call_args[1]
        assert "socket_timeout" in call_args
        assert call_args["socket_timeout"] > 5

    @patch("src.common.connection.redis.cluster.RedisCluster")
    @patch("src.common.connection.REDIS_CFG")
    def test_cluster_connection_sets_socket_timeout_above_max_block_ms(
        self, mock_config, mock_cluster_class
    ):
        """Cluster connections also set socket_timeout above the 5000 ms max block_ms."""
        mock_config.__getitem__.side_effect = lambda key: {
            "cluster_mode": True,
            "host": "localhost",
            "port": 6379,
            "username": None,
            "password": "",
            "ssl": False,
            "ssl_ca_path": None,
            "ssl_keyfile": None,
            "ssl_certfile": None,
            "ssl_cert_reqs": "required",
            "ssl_ca_certs": None,
        }[key]

        RedisConnectionManager.get_connection(decode_responses=False)

        call_args = mock_cluster_class.call_args[1]
        assert "socket_timeout" in call_args
        assert call_args["socket_timeout"] > 5
