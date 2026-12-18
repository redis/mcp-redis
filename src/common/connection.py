import logging
from typing import Optional, Type, Union

import redis
from redis import Redis
from redis.cluster import RedisCluster

from src.common.config import REDIS_CFG, is_entraid_auth_enabled
from src.common.entraid_auth import (
    create_credential_provider,
    EntraIDAuthenticationError,
)
from src.common.subscription_manager import SubscriptionManager
from src.version import __version__

_logger = logging.getLogger(__name__)

# Must stay comfortably above the maximum blocking duration (5000 ms in xreadgroup)
# so blocking commands do not race redis-py's default 5s socket_timeout (>= 8.0).
DEFAULT_SOCKET_TIMEOUT_SECONDS = 10

# Every pub/sub subscription holds one connection for as long as it is open. A few spare ones let a
# subscribe over the limit be refused by SubscriptionManager (with its own message) instead of
# failing because the pool ran out first.
SUBSCRIPTION_MAX_CONNECTIONS = SubscriptionManager.MAX_ACTIVE_SUBSCRIPTIONS + 10


class RedisConnectionManager:
    # One client per decoding mode. A client that decodes replies to str cannot read a binary value
    # (a vector stored as float32 bytes), and one that does not decode would return bytes from every
    # other tool, so they cannot share a single instance.
    _instance: Optional[Redis] = None
    _binary_instance: Optional[Redis] = None
    # Pub/sub subscriptions pin a connection each, so they get a pool of their own and cannot
    # starve the commands of the other tools. Created on first use.
    _subscription_instance: Optional[Redis] = None

    @classmethod
    def get_connection(cls, decode_responses=True) -> Redis:
        if decode_responses:
            if cls._instance is None:
                cls._instance = cls._create_connection(decode_responses=True)
            return cls._instance
        if cls._binary_instance is None:
            cls._binary_instance = cls._create_connection(decode_responses=False)
        return cls._binary_instance

    @classmethod
    def get_subscription_connection(cls) -> Redis:
        if cls._subscription_instance is None:
            # Payloads can be binary, so replies are not decoded.
            cls._subscription_instance = cls._create_connection(
                decode_responses=False, max_connections=SUBSCRIPTION_MAX_CONNECTIONS
            )
        return cls._subscription_instance

    @classmethod
    def _create_connection(
        cls, decode_responses: bool, max_connections: int = 10
    ) -> Redis:
        try:
            # Create Entra ID credential provider if configured
            credential_provider = None
            if is_entraid_auth_enabled():
                try:
                    credential_provider = create_credential_provider()
                except EntraIDAuthenticationError as e:
                    _logger.error(
                        "Failed to create Entra ID credential provider: %s", e
                    )
                    raise

            if REDIS_CFG["cluster_mode"]:
                redis_class: Type[Union[Redis, RedisCluster]] = (
                    redis.cluster.RedisCluster
                )
                connection_params = {
                    "host": REDIS_CFG["host"],
                    "port": REDIS_CFG["port"],
                    "username": REDIS_CFG["username"],
                    "password": REDIS_CFG["password"],
                    "ssl": REDIS_CFG["ssl"],
                    "ssl_ca_path": REDIS_CFG["ssl_ca_path"],
                    "ssl_keyfile": REDIS_CFG["ssl_keyfile"],
                    "ssl_certfile": REDIS_CFG["ssl_certfile"],
                    "ssl_cert_reqs": REDIS_CFG["ssl_cert_reqs"],
                    "ssl_ca_certs": REDIS_CFG["ssl_ca_certs"],
                    "decode_responses": decode_responses,
                    "lib_name": f"redis-py(mcp-server_v{__version__})",
                    "max_connections_per_node": max_connections,
                    "socket_timeout": DEFAULT_SOCKET_TIMEOUT_SECONDS,
                }

                # Add credential provider if available
                if credential_provider:
                    connection_params["credential_provider"] = credential_provider
                    # Note: Azure Redis Enterprise with EntraID uses plain text connections
                    # SSL setting is controlled by REDIS_SSL environment variable
            else:
                redis_class: Type[Union[Redis, RedisCluster]] = redis.Redis
                connection_params = {
                    "host": REDIS_CFG["host"],
                    "port": REDIS_CFG["port"],
                    "db": REDIS_CFG["db"],
                    "username": REDIS_CFG["username"],
                    "password": REDIS_CFG["password"],
                    "ssl": REDIS_CFG["ssl"],
                    "ssl_ca_path": REDIS_CFG["ssl_ca_path"],
                    "ssl_keyfile": REDIS_CFG["ssl_keyfile"],
                    "ssl_certfile": REDIS_CFG["ssl_certfile"],
                    "ssl_cert_reqs": REDIS_CFG["ssl_cert_reqs"],
                    "ssl_ca_certs": REDIS_CFG["ssl_ca_certs"],
                    "decode_responses": decode_responses,
                    "lib_name": f"redis-py(mcp-server_v{__version__})",
                    "max_connections": max_connections,
                    "socket_timeout": DEFAULT_SOCKET_TIMEOUT_SECONDS,
                }

                # Add credential provider if available
                if credential_provider:
                    connection_params["credential_provider"] = credential_provider
                    # Note: Azure Redis Enterprise with EntraID uses plain text connections
                    # SSL setting is controlled by REDIS_SSL environment variable

            return redis_class(**connection_params)

        except redis.exceptions.ConnectionError:
            _logger.error("Failed to connect to Redis server")
            raise
        except redis.exceptions.AuthenticationError:
            _logger.error("Authentication failed")
            raise
        except redis.exceptions.TimeoutError:
            _logger.error("Connection timed out")
            raise
        except redis.exceptions.ResponseError as e:
            _logger.error("Response error: %s", e)
            raise
        except redis.exceptions.RedisError as e:
            _logger.error("Redis error: %s", e)
            raise
        except redis.exceptions.ClusterError as e:
            _logger.error("Redis Cluster error: %s", e)
            raise
        except Exception as e:
            _logger.error("Unexpected error: %s", e)
            raise
