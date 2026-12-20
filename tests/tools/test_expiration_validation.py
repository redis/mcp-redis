"""
Tests for the expiration argument of the write tools.

Redis deletes a key at once when EXPIRE gets a negative timeout, so a negative
value must be refused before the tool writes anything.
"""

import pytest

from src.common.validation import check_expiration
from src.tools.hash import hset
from src.tools.json import json_set
from src.tools.list import lpush, rpush
from src.tools.misc import expire
from src.tools.set import sadd
from src.tools.sorted_set import zadd
from src.tools.stream import xadd

# (tool call with the given expiration, name of the expiration parameter)
WRITE_TOOLS = [
    pytest.param(lambda n: sadd("k", "v", n), "expire_seconds", id="sadd"),
    pytest.param(lambda n: hset("k", "f", "v", n), "expire_seconds", id="hset"),
    pytest.param(
        lambda n: json_set("k", "$", '{"a": 1}', n), "expire_seconds", id="json_set"
    ),
    pytest.param(lambda n: lpush("k", "v", n), "expire", id="lpush"),
    pytest.param(lambda n: rpush("k", "v", n), "expire", id="rpush"),
    pytest.param(lambda n: zadd("k", 1.0, "m", n), "expiration", id="zadd"),
    pytest.param(lambda n: xadd("k", {"a": "b"}, n), "expiration", id="xadd"),
]


class TestNegativeExpiration:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("call, param", WRITE_TOOLS)
    @pytest.mark.parametrize("value", [-1, -3600])
    async def test_negative_expiration_is_rejected_before_any_write(
        self, mock_redis_connection_manager, call, param, value
    ):
        result = await call(value)

        assert f"{param} must not be negative" in result
        assert not mock_redis_connection_manager.method_calls

    @pytest.mark.asyncio
    @pytest.mark.parametrize("call, param", WRITE_TOOLS)
    @pytest.mark.parametrize("value", [9223372036854775808, 9223372036854775])
    async def test_overflow_expiration_is_rejected_before_any_write(
        self, mock_redis_connection_manager, call, param, value
    ):
        result = await call(value)

        assert f"{param} is too large" in result
        assert not mock_redis_connection_manager.method_calls

    @pytest.mark.asyncio
    @pytest.mark.parametrize("call, param", WRITE_TOOLS)
    async def test_zero_expiration_still_means_no_expiration(
        self, mock_redis_connection_manager, call, param
    ):
        result = await call(0)

        assert "must not be negative" not in result
        mock_redis_connection_manager.expire.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("call, param", WRITE_TOOLS)
    async def test_positive_expiration_is_applied(
        self, mock_redis_connection_manager, call, param
    ):
        result = await call(60)

        assert "must not be negative" not in result
        mock_redis_connection_manager.expire.assert_called_once_with("k", 60)


class TestCheckExpiration:
    @pytest.mark.parametrize("value", [None, 0, 1, 86400])
    def test_accepts_none_zero_and_positive(self, value):
        assert check_expiration(value, "expire") is None

    def test_rejects_negative_and_names_the_parameter(self):
        message = check_expiration(-1, "expire")

        assert message is not None
        assert message.startswith("expire must not be negative")

    @pytest.mark.parametrize("value", [9223372036854775808, 9223372036854775])
    def test_rejects_overflow_and_names_the_parameter(self, value):
        message = check_expiration(value, "expiration")

        assert message is not None
        assert message.startswith("expiration is too large")


class TestExpireTool:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", [0, -1, -3600])
    async def test_non_positive_timeout_is_rejected_before_redis_is_called(
        self, mock_redis_connection_manager, value
    ):
        result = await expire("k", value)

        assert "expire_seconds must be positive" in result
        assert not mock_redis_connection_manager.method_calls

    @pytest.mark.asyncio
    async def test_positive_timeout_is_set(self, mock_redis_connection_manager):
        mock_redis_connection_manager.expire.return_value = True

        result = await expire("k", 60)

        assert result == "Expiration set to 60 seconds for 'k'."
        mock_redis_connection_manager.expire.assert_called_once_with("k", 60)
