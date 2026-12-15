"""
FastMCP parses a string argument that is valid JSON before the tool runs,
unless the parameter is annotated as a plain ``str``. Tools that store a value
as text must still receive '{"job": 1}', '[1, 2, 3]' or 'null' unchanged.
"""

import pytest

from src.common.server import mcp, load_tools

load_tools()


JSON_LIKE_TEXT = ['{"job": 1}', '{"job":1}', "[1, 2, 3]", '["a", "b"]', "null"]


class TestJsonLikeTextValues:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", JSON_LIKE_TEXT)
    async def test_hset_stores_the_text_unchanged(
        self, mock_redis_connection_manager, value
    ):
        await mcp.call_tool("hset", {"name": "h", "key": "f", "value": value})

        mock_redis_connection_manager.hset.assert_called_once_with("h", "f", value)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", JSON_LIKE_TEXT)
    async def test_lrem_removes_the_text_unchanged(
        self, mock_redis_connection_manager, value
    ):
        mock_redis_connection_manager.lrem.return_value = 1

        await mcp.call_tool("lrem", {"name": "l", "count": 0, "element": value})

        mock_redis_connection_manager.lrem.assert_called_once_with("l", 0, value)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("value, stored", [(42, "42"), (19.99, "19.99")])
    async def test_numbers_are_still_accepted(
        self, mock_redis_connection_manager, value, stored
    ):
        mock_redis_connection_manager.lrem.return_value = 1

        await mcp.call_tool("hset", {"name": "h", "key": "f", "value": value})
        await mcp.call_tool("lrem", {"name": "l", "count": 0, "element": value})

        mock_redis_connection_manager.hset.assert_called_once_with("h", "f", stored)
        mock_redis_connection_manager.lrem.assert_called_once_with("l", 0, stored)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", ["hello", "123", "1.50", "true", '"quoted"'])
    async def test_plain_text_is_unchanged(self, mock_redis_connection_manager, value):
        await mcp.call_tool("hset", {"name": "h", "key": "f", "value": value})

        mock_redis_connection_manager.hset.assert_called_once_with("h", "f", value)

    @pytest.mark.asyncio
    async def test_schema_still_allows_a_string_or_a_number(self):
        tools = {tool.name: tool for tool in await mcp.list_tools()}

        for tool, argument in (("hset", "value"), ("lrem", "element")):
            schema = tools[tool].inputSchema["properties"][argument]
            assert schema["anyOf"] == [
                {"type": "string"},
                {"type": "integer"},
                {"type": "number"},
            ]
