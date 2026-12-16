"""
FastMCP parses a string argument that is valid JSON before the tool runs,
unless the parameter is annotated as a plain ``str``. Tools that store a value
as text must still receive '{"job": 1}', '[1, 2, 3]' or 'null' unchanged.
"""

import pytest
from mcp.server.fastmcp.exceptions import ToolError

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


class TestSetValues:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", JSON_LIKE_TEXT + ["hello", "123", "true"])
    async def test_text_is_stored_as_written(
        self, mock_redis_connection_manager, value
    ):
        await mcp.call_tool("set", {"key": "k", "value": value})

        mock_redis_connection_manager.set.assert_called_once_with(
            "k", value.encode("utf-8")
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "value, stored",
        [(42, b"42"), (19.99, b"19.99"), ({"job": 1}, b'{"job": 1}')],
    )
    async def test_numbers_and_objects_are_still_accepted(
        self, mock_redis_connection_manager, value, stored
    ):
        await mcp.call_tool("set", {"key": "k", "value": value})

        mock_redis_connection_manager.set.assert_called_once_with("k", stored)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", [None, True, [1, 2]])
    async def test_other_types_are_rejected(self, mock_redis_connection_manager, value):
        with pytest.raises(ToolError):
            await mcp.call_tool("set", {"key": "k", "value": value})

        mock_redis_connection_manager.set.assert_not_called()


class TestPushValues:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("tool", ["lpush", "rpush"])
    @pytest.mark.parametrize("value", ['{"job": 1}', '{"job":1}', "null", "hello"])
    async def test_text_is_pushed_as_one_element(
        self, mock_redis_connection_manager, tool, value
    ):
        getattr(mock_redis_connection_manager, tool).return_value = 1

        await mcp.call_tool(tool, {"name": "q", "value": value})

        getattr(mock_redis_connection_manager, tool).assert_called_once_with("q", value)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("tool", ["lpush", "rpush"])
    @pytest.mark.parametrize("value", [["a", "b"], '["a", "b"]'])
    async def test_a_list_is_still_pushed_element_by_element(
        self, mock_redis_connection_manager, tool, value
    ):
        getattr(mock_redis_connection_manager, tool).return_value = 2

        await mcp.call_tool(tool, {"name": "q", "value": value})

        getattr(mock_redis_connection_manager, tool).assert_called_once_with(
            "q", "a", "b"
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("tool", ["lpush", "rpush"])
    @pytest.mark.parametrize("value", [None, True, {"job": 1}, [{"job": 1}], [None]])
    async def test_other_types_are_rejected(
        self, mock_redis_connection_manager, tool, value
    ):
        with pytest.raises(ToolError):
            await mcp.call_tool(tool, {"name": "q", "value": value})

        getattr(mock_redis_connection_manager, tool).assert_not_called()

    @pytest.mark.asyncio
    async def test_schemas_are_unchanged(self):
        tools = {tool.name: tool for tool in await mcp.list_tools()}
        scalar = [
            {"format": "binary", "type": "string"},
            {"type": "string"},
            {"type": "integer"},
            {"type": "number"},
        ]

        for tool in ("lpush", "rpush"):
            schema = tools[tool].inputSchema["properties"]["value"]
            assert schema["anyOf"] == [
                *scalar,
                {"items": {"anyOf": scalar}, "type": "array"},
            ]
        assert tools["set"].inputSchema["properties"]["value"]["anyOf"] == [
            {"type": "string"},
            {"format": "binary", "type": "string"},
            {"type": "integer"},
            {"type": "number"},
            {"additionalProperties": True, "type": "object"},
        ]
