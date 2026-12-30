"""The API's MCP server: its JSON-RPC requests, and what their answers hold."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from clona._operations.operation import Operation
from clona._wire import AnswerForm, Request
from clona.errors import ClonaError, TransportError
from clona.models import McpTool, WireError, parse_object_list


def mcp_request(method: str, params: Mapping[str, Any] | None, *, request_id: int | str) -> Operation[dict[str, Any]]:
    payload: dict[str, Any] = {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": method,
    }
    if params is not None:
        payload["params"] = dict(params)
    return Operation(Request("POST", "/v1/mcp", payload), _read_response, AnswerForm.JSON)


def read_tools(response: Mapping[str, Any]) -> list[McpTool]:
    """The tools in the response to ``tools/list``."""
    _check_error(response)
    result = response.get("result")
    if not isinstance(result, Mapping):
        raise TransportError("missing MCP tools list", code="transport")
    return [McpTool.from_dict(item) for item in parse_object_list(result, "tools")]


def read_tool_result(name: str, response: Mapping[str, Any]) -> dict[str, Any]:
    """What the tool ``name`` answered, in the response to ``tools/call``. Raises the error of a call that failed."""
    _check_error(response)
    result = response.get("result")
    if not isinstance(result, Mapping):
        raise TransportError("missing MCP tool result", code="transport")
    if result.get("isError") is True:
        structured = result.get("structuredContent")
        if isinstance(structured, Mapping):
            err_obj = structured.get("error")
            if isinstance(err_obj, Mapping):
                raise WireError.from_dict(err_obj).to_error()
        raise ClonaError(f"MCP tool {name} returned error", code="mcp_tool_error")
    return dict(result)


def _read_response(response: Any) -> dict[str, Any]:
    if not isinstance(response, dict):
        raise TransportError("unexpected non-object MCP response", code="transport")
    return response


def _check_error(response: Mapping[str, Any]) -> None:
    """Raises the JSON-RPC error of ``response``, if it has one."""
    error = response.get("error")
    if isinstance(error, Mapping):
        raise ClonaError(str(error.get("message", "MCP error")), code="mcp_error")
