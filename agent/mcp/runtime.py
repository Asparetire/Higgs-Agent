from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from agent.mcp.connection import McpClientFactory, McpConnection
from agent.mcp.tool import McpToolWrapper
from agent.mcp.types import McpProactiveSourceSpec, McpServerSpec


@dataclass(frozen=True)
class McpBoundTool:
    tool: McpToolWrapper
    risk: str


@dataclass
class McpServerBinding:
    """Prepared MCP server and tools owned by one plugin generation."""

    spec: McpServerSpec
    connection: McpConnection
    tools: tuple[McpBoundTool, ...]

    @classmethod
    async def prepare(
        cls,
        spec: McpServerSpec,
        *,
        client_factory: McpClientFactory | None = None,
    ) -> "McpServerBinding":
        connection = (
            McpConnection(spec, client_factory=client_factory)
            if client_factory is not None
            else McpConnection(spec)
        )
        try:
            infos = await connection.connect()
            tools = tuple(
                McpBoundTool(
                    tool=McpToolWrapper(connection, info),
                    risk=spec.risk_for(info.name),
                )
                for info in infos
            )
            return cls(spec=spec, connection=connection, tools=tools)
        except BaseException:
            await connection.close()
            raise

    async def close(self) -> None:
        await self.connection.close()


@dataclass(frozen=True)
class BoundMcpProactiveSource:
    spec: McpProactiveSourceSpec
    server: McpServerBinding

    @property
    def server_name(self) -> str:
        return self.spec.server

    @property
    def channel(self) -> str:
        return self.spec.channel

    async def call(
        self,
        tool_name: str,
        arguments: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> Any:
        return await self.server.connection.call(
            tool_name,
            arguments,
            timeout=timeout,
        )

    def to_mapping(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "server": self.spec.server,
            "channel": self.spec.channel,
        }
        for field_name in ("get_tool", "ack_tool", "poll_tool"):
            value = getattr(self.spec, field_name)
            if value:
                result[field_name] = value
        return result
