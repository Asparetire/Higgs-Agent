"""McpServerRegistry: 管理多个 MCP server 连接，持久化到 mcp_servers.json。"""

import asyncio
import json
import logging
from pathlib import Path
from typing import Any

from agent.mcp.client import McpClient
from agent.mcp.connection import McpConnection
from agent.mcp.tool import McpToolWrapper
from agent.mcp.types import McpServerSpec
from agent.tools.registry import ToolRegistry

logger = logging.getLogger(__name__)


class McpServerRegistry:
    """管理 MCP server 连接生命周期，并将工具同步进 ToolRegistry。

    持久化格式（mcp_servers.json）：
    {
      "servers": {
        "calendar": {
          "command": ["python", "/path/to/run_server.py"],
          "env": {"GOOGLE_CLIENT_ID": "..."}
        }
      }
    }
    """

    def __init__(self, config_path: Path, tool_registry: ToolRegistry) -> None:
        self._config_path = config_path
        self._tool_registry = tool_registry
        self._connections: dict[str, McpConnection] = {}
        self._server_tools: dict[str, list[str]] = (
            {}
        )  # server_name -> 已注册的工具名列表
        self._connect_task: asyncio.Task[None] | None = None
        self._controller: Any = None

    def bind_controller(self, controller: Any) -> None:
        self._controller = controller

    async def load_and_connect_all(self) -> None:
        """启动时读取持久化配置，重连所有 server。"""
        async def connect_one(name: str, cfg: dict[str, Any]) -> None:
            try:
                await self._connect(name, cfg["command"], cfg.get("env"), cfg.get("cwd"))
            except Exception as e:
                logger.error("[mcp] 重连 %r 失败: %s", name, e)

        await asyncio.gather(
            *(
                connect_one(name, cfg)
                for name, cfg in self._load_raw_configs().items()
            )
        )

    def start_connect_all_background(self) -> None:
        """后台重连所有 server，不阻塞主服务启动。"""
        if self._controller is not None:
            return
        if self._connect_task is None or self._connect_task.done():
            self._connect_task = asyncio.create_task(
                self.load_and_connect_all(),
                name="mcp_connect_all",
            )

    async def shutdown(self) -> None:
        if self._controller is not None:
            return
        if self._connect_task is not None and not self._connect_task.done():
            self._connect_task.cancel()
            try:
                await self._connect_task
            except asyncio.CancelledError:
                pass
        connections = list(self._connections.values())
        self._connections.clear()
        self._server_tools.clear()
        await asyncio.gather(
            *(connection.close() for connection in connections),
            return_exceptions=True,
        )

    async def add(
        self,
        name: str,
        command: list[str],
        env: dict[str, str] | None = None,
        cwd: str | None = None,
    ) -> str:
        if self._controller is not None:
            return await self._controller.add_workspace_mcp(
                name=name,
                command=command,
                env=env,
                cwd=cwd,
            )
        if name in self._connections:
            return f"MCP server {name!r} 已存在。如需更新，请先 mcp_remove 再重新添加。"
        try:
            tool_names = await self._connect(name, command, env, cwd)
        except Exception as e:
            return f"连接 MCP server {name!r} 失败：{e}"
        self._save()
        return (
            f"已连接 MCP server {name!r}，注册了 {len(tool_names)} 个工具：\n"
            + "\n".join(f"- {n}" for n in tool_names)
        )

    async def remove(self, name: str) -> str:
        if self._controller is not None:
            return await self._controller.remove_workspace_mcp(name)
        if name not in self._connections:
            return f"MCP server {name!r} 不存在，当前已注册：{list(self._connections.keys()) or '无'}"
        for tool_name in self._server_tools.pop(name, []):
            self._tool_registry.unregister(tool_name)
        await self._connections.pop(name).close()
        self._save()
        return f"已注销 MCP server {name!r}。"

    def list_servers(self) -> str:
        if self._controller is not None:
            return self._controller.list_mcp_servers()
        if not self._connections:
            return "当前没有已注册的 MCP server。"
        lines = []
        for name in self._connections:
            tools = self._server_tools.get(name, [])
            lines.append(f"- {name}（{len(tools)} 个工具）：{', '.join(tools) or '无'}")
        return "\n".join(lines)

    async def _connect(
        self,
        name: str,
        command: list[str],
        env: dict[str, str] | None,
        cwd: str | None = None,
    ) -> list[str]:
        spec = McpServerSpec(
            name=name,
            command=tuple(command),
            env=env or {},
            cwd=cwd,
        )
        connection = McpConnection(spec, client_factory=McpClient)
        tool_infos = await connection.connect()
        tool_names = []
        try:
            for info in tool_infos:
                wrapper = McpToolWrapper(connection, info)
                self._tool_registry.register(
                    wrapper,
                    risk=spec.risk_for(info.name),
                    source_type="mcp",
                    source_name=name,
                )
                tool_names.append(wrapper.name)
        except BaseException:
            for tool_name in tool_names:
                self._tool_registry.unregister(tool_name)
            await connection.close()
            raise
        self._connections[name] = connection
        self._server_tools[name] = tool_names
        return tool_names

    @property
    def workspace(self) -> Path:
        return self._config_path.parent

    async def call(
        self,
        server: str,
        tool_name: str,
        arguments: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> str:
        if self._controller is not None:
            return await self._controller.call_mcp(
                server,
                tool_name,
                arguments,
                timeout=timeout,
            )
        connection = self._connections.get(server)
        if connection is None:
            config = self._load_raw_configs().get(server)
            if config is None:
                raise RuntimeError(f"unknown MCP server: {server}")
            await self._connect(
                server,
                config["command"],
                config.get("env"),
                config.get("cwd"),
            )
            connection = self._connections[server]
        return await connection.call(
            tool_name,
            arguments,
            timeout=timeout,
        )

    def _load_raw_configs(self) -> dict[str, Any]:
        if not self._config_path.exists():
            return {}
        try:
            data = json.loads(self._config_path.read_text(encoding="utf-8"))
            return data.get("servers", {})
        except Exception as e:
            logger.warning("[mcp] 读取配置失败 %s: %s", self._config_path, e)
            return {}

    def replace_raw_configs(self, configs: dict[str, Any]) -> None:
        self._config_path.parent.mkdir(parents=True, exist_ok=True)
        self._config_path.write_text(
            json.dumps({"servers": configs}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

    def _save(self) -> None:
        servers = {
            name: connection.spec.to_mapping()
            for name, connection in self._connections.items()
        }
        try:
            self._config_path.parent.mkdir(parents=True, exist_ok=True)
            self._config_path.write_text(
                json.dumps({"servers": servers}, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
        except Exception as e:
            logger.error("[mcp] 保存配置失败: %s", e)
