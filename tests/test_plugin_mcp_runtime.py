from __future__ import annotations

from pathlib import Path

import pytest

from agent.mcp.client import McpToolInfo
from agent.mcp.registry import McpServerRegistry
from agent.plugins.manager import PluginManager
from agent.plugins.registry import plugin_registry
from agent.tools.registry import ToolRegistry
from bus.event_bus import EventBus


@pytest.fixture(autouse=True)
def _clean_plugin_registry():
    plugin_registry._handlers._handlers.clear()
    plugin_registry._classes.clear()
    plugin_registry._instances.clear()
    yield
    plugin_registry._handlers._handlers.clear()
    plugin_registry._classes.clear()
    plugin_registry._instances.clear()


def _write_github_plugin(plugin_dir: Path, version: str) -> None:
    plugin_dir.mkdir(parents=True, exist_ok=True)
    (plugin_dir / "plugin.py").write_text(
        (
            "from agent.plugins import (\n"
            "    McpProactiveSourceSpec, McpServerSpec, Plugin,\n"
            ")\n"
            "class GitHubPlugin(Plugin):\n"
            "    name = 'github_plugin'\n"
            "    def mcp_servers(self):\n"
            "        return [McpServerSpec(\n"
            "            name='github',\n"
            f"            command=('fake-github-mcp', {version!r}),\n"
            "            tool_risks={\n"
            "                'list_pull_requests': 'read-only',\n"
            "                'merge_pull_request': 'write',\n"
            "            },\n"
            "        )]\n"
            "    def proactive_sources(self):\n"
            "        return [McpProactiveSourceSpec(\n"
            "            server='github', channel='content',\n"
            "            get_tool='list_contributions',\n"
            "        )]\n"
        ),
        encoding="utf-8",
    )


def _write_exclusive_github_plugin(plugin_dir: Path, version: str) -> None:
    plugin_dir.mkdir(parents=True, exist_ok=True)
    (plugin_dir / "plugin.py").write_text(
        (
            "from agent.plugins import McpServerSpec, Plugin\n"
            "class GitHubPlugin(Plugin):\n"
            "    name = 'github_plugin'\n"
            "    def mcp_servers(self):\n"
            "        return [McpServerSpec(\n"
            "            name='github', exclusive=True,\n"
            f"            command=('fake-github-mcp', {version!r}),\n"
            "        )]\n"
        ),
        encoding="utf-8",
    )


class _FakeMcpClient:
    instances: list["_FakeMcpClient"] = []

    def __init__(self, name, command, env=None, cwd=None) -> None:
        self.name = name
        self.command = command
        self.version = command[-1]
        self.disconnected = False
        self.instances.append(self)

    async def connect(self):
        if self.version == "broken":
            raise ConnectionError("candidate handshake failed")
        return [
            McpToolInfo(
                name="list_pull_requests",
                description="List pull requests",
                input_schema={"type": "object", "properties": {}},
            ),
            McpToolInfo(
                name="merge_pull_request",
                description="Merge a pull request",
                input_schema={
                    "type": "object",
                    "properties": {"number": {"type": "integer"}},
                },
            ),
        ]

    async def call(self, tool_name, arguments, *, timeout=None):
        return f"{self.version}:{tool_name}:{arguments.get('number', '')}"

    async def disconnect(self):
        self.disconnected = True


def _manager(tmp_path: Path) -> PluginManager:
    return PluginManager(
        plugin_dirs=[tmp_path / "plugins"],
        event_bus=EventBus(),
        tool_registry=ToolRegistry(),
        workspace=tmp_path,
        mcp_client_factory=_FakeMcpClient,
    )


@pytest.mark.asyncio
async def test_plugin_mcp_tools_share_tool_catalog_with_explicit_risks(
    tmp_path: Path,
) -> None:
    _FakeMcpClient.instances.clear()
    _write_github_plugin(tmp_path / "plugins" / "github", "v1")
    manager = _manager(tmp_path)
    await manager.load_all()
    snapshot = manager.current_snapshot
    assert snapshot is not None

    assert tuple(snapshot.mcp_servers) == ("github",)
    assert snapshot.tool_registry._metadata["mcp_github__list_pull_requests"].risk == "read-only"
    assert snapshot.tool_registry._metadata["mcp_github__merge_pull_request"].risk == "write"
    assert await snapshot.tool_registry.execute(
        "mcp_github__merge_pull_request",
        {"number": 42},
    ) == "v1:merge_pull_request:42"
    assert len(snapshot.mcp_sources) == 1
    assert snapshot.mcp_sources[0].spec.get_tool == "list_contributions"

    await manager.terminate_all()
    assert _FakeMcpClient.instances[0].disconnected is True


@pytest.mark.asyncio
async def test_plugin_mcp_reload_drains_old_connection_after_snapshot_lease(
    tmp_path: Path,
) -> None:
    _FakeMcpClient.instances.clear()
    plugin_dir = tmp_path / "plugins" / "github"
    _write_github_plugin(plugin_dir, "v1")
    manager = _manager(tmp_path)
    await manager.load_all()
    first = manager.current_snapshot
    assert first is not None
    old_client = _FakeMcpClient.instances[0]

    async with manager.snapshot_store.acquire():
        _write_github_plugin(plugin_dir, "v2")
        result = await manager.reconcile_changed()
        second = manager.current_snapshot
        assert result[0]["state"] == "committed"
        assert second is not None and second is not first
        assert await first.tool_registry.execute(
            "mcp_github__merge_pull_request", {"number": 1}
        ) == "v1:merge_pull_request:1"
        assert await second.tool_registry.execute(
            "mcp_github__merge_pull_request", {"number": 2}
        ) == "v2:merge_pull_request:2"
        assert old_client.disconnected is False

    assert old_client.disconnected is True
    await manager.terminate_all()


@pytest.mark.asyncio
async def test_plugin_mcp_handshake_failure_keeps_last_known_good_generation(
    tmp_path: Path,
) -> None:
    _FakeMcpClient.instances.clear()
    plugin_dir = tmp_path / "plugins" / "github"
    _write_github_plugin(plugin_dir, "v1")
    manager = _manager(tmp_path)
    await manager.load_all()
    first = manager.current_snapshot
    assert first is not None

    _write_github_plugin(plugin_dir, "broken")
    result = await manager.reconcile_changed()

    assert result == [{"plugin_id": "github", "state": "rejected"}]
    assert manager.current_snapshot is first
    assert await first.tool_registry.execute(
        "mcp_github__list_pull_requests", {}
    ) == "v1:list_pull_requests:"
    await manager.terminate_all()


@pytest.mark.asyncio
async def test_exclusive_plugin_mcp_requires_restart_and_keeps_active_generation(
    tmp_path: Path,
) -> None:
    _FakeMcpClient.instances.clear()
    plugin_dir = tmp_path / "plugins" / "github"
    _write_exclusive_github_plugin(plugin_dir, "v1")
    manager = _manager(tmp_path)
    await manager.load_all()
    first = manager.current_snapshot

    _write_exclusive_github_plugin(plugin_dir, "v2")
    result = await manager.reconcile_changed()

    assert result == [{"plugin_id": "github", "state": "rejected"}]
    assert manager.current_snapshot is first
    assert len(_FakeMcpClient.instances) == 1
    await manager.terminate_all()


def _workspace_manager(
    tmp_path: Path,
) -> tuple[PluginManager, McpServerRegistry]:
    tools = ToolRegistry()
    registry = McpServerRegistry(tmp_path / "mcp_servers.json", tools)
    manager = PluginManager(
        plugin_dirs=[tmp_path / "plugins"],
        event_bus=EventBus(),
        tool_registry=tools,
        workspace=tmp_path,
        mcp_client_factory=_FakeMcpClient,
        mcp_registry=registry,
    )
    return manager, registry


@pytest.mark.asyncio
async def test_workspace_mcp_config_uses_same_snapshot_and_risk_model(
    tmp_path: Path,
) -> None:
    _FakeMcpClient.instances.clear()
    (tmp_path / "mcp_servers.json").write_text(
        """{
  "servers": {
    "github": {
      "command": ["fake-github-mcp", "workspace-v1"],
      "tool_risks": {
        "list_pull_requests": "read-only",
        "merge_pull_request": "write"
      }
    }
  }
}
""",
        encoding="utf-8",
    )
    (tmp_path / "proactive_sources.json").write_text(
        """{
  "sources": [
    {"server": "github", "channel": "content", "get_tool": "list_contributions"}
  ]
}
""",
        encoding="utf-8",
    )
    manager, registry = _workspace_manager(tmp_path)

    await manager.load_all()
    snapshot = manager.current_snapshot
    assert snapshot is not None
    assert snapshot.tool_registry._metadata["mcp_github__list_pull_requests"].risk == "read-only"
    assert snapshot.tool_registry._metadata["mcp_github__merge_pull_request"].risk == "write"
    assert snapshot.mcp_sources[0].server.spec.owner == "workspace"
    assert "owner=workspace" in registry.list_servers()

    await manager.terminate_all()


@pytest.mark.asyncio
async def test_workspace_mcp_remove_publishes_then_drains_old_connection(
    tmp_path: Path,
) -> None:
    _FakeMcpClient.instances.clear()
    manager, registry = _workspace_manager(tmp_path)
    result = await registry.add("github", ["fake-github-mcp", "workspace-v1"])
    assert "已连接" in result
    first = manager.current_snapshot
    assert first is not None
    old_client = _FakeMcpClient.instances[0]

    async with manager.snapshot_store.acquire():
        result = await registry.remove("github")
        assert "已注销" in result
        second = manager.current_snapshot
        assert second is not None and second is not first
        assert "github" not in second.mcp_servers
        assert await first.tool_registry.execute(
            "mcp_github__merge_pull_request", {"number": 7}
        ) == "workspace-v1:merge_pull_request:7"
        assert old_client.disconnected is False

    assert old_client.disconnected is True
    await manager.terminate_all()


@pytest.mark.asyncio
async def test_workspace_mcp_add_failure_restores_config_and_snapshot(
    tmp_path: Path,
) -> None:
    _FakeMcpClient.instances.clear()
    manager, registry = _workspace_manager(tmp_path)
    await manager.load_all()
    first = manager.current_snapshot

    result = await registry.add("github", ["fake-github-mcp", "broken"])

    assert "失败" in result
    assert manager.current_snapshot is first
    assert "github" not in manager._read_workspace_server_configs()
    await manager.terminate_all()
