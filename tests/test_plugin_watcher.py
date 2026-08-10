from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from agent.plugins.manager import PluginManager
from agent.plugins.watcher import PluginWatcher
from agent.tools.registry import ToolRegistry
from bus.event_bus import EventBus


def _write_plugin(plugin_dir: Path, version: str) -> None:
    plugin_dir.mkdir(parents=True, exist_ok=True)
    (plugin_dir / "plugin.py").write_text(
        (
            "from agent.plugins import Plugin, tool\n"
            "class Watched(Plugin):\n"
            "    name = 'watched'\n"
            "    @tool(name='watched_version')\n"
            "    async def version(self, event):\n"
            "        \"\"\"Return the watched plugin version.\"\"\"\n"
            f"        return {version!r}\n"
        ),
        encoding="utf-8",
    )


@pytest.mark.asyncio
async def test_scan_once_reloads_changed_plugin_source(tmp_path: Path) -> None:
    plugin_dir = tmp_path / "plugins" / "watched"
    _write_plugin(plugin_dir, "v1")
    manager = PluginManager(
        plugin_dirs=[tmp_path / "plugins"],
        event_bus=EventBus(),
        tool_registry=ToolRegistry(),
        workspace=tmp_path,
    )
    await manager.load_all()
    watcher = PluginWatcher(manager)
    watcher.start()
    try:
        _write_plugin(plugin_dir, "v2")
        results = await watcher.scan_once()

        assert results[0]["state"] == "committed"
        snapshot = manager.current_snapshot
        assert snapshot is not None
        assert await snapshot.tool_registry.execute("watched_version", {}) == "v2"
    finally:
        await watcher.stop()
        await manager.terminate_all()


@pytest.mark.asyncio
async def test_watcher_recovers_after_transient_scan_failure() -> None:
    class FakeManager:
        def __init__(self) -> None:
            self.scans = 0
            self.reconciles = 0

        def watch_revision(self) -> str:
            self.scans += 1
            if self.scans == 1:
                raise OSError("source temporarily unavailable")
            return "revision-1"

        async def reconcile_changed(self) -> list[dict[str, object]]:
            self.reconciles += 1
            return [{"plugin_id": "demo", "state": "committed"}]

    manager = FakeManager()
    watcher = PluginWatcher(manager)  # type: ignore[arg-type]
    watcher.start()
    try:
        results = await watcher.scan_once()
        assert results == [{"plugin_id": "demo", "state": "committed"}]
        assert manager.reconciles == 1
    finally:
        await watcher.stop()


@pytest.mark.asyncio
async def test_wake_runs_reconcile_and_stop_cancels_background_task() -> None:
    reconciled = asyncio.Event()

    class FakeManager:
        revision = "v1"

        def watch_revision(self) -> str:
            return self.revision

        async def reconcile_changed(self) -> list[dict[str, object]]:
            reconciled.set()
            return [{"plugin_id": "demo", "state": "committed"}]

    manager = FakeManager()
    watcher = PluginWatcher(manager, interval_seconds=60)  # type: ignore[arg-type]
    watcher.start()
    assert watcher.running is True

    manager.revision = "v2"
    watcher.wake()
    await asyncio.wait_for(reconciled.wait(), timeout=1)
    await watcher.stop()

    assert watcher.running is False
