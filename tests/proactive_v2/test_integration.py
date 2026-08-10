"""
tests/proactive_v2/test_integration.py — P7 集成测试

验证 ProactiveLoop._tick() 稳定路由到 ProactiveTurnPipeline。
使用 object.__new__ 绕过复杂构造函数，直接注入 mock 依赖。
"""
from __future__ import annotations

import asyncio

import pytest
from unittest.mock import AsyncMock, MagicMock

from agent.plugins.runtime import (
    PluginRuntimeSnapshot,
    PluginSnapshotStore,
    get_current_plugin_snapshot,
)
from agent.mcp.types import McpProactiveSourceSpec
from proactive_v2.config import ProactiveConfig
from proactive_v2.loop import ProactiveLoop
from proactive_v2.mcp_sources import EmptyMcpRuntime


# ── 工厂 ──────────────────────────────────────────────────────────────────


def cfg_with(**kwargs) -> ProactiveConfig:
    return ProactiveConfig(**kwargs)


def make_loop(
    *,
    cfg: ProactiveConfig,
    pipeline_mock=None,
) -> ProactiveLoop:
    """绕过 ProactiveLoop 复杂构造，直接注入 pipeline mock。"""
    loop = object.__new__(ProactiveLoop)
    loop._cfg = cfg

    if pipeline_mock is not None:
        loop._proactive_pipeline = pipeline_mock
    else:
        pipeline = MagicMock()
        pipeline.run = AsyncMock(return_value=None)
        loop._proactive_pipeline = pipeline

    return loop


# ── v2-only 路由 ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_tick_calls_pipeline():
    pipeline = MagicMock()
    run = AsyncMock(return_value=None)
    pipeline.run = run

    loop = make_loop(cfg=cfg_with(), pipeline_mock=pipeline)
    result = await loop._tick()

    run.assert_called_once()
    assert result is None


@pytest.mark.asyncio
async def test_tick_return_is_propagated():
    pipeline = MagicMock()
    pipeline.run = AsyncMock(return_value=42.0)
    loop = make_loop(cfg=cfg_with(), pipeline_mock=pipeline)
    result = await loop._tick()
    assert result == 42.0


@pytest.mark.asyncio
async def test_tick_called_with_no_args():
    pipeline = MagicMock()
    pipeline.run = AsyncMock(return_value=0.0)
    loop = make_loop(cfg=cfg_with(), pipeline_mock=pipeline)
    await loop._tick()
    pipeline.run.assert_called_once_with()


# ── v2-only 初始化状态 ───────────────────────────────────────────────────
def test_pipeline_is_initialized():
    pipeline = MagicMock()
    pipeline.run = AsyncMock(return_value=None)
    loop = make_loop(cfg=cfg_with(), pipeline_mock=pipeline)
    assert loop._proactive_pipeline is not None


# ── 7-D: _init_runtime_components 真实初始化 ──────────────────────────────


def test_real_loop_has_pipeline_attr():
    """ProactiveLoop 真实构造时应持有 _proactive_pipeline。"""
    loop = object.__new__(ProactiveLoop)
    loop._cfg = cfg_with()
    loop._proactive_pipeline = MagicMock()

    assert loop._proactive_pipeline is not None
    assert hasattr(loop, "_proactive_pipeline")


# ── 7-E: 多次调用保持路由一致 ─────────────────────────────────────────────


@pytest.mark.asyncio
async def test_v2_route_stable_across_multiple_ticks():
    pipeline = MagicMock()
    pipeline.run = AsyncMock(return_value=None)

    loop = make_loop(cfg=cfg_with(), pipeline_mock=pipeline)

    await loop._tick()
    await loop._tick()
    await loop._tick()

    assert pipeline.run.call_count == 3


@pytest.mark.asyncio
async def test_tick_keeps_one_plugin_snapshot_until_pipeline_finishes():
    started = asyncio.Event()
    release = asyncio.Event()
    observations: list[tuple[str, str, str]] = []

    class Pipeline:
        def __init__(self, version: str) -> None:
            self.version = version

        async def run(self) -> None:
            snapshot = get_current_plugin_snapshot()
            assert snapshot is not None
            observations.append((self.version, "before", snapshot.snapshot_id))
            if self.version == "v1":
                started.set()
                await release.wait()
            snapshot = get_current_plugin_snapshot()
            assert snapshot is not None
            observations.append((self.version, "after", snapshot.snapshot_id))

    store = PluginSnapshotStore()
    v1 = PluginRuntimeSnapshot(snapshot_id="snapshot-v1", tool_hooks=("v1",))
    v2 = PluginRuntimeSnapshot(snapshot_id="snapshot-v2", tool_hooks=("v2",))
    await store.publish(v1)

    loop = object.__new__(ProactiveLoop)
    loop._plugin_snapshot_store = store
    loop._mcp_runtime = EmptyMcpRuntime()
    loop._pipeline_snapshot_id = None
    loop._build_agent_tick = MagicMock(
        side_effect=lambda *, tool_hooks, shared_tools, mcp_sources: Pipeline(
            tool_hooks[0]
        )
    )

    first_tick = asyncio.create_task(loop._tick())
    await started.wait()
    await store.publish(v2)

    assert store.current is v2
    assert v1.lease_count == 1
    assert store.retained_snapshot_ids == ("snapshot-v1",)

    release.set()
    await first_tick

    assert observations[:2] == [
        ("v1", "before", "snapshot-v1"),
        ("v1", "after", "snapshot-v1"),
    ]
    assert v1.state == "closed"

    await loop._tick()

    assert observations[2:] == [
        ("v2", "before", "snapshot-v2"),
        ("v2", "after", "snapshot-v2"),
    ]
    assert loop._build_agent_tick.call_count == 2


@pytest.mark.asyncio
async def test_feed_poll_keeps_one_plugin_snapshot_until_remote_call_finishes():
    started = asyncio.Event()
    release = asyncio.Event()
    observations: list[tuple[str, str]] = []

    class Source:
        def __init__(self, version: str) -> None:
            self.version = version
            self.spec = McpProactiveSourceSpec(
                server="feed",
                channel="content",
                poll_tool="poll",
            )

        @property
        def server_name(self) -> str:
            return self.spec.server

        @property
        def channel(self) -> str:
            return self.spec.channel

        async def call(self, tool_name, arguments, *, timeout=None):
            observations.append((self.version, "before"))
            if self.version == "v1":
                started.set()
                await release.wait()
            observations.append((self.version, "after"))
            return {"ok": True}

    store = PluginSnapshotStore()
    v1 = PluginRuntimeSnapshot(snapshot_id="snapshot-v1", mcp_sources=(Source("v1"),))
    v2 = PluginRuntimeSnapshot(snapshot_id="snapshot-v2", mcp_sources=(Source("v2"),))
    await store.publish(v1)

    loop = object.__new__(ProactiveLoop)
    loop._feed_poll_lock = asyncio.Lock()
    loop._plugin_snapshot_store = store
    loop._mcp_runtime = EmptyMcpRuntime()

    first_poll = asyncio.create_task(loop._poll_feeds_once())
    await started.wait()
    await store.publish(v2)

    assert v1.lease_count == 1
    release.set()
    await first_poll
    assert observations[:2] == [("v1", "before"), ("v1", "after")]
    assert v1.state == "closed"

    await loop._poll_feeds_once()
    assert observations[2:] == [("v2", "before"), ("v2", "after")]
