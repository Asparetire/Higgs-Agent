from __future__ import annotations

import asyncio

import pytest

from agent.plugins.runtime import (
    PluginRuntimeSnapshot,
    PluginSnapshotStore,
    get_current_plugin_snapshot,
)
from agent.plugins.scope import PluginScope
from agent.looping.core import AgentLoop
from bus.event_bus import EventBus
from bus.events import InboundMessage, OutboundMessage


@pytest.mark.asyncio
async def test_snapshot_publish_keeps_old_generation_until_lease_drains() -> None:
    drained: list[str] = []

    async def on_drained(snapshot: PluginRuntimeSnapshot) -> None:
        drained.append(snapshot.snapshot_id)

    store = PluginSnapshotStore(on_drained)
    first = PluginRuntimeSnapshot("v1")
    second = PluginRuntimeSnapshot("v2")
    await store.publish(first)

    async with store.acquire() as leased:
        assert leased is first
        assert get_current_plugin_snapshot() is first
        await store.publish(second)
        assert store.current is second
        assert first.state == "retired"
        assert first.lease_count == 1
        assert drained == []

    assert first.state == "closed"
    assert drained == ["v1"]
    assert get_current_plugin_snapshot() is None


@pytest.mark.asyncio
async def test_snapshot_candidate_must_be_fresh() -> None:
    store = PluginSnapshotStore()
    snapshot = PluginRuntimeSnapshot("v1")
    await store.publish(snapshot)
    with pytest.raises(RuntimeError, match="fresh and compiled"):
        await store.publish(snapshot)


@pytest.mark.asyncio
async def test_plugin_scope_cleans_every_resource_in_reverse_order() -> None:
    scope = PluginScope("demo:g1")
    cleaned: list[str] = []

    def first() -> None:
        cleaned.append("first")

    async def broken() -> None:
        cleaned.append("broken")
        raise RuntimeError("cleanup failed")

    scope.defer("first", first)
    scope.defer("broken", broken)
    failures = await scope.aclose()

    assert cleaned == ["broken", "first"]
    assert [(item.resource, item.error) for item in failures] == [
        ("broken", "cleanup failed")
    ]
    assert scope.closed


@pytest.mark.asyncio
async def test_plugin_scope_cancels_owned_task() -> None:
    scope = PluginScope("demo:g1")
    started = asyncio.Event()

    async def worker() -> None:
        started.set()
        await asyncio.Event().wait()

    task = scope.create_task(worker(), name="worker")
    await started.wait()
    await scope.aclose()

    assert task.cancelled()


@pytest.mark.asyncio
async def test_agent_loop_binds_one_snapshot_for_the_whole_passive_turn() -> None:
    drained: list[str] = []

    async def on_drained(snapshot: PluginRuntimeSnapshot) -> None:
        drained.append(snapshot.snapshot_id)

    store = PluginSnapshotStore(on_drained)
    first = PluginRuntimeSnapshot("v1")
    second = PluginRuntimeSnapshot("v2")
    await store.publish(first)
    entered = asyncio.Event()
    release = asyncio.Event()
    seen: list[str] = []

    class Runner:
        async def process(
            self,
            msg: InboundMessage,
            key: str,
            *,
            dispatch_outbound: bool = True,
        ) -> OutboundMessage:
            snapshot = get_current_plugin_snapshot()
            assert snapshot is not None
            seen.append(snapshot.snapshot_id)
            entered.set()
            await release.wait()
            assert get_current_plugin_snapshot() is snapshot
            seen.append(snapshot.snapshot_id)
            return OutboundMessage(msg.channel, msg.chat_id, "ok")

    loop = object.__new__(AgentLoop)
    loop._plugin_snapshot_store = store
    loop._interrupt_states = {}
    loop._active_turn_states = {}
    loop._event_bus = EventBus()
    loop._processing_state = None
    loop._core_runner = Runner()
    message = InboundMessage("cli", "user", "chat", "hello")

    running = asyncio.create_task(loop._process(message))
    await entered.wait()
    await store.publish(second)
    assert first.lease_count == 1
    assert drained == []
    release.set()
    await running

    assert seen == ["v1", "v1"]
    assert drained == ["v1"]
    await loop._process(message)
    assert seen[-2:] == ["v2", "v2"]
