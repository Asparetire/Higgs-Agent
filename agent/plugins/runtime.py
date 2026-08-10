from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Literal


SnapshotState = Literal["compiled", "active", "retired", "closed"]
SnapshotDrained = Callable[["PluginRuntimeSnapshot"], Awaitable[None]]


@dataclass
class PluginRuntimeSnapshot:
    """One immutable plugin topology shared by a whole execution boundary."""

    snapshot_id: str
    generations: Mapping[str, object] = field(
        default_factory=lambda: MappingProxyType({})
    )
    tool_registry: Any = None
    tool_hooks: tuple[object, ...] = ()
    before_turn_modules: tuple[object, ...] = ()
    before_reasoning_modules: tuple[object, ...] = ()
    prompt_render_modules: tuple[object, ...] = ()
    before_step_modules: tuple[object, ...] = ()
    after_step_modules: tuple[object, ...] = ()
    after_reasoning_modules: tuple[object, ...] = ()
    after_turn_modules: tuple[object, ...] = ()
    proactive_modules: tuple[object, ...] = ()
    mcp_servers: Mapping[str, object] = field(
        default_factory=lambda: MappingProxyType({})
    )
    mcp_sources: tuple[object, ...] = ()
    event_handlers: Mapping[type[object], tuple[object, ...]] = field(
        default_factory=lambda: MappingProxyType({})
    )
    state: SnapshotState = "compiled"
    lease_count: int = 0


_current_snapshot: ContextVar[PluginRuntimeSnapshot | None] = ContextVar(
    "plugin_runtime_snapshot",
    default=None,
)


def get_current_plugin_snapshot() -> PluginRuntimeSnapshot | None:
    return _current_snapshot.get()


class PluginSnapshotLease:
    def __init__(
        self,
        store: "PluginSnapshotStore",
        snapshot: PluginRuntimeSnapshot,
    ) -> None:
        self._store = store
        self.snapshot = snapshot
        self._token: Token[PluginRuntimeSnapshot | None] | None = None
        self._active = False

    @property
    def active(self) -> bool:
        return self._active

    async def __aenter__(self) -> PluginRuntimeSnapshot:
        if self._active:
            raise RuntimeError("plugin snapshot lease cannot be entered twice")
        self._store._claim(self.snapshot)
        self._token = _current_snapshot.set(self.snapshot)
        self._active = True
        return self.snapshot

    async def __aexit__(self, *exc_info: object) -> None:
        await self.release()

    async def release(self) -> None:
        if not self._active:
            return
        token = self._token
        self._token = None
        self._active = False
        if token is not None:
            _current_snapshot.reset(token)
        await self._store._release(self.snapshot)


class PluginSnapshotStore:
    """Atomically publishes snapshots and drains retired generations by lease."""

    def __init__(self, on_drained: SnapshotDrained | None = None) -> None:
        self._current: PluginRuntimeSnapshot | None = None
        self._retained: dict[str, PluginRuntimeSnapshot] = {}
        self._on_drained = on_drained
        self._publish_lock = asyncio.Lock()

    @property
    def current(self) -> PluginRuntimeSnapshot | None:
        return self._current

    @property
    def retained_snapshot_ids(self) -> tuple[str, ...]:
        return tuple(self._retained)

    def generation_is_referenced_elsewhere(
        self,
        generation: object,
        *,
        excluding_snapshot_id: str,
    ) -> bool:
        snapshots = [
            snapshot
            for snapshot in [self._current, *self._retained.values()]
            if snapshot is not None and snapshot.snapshot_id != excluding_snapshot_id
        ]
        return any(
            any(item is generation for item in snapshot.generations.values())
            for snapshot in snapshots
        )

    def resource_is_referenced_elsewhere(
        self,
        resource: object,
        *,
        field_name: str,
        excluding_snapshot_id: str,
    ) -> bool:
        snapshots = [
            snapshot
            for snapshot in [self._current, *self._retained.values()]
            if snapshot is not None and snapshot.snapshot_id != excluding_snapshot_id
        ]
        for snapshot in snapshots:
            values = getattr(snapshot, field_name, ())
            if isinstance(values, Mapping):
                values = values.values()
            if any(item is resource for item in values):
                return True
        return False

    def acquire(self) -> PluginSnapshotLease:
        snapshot = self._current
        if snapshot is None or snapshot.state != "active":
            raise RuntimeError("plugin runtime snapshot is unavailable")
        return PluginSnapshotLease(self, snapshot)

    async def publish(
        self,
        candidate: PluginRuntimeSnapshot,
    ) -> PluginRuntimeSnapshot | None:
        async with self._publish_lock:
            if candidate.state != "compiled" or candidate.lease_count:
                raise RuntimeError("candidate plugin snapshot must be fresh and compiled")
            previous = self._current
            candidate.state = "active"
            self._current = candidate
            if previous is not None:
                previous.state = "retired"
                self._retained[previous.snapshot_id] = previous
                await self._drain_if_ready(previous)
            return previous

    async def close(self) -> None:
        async with self._publish_lock:
            current = self._current
            self._current = None
            if current is not None:
                current.state = "retired"
                self._retained[current.snapshot_id] = current
                await self._drain_if_ready(current)

    def _claim(self, snapshot: PluginRuntimeSnapshot) -> None:
        if snapshot.state != "active":
            raise RuntimeError("cannot lease an inactive plugin snapshot")
        snapshot.lease_count += 1

    async def _release(self, snapshot: PluginRuntimeSnapshot) -> None:
        if snapshot.lease_count <= 0:
            raise RuntimeError("plugin snapshot lease underflow")
        snapshot.lease_count -= 1
        await self._drain_if_ready(snapshot)

    async def _drain_if_ready(self, snapshot: PluginRuntimeSnapshot) -> None:
        if snapshot.state != "retired" or snapshot.lease_count:
            return
        self._retained.pop(snapshot.snapshot_id, None)
        snapshot.state = "closed"
        if self._on_drained is not None:
            await self._on_drained(snapshot)
