from __future__ import annotations

import asyncio
import functools
import hashlib
import importlib.util
import inspect
import json
import logging
import os
import sys
from dataclasses import replace
from pathlib import Path
from collections.abc import Callable, Mapping
from types import MappingProxyType
from typing import Any, cast

from agent.lifecycle.types import (
    AfterReasoningCtx,
    AfterStepCtx,
    AfterToolResultCtx,
    AfterTurnCtx,
    BeforeReasoningCtx,
    BeforeStepCtx,
    BeforeToolCallCtx,
    BeforeTurnCtx,
    PreToolCtx,
    PromptRenderCtx,
)
from agent.plugins.registry import MetadataKind, PluginEventType, plugin_registry
from agent.plugins.generation import (
    PluginContributions,
    PluginGeneration,
    PluginToolContribution,
)
from agent.plugins.runtime import PluginRuntimeSnapshot, PluginSnapshotStore
from agent.plugins.scope import PluginScope
from agent.mcp.connection import McpClientFactory
from agent.mcp.runtime import (
    BoundMcpProactiveSource,
    McpServerBinding,
)
from agent.mcp.types import McpProactiveSourceSpec, McpServerSpec
from agent.tool_hooks.base import ToolHook
from agent.tool_hooks.types import HookContext, HookOutcome
from bus.event_bus import EventBus

logger = logging.getLogger(__name__)

_EVENT_TYPE_MAP: dict[PluginEventType, type] = {
    PluginEventType.BEFORE_TURN: BeforeTurnCtx,
    PluginEventType.BEFORE_REASONING: BeforeReasoningCtx,
    PluginEventType.PROMPT_RENDER: PromptRenderCtx,
    PluginEventType.BEFORE_STEP: BeforeStepCtx,
    PluginEventType.AFTER_STEP: AfterStepCtx,
    PluginEventType.AFTER_REASONING: AfterReasoningCtx,
    PluginEventType.AFTER_TURN: AfterTurnCtx,
    PluginEventType.BEFORE_TOOL_CALL: BeforeToolCallCtx,
    PluginEventType.AFTER_TOOL_RESULT: AfterToolResultCtx,
}


class _CandidateEventBus:
    """Stages initialize-time subscriptions until the generation is published."""

    def __init__(self, parent: EventBus) -> None:
        self._parent = parent
        self._handlers: dict[type[object], list[object]] = {}

    def on(self, event_type: type[object], handler: object) -> None:
        self._handlers.setdefault(event_type, []).append(handler)

    async def emit(self, event: object) -> object:
        return await self._parent.emit(event)

    async def observe(self, event: object) -> None:
        await self._parent.observe(event)

    async def fanout(self, event: object) -> None:
        await self._parent.fanout(event)

    def enqueue(self, event: object) -> None:
        self._parent.enqueue(event)

    def frozen_handlers(self) -> dict[type[object], tuple[object, ...]]:
        return {
            event_type: tuple(handlers)
            for event_type, handlers in self._handlers.items()
        }


class PluginManager:
    def __init__(
        self,
        plugin_dirs: list[Path],
        *,
        event_bus: EventBus,
        tool_registry: Any = None,
        workspace: Path | None = None,
        session_manager: Any = None,
        memory_engine: Any = None,
        mcp_client_factory: McpClientFactory | None = None,
        mcp_registry: Any = None,
    ) -> None:
        self._dirs = plugin_dirs
        self._event_bus = event_bus
        self._tool_registry = tool_registry
        self._workspace = workspace
        self._session_manager = session_manager
        self._memory_engine = memory_engine
        self._mcp_client_factory = mcp_client_factory
        self._mcp_registry = mcp_registry
        self._workspace_mcp_servers: dict[str, McpServerBinding] = {}
        self._workspace_mcp_sources: tuple[McpProactiveSourceSpec, ...] = ()
        self._workspace_mcp_revision = ""
        self._loaded: set[str] = set()
        self._active_generations: dict[str, PluginGeneration] = {}
        self._prepared_generations: dict[str, PluginGeneration] = {}
        self._generation_sequence = 0
        self._snapshot_sequence = 0
        self._published_plugin_tool_names: set[str] = set()
        self._snapshot_store = PluginSnapshotStore(self._on_snapshot_drained)
        self._event_bus.bind_plugin_snapshot_store(self._snapshot_store)
        if self._mcp_registry is not None:
            self._mcp_registry.bind_controller(self)

    @property
    def loaded_count(self) -> int:
        return len(self._active_generations)

    @property
    def snapshot_store(self) -> PluginSnapshotStore:
        return self._snapshot_store

    @property
    def current_snapshot(self) -> PluginRuntimeSnapshot | None:
        return self._snapshot_store.current

    @property
    def tool_hooks(self) -> list[ToolHook]:
        snapshot = self.current_snapshot
        return cast(list[ToolHook], list(snapshot.tool_hooks if snapshot else ()))

    @property
    def before_turn_modules(self) -> list[object]:
        return self._snapshot_items("before_turn_modules")

    @property
    def before_reasoning_modules(self) -> list[object]:
        return self._snapshot_items("before_reasoning_modules")

    @property
    def prompt_render_modules(self) -> list[object]:
        return self._snapshot_items("prompt_render_modules")

    @property
    def before_step_modules(self) -> list[object]:
        return self._snapshot_items("before_step_modules")

    @property
    def after_step_modules(self) -> list[object]:
        return self._snapshot_items("after_step_modules")

    @property
    def after_reasoning_modules(self) -> list[object]:
        return self._snapshot_items("after_reasoning_modules")

    @property
    def after_turn_modules(self) -> list[object]:
        return self._snapshot_items("after_turn_modules")

    @property
    def proactive_modules(self) -> list[object]:
        return self._snapshot_items("proactive_modules")

    def _snapshot_items(self, field_name: str) -> list[object]:
        snapshot = self.current_snapshot
        return list(getattr(snapshot, field_name, ())) if snapshot else []

    @property
    def telegram_bot_commands(self) -> list[tuple[str, str]]:
        commands: list[tuple[str, str]] = []
        for generation in self._active_generations.values():
            instance = generation.instance
            getter = getattr(instance, "telegram_bot_commands", None)
            if getter is None:
                continue
            typed_getter = cast(Callable[[], list[tuple[str, str]]], getter)
            for command, description in typed_getter():
                commands.append((str(command), str(description)))
        return commands

    # 扫描所有 plugin_dirs，返回可加载的插件描述列表
    def discover(self) -> list[dict[str, str]]:
        mods: list[dict[str, str]] = []
        seen_names: set[str] = set()
        for d in self._dirs:
            if not d.is_dir():
                continue
            source = d.name
            for child in sorted(d.iterdir()):
                # 1. 跳过非目录和没有 plugin.py 的目录
                if not child.is_dir():
                    continue
                main = child / "plugin.py"
                if not main.exists():
                    continue
                # 2. 同名插件 first-wins，后续同名打 warning 跳过
                if child.name in seen_names:
                    logger.warning("插件名重复，跳过: %s (%s)", child.name, main)
                    continue
                seen_names.add(child.name)
                # 3. import_path 带上 source 避免不同目录同名插件覆盖 sys.modules
                mods.append({
                    "name": child.name,
                    "module_path": str(main),
                    "import_path": f"akasic_plugin_{source}_{child.name}",
                })
        return mods

    async def load_all(self) -> None:
        if self.current_snapshot is None:
            try:
                await self.reconcile_workspace_mcp(force=True)
            except Exception as error:
                logger.warning("workspace MCP 初始拓扑加载失败: %s", error)
                snapshot = self._compile_snapshot(self._active_generations)
                await self._snapshot_store.publish(snapshot)
                self._activate_snapshot(snapshot)
        discovered = {mod["import_path"]: mod for mod in self.discover()}
        for source_key, mod in discovered.items():
            if source_key in self._active_generations:
                continue
            generation = await self._prepare_generation(mod)
            if generation is None:
                continue
            try:
                self._compile_snapshot(
                    {**self._active_generations, source_key: generation}
                )
            except Exception as error:
                logger.warning("插件 %s 候选验证失败: %s", mod["name"], error)
                await self._dispose_generation(generation, state="failed")
                continue
            self._prepared_generations[source_key] = generation
            await self._publish_prepared(source_key)

    def generation(self, plugin_id: str) -> PluginGeneration | None:
        return next(
            (
                generation
                for generation in self._active_generations.values()
                if generation.plugin_id == plugin_id
                or generation.source_key == plugin_id
            ),
            None,
        )

    async def prepare_candidate(self, plugin_id: str) -> PluginGeneration | None:
        mod = next(
            (
                item
                for item in self.discover()
                if item["name"] == plugin_id or item["import_path"] == plugin_id
            ),
            None,
        )
        if mod is None:
            return None
        source_key = mod["import_path"]
        await self.discard_prepared(source_key)
        generation = await self._prepare_generation(mod)
        if generation is None:
            return None
        try:
            self._compile_snapshot({**self._active_generations, source_key: generation})
        except Exception as error:
            logger.warning("插件 %s 候选验证失败: %s", plugin_id, error)
            await self._dispose_generation(generation, state="failed")
            return None
        self._prepared_generations[source_key] = generation
        return generation

    async def publish_prepared(self, plugin_id: str) -> PluginRuntimeSnapshot:
        source_key = self._resolve_source_key(plugin_id, self._prepared_generations)
        return await self._publish_prepared(source_key)

    async def discard_prepared(self, plugin_id: str) -> None:
        source_key = self._resolve_source_key(
            plugin_id,
            self._prepared_generations,
            required=False,
        )
        if source_key is None:
            return
        generation = self._prepared_generations.pop(source_key, None)
        if generation is not None:
            await self._dispose_generation(generation, state="discarded")

    async def reconcile_changed(self) -> list[dict[str, object]]:
        results: list[dict[str, object]] = []
        if self._workspace_topology_revision() != self._workspace_mcp_revision:
            try:
                snapshot = await self.reconcile_workspace_mcp()
            except Exception as error:
                logger.warning("workspace MCP 候选拓扑被拒绝: %s", error)
                results.append({"plugin_id": "workspace:mcp", "state": "rejected"})
            else:
                results.append(
                    {
                        "plugin_id": "workspace:mcp",
                        "state": "committed",
                        "snapshot_id": snapshot.snapshot_id,
                    }
                )
        discovered = {mod["import_path"]: mod for mod in self.discover()}
        for source_key in sorted(set(self._active_generations) - set(discovered)):
            generations = dict(self._active_generations)
            removed = generations.pop(source_key)
            snapshot = self._compile_snapshot(generations)
            await self._snapshot_store.publish(snapshot)
            self._active_generations = generations
            self._activate_snapshot(snapshot)
            results.append({"plugin_id": removed.plugin_id, "state": "disabled"})
        for source_key, mod in discovered.items():
            active = self._active_generations.get(source_key)
            revision = _source_revision(Path(mod["module_path"]).parent)
            if active is not None and active.revision == revision:
                continue
            candidate = await self.prepare_candidate(source_key)
            if candidate is None:
                results.append({"plugin_id": mod["name"], "state": "rejected"})
                continue
            snapshot = await self._publish_prepared(source_key)
            results.append(
                {
                    "plugin_id": candidate.plugin_id,
                    "state": "committed",
                    "snapshot_id": snapshot.snapshot_id,
                    "generation_id": candidate.generation_id,
                }
            )
        return results

    def watch_revision(self) -> str:
        digest = hashlib.sha256()
        for mod in self.discover():
            digest.update(mod["import_path"].encode())
            digest.update(_source_revision(Path(mod["module_path"]).parent).encode())
        digest.update(self._workspace_topology_revision().encode())
        return digest.hexdigest()

    async def reconcile_workspace_mcp(
        self,
        *,
        force: bool = False,
    ) -> PluginRuntimeSnapshot:
        revision = self._workspace_topology_revision()
        if not force and revision == self._workspace_mcp_revision:
            snapshot = self.current_snapshot
            if snapshot is None:
                raise RuntimeError("plugin snapshot is unavailable")
            return snapshot
        configs = self._read_workspace_server_configs()
        source_specs = self._read_workspace_source_specs()
        candidate, prepared = await self._prepare_workspace_servers(configs)
        try:
            snapshot = self._compile_snapshot(
                self._active_generations,
                workspace_servers=candidate,
                workspace_sources=source_specs,
            )
            await self._snapshot_store.publish(snapshot)
        except BaseException:
            await asyncio.gather(
                *(binding.close() for binding in prepared),
                return_exceptions=True,
            )
            raise
        self._workspace_mcp_servers = candidate
        self._workspace_mcp_sources = source_specs
        self._workspace_mcp_revision = revision
        self._activate_snapshot(snapshot)
        return snapshot

    async def _prepare_workspace_servers(
        self,
        configs: Mapping[str, Any],
    ) -> tuple[dict[str, McpServerBinding], list[McpServerBinding]]:
        candidate: dict[str, McpServerBinding] = {}
        prepared: list[McpServerBinding] = []
        try:
            for name, raw_config in sorted(configs.items()):
                if not isinstance(raw_config, Mapping):
                    raise TypeError(f"MCP server 配置必须是 mapping: {name}")
                spec = McpServerSpec.from_mapping(
                    str(name),
                    raw_config,
                    owner="workspace",
                )
                active = self._workspace_mcp_servers.get(spec.name)
                if active is not None and active.spec == spec:
                    candidate[spec.name] = active
                    continue
                self._require_blue_green_capable(active, spec)
                binding = await McpServerBinding.prepare(
                    spec,
                    client_factory=self._mcp_client_factory,
                )
                candidate[spec.name] = binding
                prepared.append(binding)
            return candidate, prepared
        except BaseException:
            await asyncio.gather(
                *(binding.close() for binding in prepared),
                return_exceptions=True,
            )
            raise

    def _read_workspace_server_configs(self) -> dict[str, Any]:
        path = (
            self._workspace / "mcp_servers.json"
            if self._workspace is not None
            else None
        )
        if path is None or not path.exists():
            return {}
        data = json.loads(path.read_text(encoding="utf-8"))
        servers = data.get("servers", {})
        if not isinstance(servers, dict):
            raise TypeError("mcp_servers.json 的 servers 必须是 object")
        return cast(dict[str, Any], servers)

    def _read_workspace_source_specs(self) -> tuple[McpProactiveSourceSpec, ...]:
        path = (
            self._workspace / "proactive_sources.json"
            if self._workspace is not None
            else None
        )
        if path is None or not path.exists():
            return ()
        data = json.loads(path.read_text(encoding="utf-8"))
        sources = data.get("sources", [])
        if not isinstance(sources, list):
            raise TypeError("proactive_sources.json 的 sources 必须是 array")
        return tuple(
            McpProactiveSourceSpec.from_mapping(raw)
            for raw in sources
            if isinstance(raw, Mapping) and raw.get("enabled", True)
        )

    def _workspace_topology_revision(self) -> str:
        digest = hashlib.sha256()
        if self._workspace is None:
            return digest.hexdigest()
        for name in ("mcp_servers.json", "proactive_sources.json"):
            path = self._workspace / name
            digest.update(name.encode())
            if path.exists():
                digest.update(path.read_bytes())
        return digest.hexdigest()

    async def add_workspace_mcp(
        self,
        *,
        name: str,
        command: list[str],
        env: dict[str, str] | None = None,
        cwd: str | None = None,
    ) -> str:
        configs = self._read_workspace_server_configs()
        if name in configs or name in self._workspace_mcp_servers:
            return f"MCP server {name!r} 已存在。如需更新，请先 mcp_remove 再重新添加。"
        spec = McpServerSpec(
            name=name,
            command=tuple(command),
            env=env or {},
            cwd=cwd,
        )
        old_configs = dict(configs)
        configs[name] = spec.to_mapping()
        if self._mcp_registry is None:
            raise RuntimeError("workspace MCP registry is unavailable")
        self._mcp_registry.replace_raw_configs(configs)
        try:
            snapshot = await self.reconcile_workspace_mcp()
        except Exception as error:
            self._mcp_registry.replace_raw_configs(old_configs)
            return f"连接 MCP server {name!r} 失败：{error}"
        binding = cast(McpServerBinding, snapshot.mcp_servers[name])
        names = [tool.tool.name for tool in binding.tools]
        return (
            f"已连接 MCP server {name!r}，注册了 {len(names)} 个工具：\n"
            + "\n".join(f"- {tool_name}" for tool_name in names)
        )

    async def remove_workspace_mcp(self, name: str) -> str:
        configs = self._read_workspace_server_configs()
        if name not in configs:
            return f"MCP server {name!r} 不是 workspace 配置，无法通过 mcp_remove 注销。"
        old_configs = dict(configs)
        configs.pop(name)
        if self._mcp_registry is None:
            raise RuntimeError("workspace MCP registry is unavailable")
        self._mcp_registry.replace_raw_configs(configs)
        try:
            await self.reconcile_workspace_mcp()
        except Exception as error:
            self._mcp_registry.replace_raw_configs(old_configs)
            return f"注销 MCP server {name!r} 失败：{error}"
        return f"已注销 MCP server {name!r}。"

    def list_mcp_servers(self) -> str:
        snapshot = self.current_snapshot
        if snapshot is None or not snapshot.mcp_servers:
            return "当前没有已注册的 MCP server。"
        lines: list[str] = []
        for name, raw_binding in snapshot.mcp_servers.items():
            binding = cast(McpServerBinding, raw_binding)
            tool_names = [item.tool.name for item in binding.tools]
            lines.append(
                f"- {name}（owner={binding.spec.owner}，{len(tool_names)} 个工具）："
                + (", ".join(tool_names) or "无")
            )
        return "\n".join(lines)

    async def call_mcp(
        self,
        server: str,
        tool_name: str,
        arguments: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> str:
        snapshot = self.current_snapshot
        binding = snapshot.mcp_servers.get(server) if snapshot is not None else None
        if binding is None:
            raise RuntimeError(f"unknown MCP server: {server}")
        return await cast(McpServerBinding, binding).connection.call(
            tool_name,
            arguments,
            timeout=timeout,
        )

    async def _prepare_generation(
        self,
        mod: dict[str, str],
    ) -> PluginGeneration | None:
        source_key = mod["import_path"]
        self._generation_sequence += 1
        generation_id = f"{mod['name']}:g{self._generation_sequence}"
        module_path = f"{source_key}__g{self._generation_sequence}"
        plugin_dir = Path(mod["module_path"]).parent
        scope = PluginScope(generation_id)
        staged_bus = _CandidateEventBus(self._event_bus)
        try:
            self._import_plugin(module_path, Path(mod["module_path"]))
            cls = plugin_registry._classes.get(module_path)
            if cls is None:
                raise RuntimeError("插件未注册类")
            instance = cls()
            _apply_manifest(instance, plugin_dir)
            plugin_id = str(instance.name) if instance.name else mod["name"]
            from agent.plugins.context import PluginContext, PluginKVStore

            mcp_servers = await self._prepare_mcp_servers(
                instance,
                owner=plugin_id,
                scope=scope,
            )

            instance.context = PluginContext(  # type: ignore[attr-defined]
                event_bus=staged_bus,
                tool_registry=self._tool_registry,
                plugin_id=plugin_id,
                plugin_dir=plugin_dir,
                kv_store=PluginKVStore(plugin_dir / ".kv.json"),
                config=_load_plugin_config(plugin_dir),
                workspace=self._workspace,
                session_manager=self._session_manager,
                memory_engine=self._memory_engine,
                scope=scope,
                generation_id=generation_id,
                mcp=MappingProxyType(
                    {
                        binding.spec.name: binding.connection
                        for binding in mcp_servers
                    }
                ),
            )
            plugin_registry.register_instance(module_path, instance)
            if hasattr(instance, "initialize"):
                await instance.initialize()
            contributions = self._collect_contributions(
                instance,
                module_path,
                staged_bus,
                mcp_servers=mcp_servers,
            )
            return PluginGeneration(
                source_key=source_key,
                plugin_id=plugin_id,
                generation_id=generation_id,
                module_path=module_path,
                plugin_dir=plugin_dir,
                revision=_source_revision(plugin_dir),
                instance=instance,
                scope=scope,
                contributions=contributions,
            )
        except Exception as error:
            logger.warning("插件 %s 候选加载失败: %s", mod["name"], error)
            await scope.aclose()
            self._remove_module_tree(module_path)
            return None

    async def _publish_prepared(self, source_key: str) -> PluginRuntimeSnapshot:
        generation = self._prepared_generations[source_key]
        generations = {**self._active_generations, source_key: generation}
        snapshot = self._compile_snapshot(generations)
        await self._snapshot_store.publish(snapshot)
        self._prepared_generations.pop(source_key, None)
        previous = self._active_generations.get(source_key)
        if previous is not None:
            previous.state = "retired"
        generation.state = "active"
        self._active_generations = generations
        self._activate_snapshot(snapshot)
        logger.info(
            "插件代际已发布: plugin=%s generation=%s snapshot=%s",
            generation.plugin_id,
            generation.generation_id,
            snapshot.snapshot_id,
        )
        return snapshot

    def _compile_snapshot(
        self,
        generations: dict[str, PluginGeneration],
        *,
        workspace_servers: dict[str, McpServerBinding] | None = None,
        workspace_sources: tuple[McpProactiveSourceSpec, ...] | None = None,
    ) -> PluginRuntimeSnapshot:
        tools = (
            self._tool_registry.fork(
                excluded_names=self._published_plugin_tool_names,
            )
            if self._tool_registry is not None
            else None
        )
        event_handlers: dict[type[object], list[object]] = {}
        ordered = [generations[key] for key in sorted(generations)]
        mcp_servers = dict(
            self._workspace_mcp_servers
            if workspace_servers is None
            else workspace_servers
        )
        if tools is not None:
            for server_name, binding in mcp_servers.items():
                if server_name in tools.get_mcp_server_names():
                    raise RuntimeError(f"MCP server 名称冲突: {server_name}")
                for bound_tool in binding.tools:
                    name = bound_tool.tool.name
                    if tools.has_tool(name):
                        raise RuntimeError(f"MCP 工具名称冲突: {name}")
                    tools.register(
                        bound_tool.tool,
                        risk=bound_tool.risk,
                        source_type="mcp",
                        source_name=server_name,
                    )
            for generation in ordered:
                for contribution in generation.contributions.tools:
                    name = contribution.tool.name
                    if tools.has_tool(name):
                        raise RuntimeError(f"插件工具名称冲突: {name}")
                    tools.register(
                        contribution.tool,
                        risk=contribution.risk,
                        always_on=contribution.always_on,
                        search_hint=contribution.search_hint,
                        source_type="plugin",
                        source_name=contribution.source_name,
                    )
                for binding in generation.contributions.mcp_servers:
                    typed_binding = cast(McpServerBinding, binding)
                    server_name = typed_binding.spec.name
                    if server_name in mcp_servers:
                        raise RuntimeError(f"MCP server 名称冲突: {server_name}")
                    if server_name in tools.get_mcp_server_names():
                        raise RuntimeError(f"MCP server 名称冲突: {server_name}")
                    mcp_servers[server_name] = typed_binding
                    for bound_tool in typed_binding.tools:
                        name = bound_tool.tool.name
                        if tools.has_tool(name):
                            raise RuntimeError(f"MCP 工具名称冲突: {name}")
                        tools.register(
                            bound_tool.tool,
                            risk=bound_tool.risk,
                            source_type="mcp",
                            source_name=server_name,
                        )
        else:
            for generation in ordered:
                for binding in generation.contributions.mcp_servers:
                    typed_binding = cast(McpServerBinding, binding)
                    server_name = typed_binding.spec.name
                    if server_name in mcp_servers:
                        raise RuntimeError(f"MCP server 名称冲突: {server_name}")
                    mcp_servers[server_name] = typed_binding
        source_specs = (
            self._workspace_mcp_sources
            if workspace_sources is None
            else workspace_sources
        )
        bound_sources: list[BoundMcpProactiveSource] = []
        for source in source_specs:
            binding = mcp_servers.get(source.server)
            if binding is None:
                raise RuntimeError(
                    f"MCP proactive source 引用了未知 server: {source.server}"
                )
            bound_sources.append(
                BoundMcpProactiveSource(spec=source, server=binding)
            )
        for generation in ordered:
            for source in generation.contributions.mcp_sources:
                typed_source = cast(McpProactiveSourceSpec, source)
                binding = mcp_servers.get(typed_source.server)
                if binding is None:
                    raise RuntimeError(
                        f"MCP proactive source 引用了未知 server: {typed_source.server}"
                    )
                bound_sources.append(
                    BoundMcpProactiveSource(spec=typed_source, server=binding)
                )
        for generation in ordered:
            for event_type, handlers in generation.contributions.event_handlers.items():
                event_handlers.setdefault(event_type, []).extend(handlers)
        self._snapshot_sequence += 1
        return PluginRuntimeSnapshot(
            snapshot_id=f"plugins:s{self._snapshot_sequence}",
            generations=MappingProxyType(
                {generation.plugin_id: generation for generation in ordered}
            ),
            tool_registry=tools,
            tool_hooks=tuple(
                hook
                for generation in ordered
                for hook in generation.contributions.tool_hooks
            ),
            before_turn_modules=self._collect_snapshot_field(ordered, "before_turn_modules"),
            before_reasoning_modules=self._collect_snapshot_field(ordered, "before_reasoning_modules"),
            prompt_render_modules=self._collect_snapshot_field(ordered, "prompt_render_modules"),
            before_step_modules=self._collect_snapshot_field(ordered, "before_step_modules"),
            after_step_modules=self._collect_snapshot_field(ordered, "after_step_modules"),
            after_reasoning_modules=self._collect_snapshot_field(ordered, "after_reasoning_modules"),
            after_turn_modules=self._collect_snapshot_field(ordered, "after_turn_modules"),
            proactive_modules=self._collect_snapshot_field(ordered, "proactive_modules"),
            mcp_servers=MappingProxyType(dict(mcp_servers)),
            mcp_sources=tuple(bound_sources),
            event_handlers=MappingProxyType(
                {event_type: tuple(handlers) for event_type, handlers in event_handlers.items()}
            ),
        )

    @staticmethod
    def _collect_snapshot_field(
        generations: list[PluginGeneration],
        field_name: str,
    ) -> tuple[object, ...]:
        return tuple(
            item
            for generation in generations
            for item in getattr(generation.contributions, field_name)
        )

    def _collect_contributions(
        self,
        instance: Any,
        module_path: str,
        staged_bus: _CandidateEventBus,
        *,
        mcp_servers: tuple[McpServerBinding, ...] = (),
    ) -> PluginContributions:
        event_handlers = {
            event_type: list(handlers)
            for event_type, handlers in staged_bus.frozen_handlers().items()
        }
        tools: list[PluginToolContribution] = []
        hooks: list[object] = []
        for metadata in plugin_registry.get_handlers_by_module_path(module_path):
            if metadata.kind == MetadataKind.LIFECYCLE:
                ctx_type = _EVENT_TYPE_MAP.get(metadata.event_type)  # type: ignore[arg-type]
                if ctx_type is not None:
                    event_handlers.setdefault(ctx_type, []).append(
                        functools.partial(metadata.handler, instance)
                    )
            elif metadata.kind == MetadataKind.TOOL:
                tools.append(self._build_tool_contribution(instance, metadata))
            elif metadata.kind == MetadataKind.TOOL_HOOK:
                hooks.append(
                    _PluginToolHook(
                        name=f"plugin:{getattr(instance, 'name', module_path)}:{metadata.handler_name}",
                        handler=functools.partial(metadata.handler, instance),
                        tool_name_filter=metadata.hook_tool_name,
                    )
                )
        return PluginContributions(
            tools=tuple(tools),
            tool_hooks=tuple(hooks),
            before_turn_modules=tuple(_load_module_list(instance, "before_turn_modules")),
            before_reasoning_modules=tuple(_load_module_list(instance, "before_reasoning_modules")),
            prompt_render_modules=tuple(_load_module_list(instance, "prompt_render_modules")),
            before_step_modules=tuple(_load_module_list(instance, "before_step_modules")),
            after_step_modules=tuple(_load_module_list(instance, "after_step_modules")),
            after_reasoning_modules=tuple(_load_module_list(instance, "after_reasoning_modules")),
            after_turn_modules=tuple(_load_module_list(instance, "after_turn_modules")),
            proactive_modules=tuple(_load_module_list(instance, "proactive_modules")),
            mcp_servers=mcp_servers,
            mcp_sources=tuple(self._load_mcp_sources(instance)),
            event_handlers={
                event_type: tuple(handlers)
                for event_type, handlers in event_handlers.items()
            },
        )

    async def _prepare_mcp_servers(
        self,
        instance: Any,
        *,
        owner: str,
        scope: PluginScope,
    ) -> tuple[McpServerBinding, ...]:
        raw_servers = _load_module_list(instance, "mcp_servers")
        bindings: list[McpServerBinding] = []
        for raw in raw_servers:
            if isinstance(raw, McpServerSpec):
                spec = replace(raw, owner=owner)
            elif isinstance(raw, Mapping):
                name = str(raw.get("name") or "")
                spec = McpServerSpec.from_mapping(name, raw, owner=owner)
            else:
                raise TypeError(
                    f"mcp_servers() 必须返回 McpServerSpec 或 mapping: {raw!r}"
                )
            self._require_blue_green_capable(
                self._active_mcp_binding(owner, spec.name),
                spec,
            )
            binding = await McpServerBinding.prepare(
                spec,
                client_factory=self._mcp_client_factory,
            )
            scope.defer(f"mcp:{spec.name}", binding.close)
            bindings.append(binding)
        return tuple(bindings)

    def _active_mcp_binding(
        self,
        owner: str,
        server_name: str,
    ) -> McpServerBinding | None:
        for generation in self._active_generations.values():
            if generation.plugin_id != owner:
                continue
            for raw_binding in generation.contributions.mcp_servers:
                binding = cast(McpServerBinding, raw_binding)
                if binding.spec.name == server_name:
                    return binding
        return None

    @staticmethod
    def _require_blue_green_capable(
        active: McpServerBinding | None,
        candidate: McpServerSpec,
    ) -> None:
        if active is None or not (active.spec.exclusive or candidate.exclusive):
            return
        raise RuntimeError(
            f"exclusive MCP server {candidate.name!r} 不支持无中断换代，请重启进程"
        )

    @staticmethod
    def _load_mcp_sources(instance: Any) -> list[McpProactiveSourceSpec]:
        sources: list[McpProactiveSourceSpec] = []
        for raw in _load_module_list(instance, "proactive_sources"):
            if isinstance(raw, McpProactiveSourceSpec):
                sources.append(raw)
            elif isinstance(raw, Mapping):
                sources.append(McpProactiveSourceSpec.from_mapping(raw))
            else:
                raise TypeError(
                    "proactive_sources() 必须返回 McpProactiveSourceSpec 或 mapping: "
                    f"{raw!r}"
                )
        return sources

    def _build_tool_contribution(self, instance: Any, metadata: Any) -> PluginToolContribution:
        from agent.tools.base import Tool as AgentTool

        tool_name = metadata.tool_name or metadata.handler_name
        tool_class = type(
            f"PluginTool_{tool_name}",
            (AgentTool,),
            {
                "name": tool_name,
                "description": (metadata.handler.__doc__ or "").strip(),
                "parameters": metadata.tool_schema
                or {"type": "object", "properties": {}, "required": []},
                "execute": _make_execute(
                    functools.partial(metadata.handler, instance, None)
                ),
            },
        )
        return PluginToolContribution(
            tool=tool_class(),
            risk=metadata.tool_risk or "read-write",
            always_on=bool(metadata.tool_always_on),
            search_hint=metadata.tool_search_hint,
            source_name=getattr(instance, "name", None) or type(instance).__name__,
        )

    def _activate_snapshot(self, snapshot: PluginRuntimeSnapshot) -> None:
        if self._tool_registry is not None:
            for name in self._published_plugin_tool_names:
                self._tool_registry.unregister(name)
            self._published_plugin_tool_names.clear()
            for generation in snapshot.generations.values():
                typed = cast(PluginGeneration, generation)
                for contribution in typed.contributions.tools:
                    self._tool_registry.register(
                        contribution.tool,
                        risk=contribution.risk,
                        always_on=contribution.always_on,
                        search_hint=contribution.search_hint,
                        source_type="plugin",
                        source_name=contribution.source_name,
                    )
                    self._published_plugin_tool_names.add(contribution.tool.name)
            for raw_binding in snapshot.mcp_servers.values():
                binding = cast(McpServerBinding, raw_binding)
                for bound_tool in binding.tools:
                    self._tool_registry.register(
                        bound_tool.tool,
                        risk=bound_tool.risk,
                        source_type="mcp",
                        source_name=binding.spec.name,
                    )
                    self._published_plugin_tool_names.add(bound_tool.tool.name)
        self._loaded = {
            cast(PluginGeneration, generation).module_path
            for generation in snapshot.generations.values()
        }
        for raw_generation in snapshot.generations.values():
            generation = cast(PluginGeneration, raw_generation)
            module = sys.modules.get(generation.module_path)
            if module is not None:
                sys.modules[generation.source_key] = module

    async def _on_snapshot_drained(self, snapshot: PluginRuntimeSnapshot) -> None:
        for raw_generation in snapshot.generations.values():
            generation = cast(PluginGeneration, raw_generation)
            if self._snapshot_store.generation_is_referenced_elsewhere(
                generation,
                excluding_snapshot_id=snapshot.snapshot_id,
            ):
                continue
            await self._dispose_generation(generation, state="retired")
        for raw_binding in snapshot.mcp_servers.values():
            binding = cast(McpServerBinding, raw_binding)
            if binding.spec.owner != "workspace":
                continue
            if self._snapshot_store.resource_is_referenced_elsewhere(
                binding,
                field_name="mcp_servers",
                excluding_snapshot_id=snapshot.snapshot_id,
            ):
                continue
            await binding.close()

    async def _dispose_generation(
        self,
        generation: PluginGeneration,
        *,
        state: str,
    ) -> None:
        if generation.state in {"closed", "failed", "discarded"}:
            return
        instance = generation.instance
        if hasattr(instance, "terminate"):
            try:
                await instance.terminate()
            except Exception as error:
                logger.warning("插件 terminate 失败 (%s): %s", generation.plugin_id, error)
        failures = await generation.scope.aclose()
        for failure in failures:
            logger.warning(
                "插件资源清理失败: plugin=%s resource=%s error=%s",
                generation.plugin_id,
                failure.resource,
                failure.error,
            )
        module = sys.modules.get(generation.module_path)
        if sys.modules.get(generation.source_key) is module:
            sys.modules.pop(generation.source_key, None)
        self._remove_module_tree(generation.module_path)
        generation.state = state

    def _remove_module_tree(self, module_path: str) -> None:
        plugin_registry.remove_plugin(module_path)
        for name in tuple(sys.modules):
            if name == module_path or name.startswith(f"{module_path}."):
                sys.modules.pop(name, None)

    @staticmethod
    def _resolve_source_key(
        plugin_id: str,
        generations: dict[str, PluginGeneration],
        *,
        required: bool = True,
    ) -> str | None:
        if plugin_id in generations:
            return plugin_id
        for source_key, generation in generations.items():
            if generation.plugin_id == plugin_id:
                return source_key
        if required:
            raise KeyError(f"plugin generation not found: {plugin_id}")
        return None

    def _import_plugin(self, module_name: str, path: Path) -> None:
        # 1. 把 plugin.py 当成包入口加载，允许数字前缀目录里的插件使用相对 import。
        spec = importlib.util.spec_from_file_location(
            module_name,
            path,
            submodule_search_locations=[str(path.parent)],
        )
        if spec is None or spec.loader is None:
            raise ImportError(f"无法加载插件文件: {path}")
        # 2. 先注册到 sys.modules 再执行，避免插件内部相对 import 找不到自身
        for cache_dir in path.parent.rglob("__pycache__"):
            for bytecode in cache_dir.glob("*.pyc"):
                bytecode.unlink(missing_ok=True)
        importlib.invalidate_caches()
        module = importlib.util.module_from_spec(spec)
        sys.modules[module_name] = module
        code = compile(path.read_text(encoding="utf-8"), str(path), "exec")
        exec(code, module.__dict__)

    async def terminate_all(self) -> None:
        for generation in tuple(self._prepared_generations.values()):
            await self._dispose_generation(generation, state="discarded")
        self._prepared_generations.clear()
        await self._snapshot_store.close()
        self._active_generations.clear()
        self._workspace_mcp_servers.clear()
        self._workspace_mcp_sources = ()
        if self._tool_registry is not None:
            for name in self._published_plugin_tool_names:
                self._tool_registry.unregister(name)
        self._published_plugin_tool_names.clear()
        self._loaded.clear()


def _source_revision(plugin_dir: Path) -> str:
    digest = hashlib.sha256()
    excluded_dirs = {".git", "__pycache__", ".pytest_cache", ".mypy_cache"}
    excluded_files = {".kv.json"}
    for current, directories, filenames in os.walk(plugin_dir):
        directories[:] = sorted(
            name for name in directories if name not in excluded_dirs
        )
        root = Path(current)
        for name in sorted(filenames):
            if name in excluded_files or name.endswith((".pyc", ".pyo")):
                continue
            path = root / name
            digest.update(str(path.relative_to(plugin_dir)).encode())
            digest.update(path.read_bytes())
    return digest.hexdigest()


def _load_plugin_config(plugin_dir: Path) -> "Any":
    # 1. 读取 _conf_schema.json，提取每个字段的 default 值
    from agent.plugins.config import PluginConfig
    schema_path = plugin_dir / "_conf_schema.json"
    if not schema_path.exists():
        return None
    try:
        loaded = json.loads(schema_path.read_text(encoding="utf-8"))
    except Exception as e:
        logger.warning("_conf_schema.json 读取失败 (%s): %s", plugin_dir, e)
        return None
    if not isinstance(loaded, dict):
        logger.warning("_conf_schema.json 格式错误，期望 dict (%s)", plugin_dir)
        return None
    raw: dict[str, object] = cast("dict[str, object]", loaded)
    values: dict[str, Any] = {}
    for key, spec in raw.items():
        if not isinstance(key, str):
            continue
        if not isinstance(spec, dict):
            continue
        if "default" in spec:
            values[key] = spec["default"]
    # 2. 读取 plugin_config.json，用户级覆盖默认值
    override_path = plugin_dir / "plugin_config.json"
    if override_path.exists():
        try:
            override = json.loads(override_path.read_text(encoding="utf-8"))
        except Exception as e:
            logger.warning("plugin_config.json 读取失败 (%s): %s", plugin_dir, e)
        else:
            if isinstance(override, dict):
                raw_override: dict[str, object] = cast("dict[str, object]", override)
                for key, value in raw_override.items():
                    if not isinstance(key, str):
                        continue
                    values[key] = value
            else:
                logger.warning("plugin_config.json 格式错误，期望 dict (%s)", plugin_dir)
    return PluginConfig(values)


def _load_module_list(instance: Any, method_name: str) -> list[object]:
    provider = getattr(instance, method_name, None)
    if provider is None:
        return []
    if not callable(provider):
        logger.warning("插件 %s.%s 不是可调用对象", type(instance).__name__, method_name)
        return []
    try:
        loaded = provider()
    except Exception as e:
        logger.warning("插件 %s.%s 加载失败: %s", type(instance).__name__, method_name, e)
        return []
    if loaded is None:
        return []
    if not isinstance(loaded, list):
        logger.warning("插件 %s.%s 返回值不是 list", type(instance).__name__, method_name)
        return []
    return loaded


_MANIFEST_FIELDS = ("name", "version", "desc", "author")


def _apply_manifest(instance: Any, plugin_dir: Path) -> None:
    manifest_path = plugin_dir / "manifest.yaml"
    if not manifest_path.exists():
        return
    try:
        import yaml
        loaded = yaml.safe_load(manifest_path.read_text(encoding="utf-8"))
    except Exception as e:
        logger.warning("manifest.yaml 读取失败 (%s): %s", plugin_dir, e)
        return
    if not isinstance(loaded, dict):
        logger.warning("manifest.yaml 格式错误，期望 dict (%s)", plugin_dir)
        return
    raw: dict[str, object] = cast("dict[str, object]", loaded)
    # 逐字段覆盖实例属性，非字符串值转 str，缺失字段跳过
    for field in _MANIFEST_FIELDS:
        val = raw.get(field)
        if val is not None:
            setattr(instance, field, str(val))


def _make_execute(bound: Any) -> Any:
    # 预先提取插件函数接受的参数名（排除 self/event），用于过滤 Registry 注入的 context 字段
    sig = inspect.signature(bound)
    accepted = frozenset(
        name for name in sig.parameters if name not in ("self", "event")
    )

    # 工厂函数把 bound 和 accepted 锁进闭包，避免动态 type() 时 self 顶掉 bound
    async def execute(self: Any, **kwargs: Any) -> str:
        filtered = {k: v for k, v in kwargs.items() if k in accepted}
        result = bound(**filtered)
        if inspect.isawaitable(result):
            result = await result
        return str(result)
    return execute


class _PluginToolHook(ToolHook):
    """将插件的 @on_tool_pre handler 适配为 ToolExecutor 的 ToolHook 接口。"""

    event = "pre_tool_use"

    def __init__(
        self,
        name: str,
        handler: Any,
        tool_name_filter: str | None = None,
    ) -> None:
        self.name = name
        self._handler = handler
        self._tool_name_filter = tool_name_filter

    def matches(self, ctx: HookContext) -> bool:
        if self._tool_name_filter is None:
            return True
        return ctx.request.tool_name == self._tool_name_filter

    async def run(self, ctx: HookContext) -> HookOutcome:
        # 1. 构造 PreToolCtx（复制 arguments，避免插件直接改原对象）
        event = PreToolCtx(
            session_key=ctx.request.session_key,
            channel=ctx.request.channel,
            chat_id=ctx.request.chat_id,
            tool_name=ctx.request.tool_name,
            arguments=dict(ctx.current_arguments),
            call_id=ctx.request.call_id,
            source=ctx.request.source,
            request_text=ctx.request.request_text,
            tool_batch=ctx.request.tool_batch,
            tool_batch_index=ctx.request.tool_batch_index,
        )
        # 2. 调插件 handler，返回值决定行为
        result = self._handler(event)
        if inspect.isawaitable(result):
            result = await result
        # 3. None → 不改参；dict → 新 arguments；HookOutcome → 允许插件直接 deny
        if result is None:
            return HookOutcome()
        if isinstance(result, HookOutcome):
            return result
        if isinstance(result, dict):
            return HookOutcome(updated_input=cast("dict[str, Any]", result))
        return HookOutcome()
