"""
proactive/mcp_sources.py — 从 MCP server 拉取 ProactiveEvent 的通用客户端。

读取 ~/.akashic/workspace/proactive_sources.json 中的配置，
动态调用各 MCP server 的 get_tool / ack_tool。

使用项目自带的 agent.mcp.client.McpClient，无需额外依赖。
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from pathlib import Path
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Protocol

from agent.mcp.types import McpProactiveSourceSpec
from proactive_v2.contracts import MCP_SOURCE_PREFIX

if TYPE_CHECKING:
    from proactive_v2.event import AlertEvent

logger = logging.getLogger(__name__)

_DEFAULT_WORKSPACE = Path.home() / ".akashic" / "workspace"
_POLL_TOOL_TIMEOUT = 180.0


class McpRuntime(Protocol):
    @property
    def workspace(self) -> Path: ...

    async def call(
        self,
        server: str,
        tool_name: str,
        arguments: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> Any: ...


class EmptyMcpRuntime:
    """Fallback for isolated proactive tests and deployments without MCP."""

    def __init__(self, workspace: Path | None = None) -> None:
        self.workspace = workspace or _DEFAULT_WORKSPACE

    async def call(
        self,
        server: str,
        tool_name: str,
        arguments: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> Any:
        _ = (tool_name, arguments, timeout)
        raise RuntimeError(f"unknown MCP server: {server}")


class McpSourceBinding(Protocol):
    spec: McpProactiveSourceSpec

    @property
    def server_name(self) -> str: ...

    @property
    def channel(self) -> str: ...

    async def call(
        self,
        tool_name: str,
        arguments: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> Any: ...


@dataclass(frozen=True)
class RuntimeMcpSourceBinding:
    spec: McpProactiveSourceSpec
    runtime: McpRuntime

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
        return await self.runtime.call(
            self.spec.server,
            tool_name,
            arguments,
            timeout=timeout,
        )


def bind_workspace_sources(runtime: McpRuntime) -> tuple[McpSourceBinding, ...]:
    return tuple(
        RuntimeMcpSourceBinding(
            spec=McpProactiveSourceSpec.from_mapping(raw),
            runtime=runtime,
        )
        for raw in _load_sources(runtime.workspace)
    )


# ---------------------------------------------------------------------------
# Config loaders
# ---------------------------------------------------------------------------

def _load_sources(workspace: Path) -> list[dict]:
    path = workspace / "proactive_sources.json"
    try:
        data = json.loads(path.read_text())
        return [s for s in data.get("sources", []) if s.get("enabled", True)]
    except FileNotFoundError:
        return []
    except Exception as e:
        logger.warning("[mcp_sources] proactive_sources.json 读取失败: %s", e)
        return []


def _get_server_cfg(server_name: str, workspace: Path) -> dict | None:
    path = workspace / "mcp_servers.json"
    try:
        data = json.loads(path.read_text())
        return data.get("servers", {}).get(server_name)
    except Exception as e:
        logger.warning("[mcp_sources] mcp_servers.json 读取失败: %s", e)
        return None


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def poll_content_feeds() -> None:
    raise RuntimeError("mcp_sources.sync API 已移除，请使用 poll_content_feeds_async")


def fetch_alert_events() -> list[dict]:
    raise RuntimeError("mcp_sources.sync API 已移除，请使用 fetch_alert_events_async")


def fetch_content_events() -> list[dict]:
    raise RuntimeError("mcp_sources.sync API 已移除，请使用 fetch_content_events_async")


def fetch_context_data() -> list[dict]:
    raise RuntimeError("mcp_sources.sync API 已移除，请使用 fetch_context_data_async")


def acknowledge_events(events: list[AlertEvent]) -> None:
    _ = events
    raise RuntimeError("mcp_sources.sync API 已移除，请使用 acknowledge_events_async")


def acknowledge_content_entries(entries: list[tuple[str, str]], ttl_hours: int | None = None) -> None:
    _ = (entries, ttl_hours)
    raise RuntimeError(
        "mcp_sources.sync API 已移除，请使用 acknowledge_content_entries_async"
    )


# ── Async pool-based variants ─────────────────────────────────────────────────


async def fetch_alert_events_async(sources: Sequence[McpSourceBinding]) -> list[dict]:
    return await _fetch_by_channel_async(sources, channel="alert")


async def fetch_content_events_async(sources: Sequence[McpSourceBinding]) -> list[dict]:
    return await _fetch_by_channel_async(sources, channel="content")


async def fetch_context_data_async(sources: Sequence[McpSourceBinding]) -> list[dict]:
    return await _fetch_by_channel_async(sources, channel="context")


def _decode_result(data: Any) -> Any:
    if not isinstance(data, str):
        return data
    stripped = data.strip()
    if not stripped.startswith(("[", "{")):
        return data
    try:
        return json.loads(stripped)
    except json.JSONDecodeError:
        return data


def _extract_proactive_events(data: Any, *, server: str, kind: str) -> list[dict]:
    # 1. proactive 事件源约定返回 list[dict]。
    # 2. 这里只保留 kind 匹配当前 channel 的事件，并补上 ack_server。
    if not isinstance(data, list):
        return []
    result: list[dict] = []
    for event in data:
        if not isinstance(event, dict) or event.get("kind") != kind:
            continue
        enriched = dict(event)
        enriched.setdefault("ack_server", server)
        result.append(enriched)
    return result


def _extract_context_items(data: Any, *, server: str) -> list[dict]:
    # context 源兼容两种返回形态：
    # 1. 单个 dict：包装成长度为 1 的列表
    # 2. list[dict]：逐条补 _source 后原样返回
    if isinstance(data, dict):
        item = dict(data)
        item.setdefault("_source", server)
        return [item]
    if isinstance(data, list):
        result: list[dict] = []
        for item in data:
            if not isinstance(item, dict):
                continue
            enriched = dict(item)
            enriched.setdefault("_source", server)
            result.append(enriched)
        return result
    return []


async def _fetch_by_channel_async(
    sources: Sequence[McpSourceBinding],
    *,
    channel: str,
) -> list[dict]:
    result: list[dict] = []
    # 1. 先按 channel 从 proactive_sources.json 中挑出本轮该访问的源。
    for source in _sources_by_channel(sources, channel):
        spec = source.spec
        server = source.server_name
        # 2. 每个源默认调用：
        #    - context 走 get_context
        #    - alert/content 走 get_proactive_events
        #    也允许在配置里用 get_tool 覆盖。
        get_tool = spec.get_tool or (
            "get_context" if channel == "context" else "get_proactive_events"
        )
        try:
            # 3. 通过统一 MCP runtime 调远端工具。
            #    runtime.call() 内部负责串行、断线重连和超时。
            data = _decode_result(await source.call(get_tool, {}))
            if channel == "context":
                # 4a. context 通道不看 kind，直接把返回值规范成 list[dict]。
                items = _extract_context_items(data, server=server)
                result.extend(items)
                logger.debug("[mcp_sources] context 源 %s 返回 %d 条", server, len(items))
            else:
                # 4b. alert/content 通道要求远端返回 proactive event 列表，
                #     再按 kind 过滤出当前通道的事件。
                events = _extract_proactive_events(data, server=server, kind=channel)
                result.extend(events)
                logger.debug("[mcp_sources] %s 返回 %d 条 %s 事件", server, len(events), channel)
        except Exception as e:
            # 5. 单个源失败只记日志，不阻断其他源。
            logger.warning(
                "[mcp_sources] fetch_%s %s.%s failed: %s",
                channel,
                server,
                get_tool,
                e,
            )
    return result


def _sources_by_channel(
    sources: Sequence[McpSourceBinding],
    channel: str,
) -> list[McpSourceBinding]:
    result: list[McpSourceBinding] = []
    # 根据 channel 做一层静态路由：
    # - context 只取 channel=context 的源
    # - alert 排除纯 content 源
    # - content 排除纯 alert 源
    for source in sources:
        src_channel = source.channel
        if channel == "context":
            if src_channel == "context":
                result.append(source)
            continue
        if src_channel in ("context",):
            continue
        if channel == "alert" and src_channel in ("content",):
            continue
        if channel == "content" and src_channel in ("alert",):
            continue
        result.append(source)
    return result


def _build_ack_map(
    sources: Sequence[McpSourceBinding],
) -> dict[str, tuple[McpSourceBinding, str, list[str]]]:
    ack_map: dict[str, tuple[McpSourceBinding, str, list[str]]] = {}
    for source in sources:
        ack_tool = source.spec.ack_tool
        if ack_tool:
            ack_map[source.server_name] = (source, ack_tool, [])
    return ack_map


async def poll_content_feeds_async(sources: Sequence[McpSourceBinding]) -> None:
    failed_servers: list[str] = []
    for source in _sources_by_channel(sources, "content"):
        poll_tool = source.spec.poll_tool
        if not poll_tool:
            continue
        server = source.server_name
        try:
            result = await source.call(poll_tool, {}, timeout=_POLL_TOOL_TIMEOUT)
            if isinstance(result, str) and result.startswith("error:"):
                raise RuntimeError(f"poll_feeds 系统级失败: {result}")
            logger.info("[mcp_sources] poll_content_feeds: %s.%s 完成", server, poll_tool)
        except Exception as e:
            logger.warning(
                "[mcp_sources] poll_content_feeds: %s.%s 失败: %s",
                server, poll_tool, e, exc_info=True,
            )
            failed_servers.append(server)
    if failed_servers:
        raise RuntimeError(f"poll_content_feeds 以下源失败: {failed_servers}")


async def acknowledge_events_async(
    sources: Sequence[McpSourceBinding],
    events: list,
) -> None:
    ack_map = _build_ack_map(sources)
    for e in events:
        ack_server: str = getattr(e, "_ack_server", None) or ""
        if not ack_server:
            ack_server = getattr(e, "source_name", "") or ""
        ack_id: str | None = getattr(e, "ack_id", None)
        if ack_server in ack_map and ack_id:
            ack_map[ack_server][2].append(ack_id)
    for server, (source, ack_tool, ids) in ack_map.items():
        if not ids:
            continue
        try:
            await source.call(ack_tool, {"event_ids": ids})
            logger.info("[mcp_sources] acked %d 事件 via %s.%s ids=%s", len(ids), server, ack_tool, ids)
        except Exception as e:
            logger.warning("[mcp_sources] ack failed %s.%s: %s", server, ack_tool, e)


async def acknowledge_content_entries_async(
    sources: Sequence[McpSourceBinding],
    entries: list[tuple[str, str]],
    ttl_hours: int | None = None,
) -> None:
    if not entries:
        return
    ack_map = _build_ack_map(sources)
    for source_key, item_id in entries:
        if not source_key.startswith(MCP_SOURCE_PREFIX):
            continue
        parts = source_key.split(":", 2)
        server = parts[1] if len(parts) >= 2 else ""
        ack_id = parts[2] if len(parts) >= 3 else item_id
        if server in ack_map and ack_id:
            ack_map[server][2].append(ack_id)
    for server, (source, ack_tool, ids) in ack_map.items():
        if not ids:
            continue
        args: dict = {"event_ids": ids}
        if ttl_hours is not None and ttl_hours > 0:
            args["ttl_hours"] = ttl_hours
        try:
            await source.call(ack_tool, args)
        except Exception as e:
            logger.warning("[mcp_sources] content ack failed %s.%s: %s", server, ack_tool, e)
