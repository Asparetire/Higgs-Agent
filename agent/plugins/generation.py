from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from agent.plugins.scope import PluginScope


@dataclass(frozen=True)
class PluginToolContribution:
    tool: Any
    risk: str
    always_on: bool
    search_hint: str | None
    source_name: str


@dataclass(frozen=True)
class PluginContributions:
    tools: tuple[PluginToolContribution, ...] = ()
    tool_hooks: tuple[object, ...] = ()
    before_turn_modules: tuple[object, ...] = ()
    before_reasoning_modules: tuple[object, ...] = ()
    prompt_render_modules: tuple[object, ...] = ()
    before_step_modules: tuple[object, ...] = ()
    after_step_modules: tuple[object, ...] = ()
    after_reasoning_modules: tuple[object, ...] = ()
    after_turn_modules: tuple[object, ...] = ()
    proactive_modules: tuple[object, ...] = ()
    event_handlers: dict[type[object], tuple[object, ...]] = field(default_factory=dict)
    mcp_servers: tuple[Any, ...] = ()
    mcp_sources: tuple[Any, ...] = ()


@dataclass
class PluginGeneration:
    source_key: str
    plugin_id: str
    generation_id: str
    module_path: str
    plugin_dir: Path
    revision: str
    instance: object
    scope: PluginScope
    contributions: PluginContributions
    state: str = "prepared"
