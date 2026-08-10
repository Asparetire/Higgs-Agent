from __future__ import annotations

from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Mapping


MCP_TOOL_RISKS = frozenset({"read-only", "write", "external-side-effect"})


def normalize_tool_risk(value: object) -> str:
    risk = str(value or "external-side-effect").strip().lower()
    if risk == "read-write":
        risk = "write"
    if risk not in MCP_TOOL_RISKS:
        raise ValueError(f"unsupported MCP tool risk: {value!r}")
    return risk


@dataclass(frozen=True)
class McpServerSpec:
    """Declarative configuration for one MCP server connection."""

    name: str
    command: tuple[str, ...]
    env: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    cwd: str | None = None
    default_risk: str = "external-side-effect"
    tool_risks: Mapping[str, str] = field(
        default_factory=lambda: MappingProxyType({})
    )
    owner: str = "workspace"
    exclusive: bool = False

    def __post_init__(self) -> None:
        name = str(self.name or "").strip()
        command = tuple(str(item) for item in self.command if str(item))
        if not name:
            raise ValueError("MCP server name cannot be empty")
        if not command:
            raise ValueError(f"MCP server command cannot be empty: {name}")
        normalized_risks = {
            str(tool_name): normalize_tool_risk(risk)
            for tool_name, risk in self.tool_risks.items()
        }
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "command", command)
        object.__setattr__(
            self,
            "env",
            MappingProxyType({str(key): str(value) for key, value in self.env.items()}),
        )
        object.__setattr__(self, "default_risk", normalize_tool_risk(self.default_risk))
        object.__setattr__(self, "tool_risks", MappingProxyType(normalized_risks))
        object.__setattr__(self, "owner", str(self.owner or "workspace").strip())

    def risk_for(self, remote_tool_name: str) -> str:
        return self.tool_risks.get(remote_tool_name, self.default_risk)

    @classmethod
    def from_mapping(
        cls,
        name: str,
        config: Mapping[str, Any],
        *,
        owner: str = "workspace",
    ) -> "McpServerSpec":
        return cls(
            name=name,
            command=tuple(config.get("command") or ()),
            env=config.get("env") or {},
            cwd=config.get("cwd"),
            default_risk=config.get("default_risk", "external-side-effect"),
            tool_risks=config.get("tool_risks") or {},
            owner=owner,
            exclusive=bool(config.get("exclusive", False)),
        )

    def to_mapping(self) -> dict[str, object]:
        result: dict[str, object] = {
            "command": list(self.command),
            "env": dict(self.env),
            "cwd": self.cwd,
        }
        if self.default_risk != "external-side-effect":
            result["default_risk"] = self.default_risk
        if self.tool_risks:
            result["tool_risks"] = dict(self.tool_risks)
        if self.exclusive:
            result["exclusive"] = True
        return result


@dataclass(frozen=True)
class McpProactiveSourceSpec:
    """Optional proactive-source capability exposed by an MCP server."""

    server: str
    channel: str = ""
    get_tool: str | None = None
    ack_tool: str | None = None
    poll_tool: str | None = None

    def __post_init__(self) -> None:
        server = str(self.server or "").strip()
        channel = str(self.channel or "").strip().lower()
        if not server:
            raise ValueError("MCP proactive source server cannot be empty")
        if channel not in {"", "alert", "content", "context"}:
            raise ValueError(f"unsupported MCP proactive channel: {channel!r}")
        object.__setattr__(self, "server", server)
        object.__setattr__(self, "channel", channel)

    @classmethod
    def from_mapping(cls, config: Mapping[str, Any]) -> "McpProactiveSourceSpec":
        return cls(
            server=str(config.get("server") or ""),
            channel=str(config.get("channel") or ""),
            get_tool=config.get("get_tool"),
            ack_tool=config.get("ack_tool"),
            poll_tool=config.get("poll_tool"),
        )
