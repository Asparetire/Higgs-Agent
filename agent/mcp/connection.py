from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Protocol

from agent.mcp.client import McpClient, McpToolInfo
from agent.mcp.types import McpServerSpec


class McpClientLike(Protocol):
    name: str

    async def connect(self) -> list[McpToolInfo]: ...

    async def call(
        self,
        tool_name: str,
        arguments: dict,
        *,
        timeout: float | None = None,
    ) -> str: ...

    async def disconnect(self) -> None: ...


McpClientFactory = Callable[..., McpClientLike]


class McpConnection:
    """One serialized, reconnecting MCP transport owned by a runtime generation."""

    def __init__(
        self,
        spec: McpServerSpec,
        *,
        client_factory: McpClientFactory = McpClient,
    ) -> None:
        self.spec = spec
        self._client_factory = client_factory
        self._client: McpClientLike | None = None
        self._tool_infos: tuple[McpToolInfo, ...] = ()
        self._lock = asyncio.Lock()
        self._closed = False

    @property
    def name(self) -> str:
        return self.spec.name

    @property
    def tool_infos(self) -> tuple[McpToolInfo, ...]:
        return self._tool_infos

    @property
    def connected(self) -> bool:
        return self._client is not None

    async def connect(self) -> tuple[McpToolInfo, ...]:
        async with self._lock:
            return await self._connect_locked()

    async def call(
        self,
        tool_name: str,
        arguments: dict,
        *,
        timeout: float | None = None,
    ) -> str:
        async with self._lock:
            await self._connect_locked()
            client = self._client
            assert client is not None
            try:
                return await client.call(tool_name, arguments, timeout=timeout)
            except TimeoutError:
                await self._disconnect_locked()
                raise
            except asyncio.CancelledError:
                raise
            except Exception:
                await self._disconnect_locked()
                await self._connect_locked()
                retry_client = self._client
                assert retry_client is not None
                try:
                    return await retry_client.call(
                        tool_name,
                        arguments,
                        timeout=timeout,
                    )
                except BaseException:
                    await self._disconnect_locked()
                    raise

    async def close(self) -> None:
        async with self._lock:
            self._closed = True
            await self._disconnect_locked()

    async def _connect_locked(self) -> tuple[McpToolInfo, ...]:
        if self._closed:
            raise RuntimeError(f"MCP connection is closed: {self.name}")
        if self._client is not None:
            return self._tool_infos
        client = self._client_factory(
            name=self.spec.name,
            command=list(self.spec.command),
            env=dict(self.spec.env),
            cwd=self.spec.cwd,
        )
        try:
            infos = await client.connect()
        except BaseException:
            await client.disconnect()
            raise
        self._client = client
        self._tool_infos = tuple(infos)
        return self._tool_infos

    async def _disconnect_locked(self) -> None:
        client = self._client
        self._client = None
        if client is not None:
            await client.disconnect()
