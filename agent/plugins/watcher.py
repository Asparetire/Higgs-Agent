from __future__ import annotations

import asyncio
import logging
from contextlib import suppress
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from agent.plugins.manager import PluginManager


logger = logging.getLogger(__name__)


class PluginWatcher:
    """Poll plugin sources and reconcile changed generations in the background."""

    def __init__(
        self,
        manager: "PluginManager",
        *,
        interval_seconds: float = 1.0,
    ) -> None:
        if interval_seconds <= 0:
            raise ValueError("plugin watch interval must be positive")
        self._manager = manager
        self._interval_seconds = interval_seconds
        self._last_revision: str | None = None
        self._wake = asyncio.Event()
        self._stopping = False
        self._task: asyncio.Task[None] | None = None

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    def start(self) -> None:
        if self.running:
            return
        self._stopping = False
        self._wake.clear()
        try:
            self._last_revision = self._manager.watch_revision()
        except Exception as error:
            self._last_revision = None
            logger.warning("插件热重载初始扫描失败，稍后重试: %s", error)
        self._task = asyncio.create_task(
            self._run(),
            name="plugin_hot_reload_watcher",
        )

    def wake(self) -> None:
        """Request an immediate scan without changing the polling interval."""
        self._wake.set()

    async def scan_once(self) -> list[dict[str, object]]:
        try:
            revision = self._manager.watch_revision()
        except Exception as error:
            logger.warning("插件热重载扫描失败，保留当前代: %s", error)
            return []

        if revision == self._last_revision:
            return []

        try:
            results = await self._manager.reconcile_changed()
        except asyncio.CancelledError:
            raise
        except Exception as error:
            logger.warning("插件热重载协调失败，保留当前代并重试: %s", error)
            return []

        self._last_revision = revision
        for result in results:
            logger.info(
                "插件热重载结果: plugin=%s state=%s generation=%s snapshot=%s",
                result.get("plugin_id", "unknown"),
                result.get("state", "unknown"),
                result.get("generation_id", "-"),
                result.get("snapshot_id", "-"),
            )
        return results

    async def stop(self) -> None:
        self._stopping = True
        self._wake.set()
        task = self._task
        self._task = None
        if task is None:
            return
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task

    async def _run(self) -> None:
        while not self._stopping:
            try:
                await asyncio.wait_for(
                    self._wake.wait(),
                    timeout=self._interval_seconds,
                )
            except TimeoutError:
                pass
            self._wake.clear()
            if self._stopping:
                return
            await self.scan_once()
