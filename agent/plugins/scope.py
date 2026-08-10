from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from typing import Any, TypeVar


T = TypeVar("T")
Cleanup = Callable[[], Awaitable[None] | None]


@dataclass(frozen=True)
class CleanupFailure:
    resource: str
    error: str


class PluginScope:
    """Owns resources created by one plugin generation."""

    def __init__(self, generation_id: str) -> None:
        self.generation_id = generation_id
        self._cleanups: list[tuple[str, Cleanup]] = []
        self._closed = False

    @property
    def resource_count(self) -> int:
        return len(self._cleanups)

    @property
    def closed(self) -> bool:
        return self._closed

    def defer(self, resource: str, cleanup: Cleanup) -> None:
        if self._closed:
            raise RuntimeError(f"plugin scope is closed: {self.generation_id}")
        self._cleanups.append((resource, cleanup))

    def create_task(
        self,
        coroutine: Coroutine[Any, Any, T],
        *,
        name: str | None = None,
    ) -> asyncio.Task[T]:
        if self._closed:
            coroutine.close()
            raise RuntimeError(f"plugin scope is closed: {self.generation_id}")
        task = asyncio.create_task(coroutine, name=name)

        async def cancel() -> None:
            if not task.done():
                task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        self.defer(f"task:{name or task.get_name()}", cancel)
        return task

    async def aclose(self) -> list[CleanupFailure]:
        if self._closed:
            return []
        self._closed = True
        failures: list[CleanupFailure] = []
        while self._cleanups:
            resource, cleanup = self._cleanups.pop()
            try:
                result = cleanup()
                if inspect.isawaitable(result):
                    await result
            except (asyncio.CancelledError, Exception) as error:
                failures.append(
                    CleanupFailure(
                        resource=resource,
                        error=str(error) or type(error).__name__,
                    )
                )
        return failures
