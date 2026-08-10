from __future__ import annotations

import asyncio

import pytest

from agent.mcp.client import McpToolInfo
from agent.mcp.connection import McpConnection
from agent.mcp.types import McpServerSpec


def _spec(**overrides) -> McpServerSpec:
    values = {"name": "github", "command": ("github-mcp",)}
    values.update(overrides)
    return McpServerSpec(**values)


def test_server_spec_normalizes_explicit_tool_risks() -> None:
    spec = _spec(
        default_risk="read-write",
        tool_risks={"list_pull_requests": "read-only", "merge_pull_request": "write"},
    )

    assert spec.default_risk == "write"
    assert spec.risk_for("list_pull_requests") == "read-only"
    assert spec.risk_for("merge_pull_request") == "write"
    assert spec.risk_for("create_pull_request") == "write"


@pytest.mark.asyncio
async def test_connection_serializes_calls_for_one_stdio_server() -> None:
    active = 0
    max_active = 0

    class Client:
        name = "github"

        async def connect(self):
            return [McpToolInfo("list_pull_requests", "List PRs", {})]

        async def call(self, tool_name, arguments, *, timeout=None):
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            await asyncio.sleep(0)
            active -= 1
            return tool_name

        async def disconnect(self):
            return None

    connection = McpConnection(_spec(), client_factory=lambda **_: Client())
    await asyncio.gather(
        connection.call("list_pull_requests", {}),
        connection.call("merge_pull_request", {}),
    )

    assert max_active == 1


@pytest.mark.asyncio
async def test_connection_reconnects_once_after_transport_failure() -> None:
    clients = []

    class Client:
        name = "github"

        def __init__(self, should_fail: bool) -> None:
            self.should_fail = should_fail
            self.disconnected = False

        async def connect(self):
            return [McpToolInfo("merge_pull_request", "Merge PR", {})]

        async def call(self, tool_name, arguments, *, timeout=None):
            if self.should_fail:
                raise ConnectionError("closed")
            return "merged"

        async def disconnect(self):
            self.disconnected = True

    def factory(**_):
        client = Client(should_fail=not clients)
        clients.append(client)
        return client

    connection = McpConnection(_spec(), client_factory=factory)

    assert await connection.call("merge_pull_request", {"number": 1}) == "merged"
    assert len(clients) == 2
    assert clients[0].disconnected is True


@pytest.mark.asyncio
async def test_connection_disconnects_timeout_without_retry() -> None:
    clients = []

    class Client:
        name = "github"

        async def connect(self):
            return []

        async def call(self, tool_name, arguments, *, timeout=None):
            raise TimeoutError("slow")

        async def disconnect(self):
            return None

    def factory(**_):
        client = Client()
        clients.append(client)
        return client

    connection = McpConnection(_spec(), client_factory=factory)

    with pytest.raises(TimeoutError):
        await connection.call("merge_pull_request", {}, timeout=1)

    assert len(clients) == 1
    assert connection.connected is False


@pytest.mark.asyncio
async def test_close_waits_for_inflight_call() -> None:
    entered = asyncio.Event()
    release = asyncio.Event()
    disconnected = asyncio.Event()

    class Client:
        name = "github"

        async def connect(self):
            return []

        async def call(self, tool_name, arguments, *, timeout=None):
            entered.set()
            await release.wait()
            return "ok"

        async def disconnect(self):
            disconnected.set()

    connection = McpConnection(_spec(), client_factory=lambda **_: Client())
    call = asyncio.create_task(connection.call("list_pull_requests", {}))
    await entered.wait()
    close = asyncio.create_task(connection.close())
    await asyncio.sleep(0)

    assert disconnected.is_set() is False
    release.set()
    assert await call == "ok"
    await close
    assert disconnected.is_set() is True
