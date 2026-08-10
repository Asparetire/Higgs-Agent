# MCP 插件与热重载

MCP server 现在可以由插件或 workspace 配置声明。两种入口最终都会编译成同一种运行时拓扑：一条受控连接、一组普通 `Tool`，以及零个或多个可选的 proactive source。

```text
Plugin.mcp_servers() ─┐
                     ├─→ McpServerSpec → connect + tools/list → McpServerBinding
mcp_servers.json ────┘                                      ├─→ 普通 Tool
                                                            └─→ 可选 source
```

MCP 本身不等于主动消息源。一个 server 可以只提供 GitHub、数据库或浏览器工具，不声明任何 source；source 只是同一连接上的可选 `get/poll/ack` 能力。

## GitHub MCP 插件示例

```python
from agent.plugins import McpProactiveSourceSpec, McpServerSpec, Plugin


class GitHubPlugin(Plugin):
    name = "github"

    def mcp_servers(self):
        return [
            McpServerSpec(
                name="github",
                command=("github-mcp-server", "stdio"),
                env={"GITHUB_TOKEN": "..."},
                # 未列出的工具保守地按 external-side-effect 处理。
                default_risk="external-side-effect",
                tool_risks={
                    "list_pull_requests": "read-only",
                    "get_pull_request": "read-only",
                    "list_contributions": "read-only",
                    "create_pull_request": "write",
                    "update_pull_request": "write",
                    "comment_on_pull_request": "external-side-effect",
                    "merge_pull_request": "external-side-effect",
                },
            )
        ]

    # 可选。删除这个方法不会影响上面的普通 GitHub 工具。
    def proactive_sources(self):
        return [
            McpProactiveSourceSpec(
                server="github",
                channel="content",
                get_tool="list_contributions",
                poll_tool="refresh_contributions",
                ack_tool="ack_contributions",
            )
        ]
```

插件 `initialize()` 时可通过 `self.context.mcp["github"]` 访问本代已经完成握手的连接。长生命周期任务仍应使用 `self.context.create_task()`，以便旧代排空后统一取消和清理。

## 风险模型

远程工具不会因为来自 MCP 而绕过现有工具层。`tools/list` 返回的每个工具都会包装成 `mcp_<server>__<tool>`，注册到当前快照的 `ToolRegistry`，并参与 Tool Search 和 Tool Hook。

风险必须按远程工具名声明：

| 风险 | 建议含义 | GitHub 示例 |
|---|---|---|
| `read-only` | 不改变远端状态 | 查看 PR、提交和 contribution |
| `write` | 有边界且通常可修正的状态修改 | 创建或更新草稿 PR |
| `external-side-effect` | 用户可见、对外传播或难以撤销 | 合并 PR、发评论、发布 release |

框架不会根据工具名猜测风险。未声明的工具默认是 `external-side-effect`；旧值 `read-write` 会兼容归一化为 `write`。风险元数据用于搜索和策略判断，不替代 GitHub token scope、服务端鉴权、分支保护或人工审批。

Tool Hook 匹配的是包装后的本地工具名。例如：

```python
@on_tool_pre(tool_name="mcp_github__merge_pull_request")
async def guard_merge(self, ctx):
    ...
```

## 主动链路中的两种 MCP 调用

主动链路需要区分两类语义：

1. 普通远程工具：GitHub 的查看、创建、评论、合并等工具进入主动 tick 使用的同一份工具目录。当前可由 Drift 的工具循环选择，并经过 Tool Hook 与风险元数据；主 Gate/Judge 阶段仍是固定用途，并不会任意执行全部工具。
2. source 协议调用：框架按声明主动执行 `get_tool`、`poll_tool`、`ack_tool`，用于拉取、刷新和确认消息源。这些是受信任的基础设施路由，直接绑定到该快照的连接，不经过 LLM 工具选择和普通 Tool Hook。

因此，把 GitHub MCP 声明成插件并不会自动轮询 contribution，也不会自动获得合并权限；是否作为 source、哪些工具可写、何时允许执行是三件独立的事。

## 发布与排空

插件代码、`mcp_servers.json` 或 `proactive_sources.json` 变化时，运行时会：

1. 构建候选拓扑；新连接完成握手和 `tools/list` 后才可进入候选快照。
2. 校验 server 名、包装后工具名和 source 引用冲突。
3. 原子发布完整快照；失败时保留最后一个可用版本。
4. 已开始的 turn、tick 和 feed poll 继续使用旧连接；最后一个旧快照租约释放后才关闭旧连接。

这意味着普通 server 更新采用短暂的蓝绿重叠。无法同时启动两个实例、争用固定端口或持有单实例锁的 server 应声明 `exclusive=True`：配置不变时 workspace 快照会复用原连接；需要换代时运行时会拒绝候选、保留旧代，并要求重启进程。

## Workspace 兼容入口

已有 `mcp_servers.json` 和 `proactive_sources.json` 无需迁移。它们与插件声明共享快照和连接控制面，但所有权不同：

- `mcp_add` / `mcp_remove` 只管理 workspace server，不能删除插件拥有的 server。
- workspace source key 仍保持 `mcp:<server>` 兼容。
- `mcp_add` 没有逐工具风险参数，新 server 默认全部为 `external-side-effect`；需要细分时可编辑配置中的 `default_risk` / `tool_risks`，或改用插件声明。
- 同一快照中 server 名或包装后工具名冲突会拒绝候选，而不是覆盖已有工具。

Workspace 配置示例：

```json
{
  "servers": {
    "github": {
      "command": ["github-mcp-server", "stdio"],
      "env": {"GITHUB_TOKEN": "..."},
      "default_risk": "external-side-effect",
      "tool_risks": {
        "list_pull_requests": "read-only",
        "create_pull_request": "write",
        "merge_pull_request": "external-side-effect"
      }
    }
  }
}
```

## 当前能力边界

- 支持 stdio MCP；当前 spec 不管理远程 HTTP/SSE transport。
- 热重载发现的是 server 启动配置、插件文件和 source 配置变化；远端 server 在连接存活期间自行改变 `tools/list` 不会主动触发重发现。
- 单个 server 的调用串行化；断连类失败会重连并重试一次，显式超时不会自动重试。可写调用仍不具备 exactly-once 保证：远端可能已执行但响应丢失，评论、创建 PR 等工具应支持幂等键或服务端去重。
- 候选验证能证明连接和 `tools/list` 可用，但不能证明某个写操作可回滚，也不能替代远端权限检查。
- source 的返回结构仍须遵守 proactive `alert`、`content`、`context` 约定。
