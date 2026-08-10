# 插件代际热重载

插件源码变化后，运行中的进程会在约 1 秒内扫描到变化，先构建并验证一个新代，再原子发布。已经开始的被动 turn 或主动 tick 继续使用旧代，下一次执行边界才会看到新代；候选加载失败时继续使用最后一个可用版本。

这里的“主动链路热重载”特指**一个 proactive tick 内可调用的插件工具、MCP 工具、Tool Hook、source 路由和直接触发的插件 EventBus handler**按快照切换。稳定的主动调度器本身不会重建。

## 运行模型

```text
plugins/ 文件变化
  → watcher 计算目录 revision
  → 用独立 __gN 模块命名空间加载候选代
  → initialize + 收集贡献 + 编译完整候选快照
  → 成功：原子发布快照，后续 turn/tick 使用新代
  → 失败：丢弃候选，当前快照不变
  → 旧快照租约归零：terminate + defer 清理 + 取消代际任务
```

watcher 只串行执行一次 reconcile，不会并发发布多个候选。扫描或协调过程出现临时异常时，后台 watcher 不退出，也不会撤掉当前代；下一轮扫描会重试。

revision 覆盖插件目录中的 Python、manifest、资源和 `plugin_config.json` 等文件。`.kv.json`、字节码以及 `.git`、`__pycache__`、`.pytest_cache`、`.mypy_cache` 不参与 revision，避免运行时数据写入造成重载循环。

## 一致性边界

| 插件贡献 | 被动 turn | 主动 tick | 当前语义 |
|---|---:|---:|---|
| `@tool` 工具 | 是 | 是 | 整个 turn/tick 使用同一份工具目录 |
| `@on_tool_pre` Tool Hook | 是 | 是 | 同一边界内不会混用两个版本 |
| MCP 普通工具 | 是 | 是 | 仍是普通 Tool，继承搜索、风险元数据和 Hook |
| MCP proactive source | 否 | 是 | `get/poll/ack` 绑定同代连接，feed poll 也持有快照租约 |
| 7 类 PhaseModule | 是 | 不适用 | 被动 Phase 在每个 turn 开始时取快照 |
| 装饰器或 `context.event_bus.on()` 注册的 handler | 是 | 是 | 边界内的直接 `emit/observe/fanout` 使用绑定快照 |
| `initialize()` 创建的代际资源 | 是 | 是 | 使用 `context.create_task/defer` 登记后，旧代排空再清理 |
| `proactive_modules()` | 否 | 否 | 快照可收集该字段，但 proactive v2 尚未消费这条扩展链 |

### 被动 turn

租约从收到一条入站消息并进入处理开始，覆盖 BeforeTurn、Reasoner 工具循环和所有后续 Phase，直到该 turn 完全结束。即使中途发布新快照，本轮的 PhaseModule、工具、Tool Hook 和直接 EventBus handler 仍全部来自旧快照。

### 主动 tick

租约覆盖一次 `_tick()` 的 Gate → Fetch → Judge → Resolve → Deliver。快照变化时重建该 tick 使用的插件工具、MCP 工具、Hook 和 source 视图；稳定的调度循环、状态库、传感器和 provider 保持不变。独立的 feed poll 同样持有快照租约。

因此，“主动链路也完全热重载”在本阶段的准确含义是：**对插件与 MCP 执行面而言，一个 tick 是一致且可切代的；对主动调度基础设施而言，并不是重建整个 loop。**

### 旧代排空

发布新快照不会立刻 `terminate()` 旧插件。只要仍有旧 turn/tick 持有租约，旧代实例、模块和通过 `context.create_task()` 登记的资源就保持有效。最后一个租约释放后，系统才清理不再被其他快照引用的旧代。

## 改造前后示例

### 修改工具实现

假设 `weather` 插件的 `@tool(name="weather")` 从 v1 改成 v2：

- 改造前：工具和 Hook 在 bootstrap 时注入，修改文件后进程仍调用 v1，必须重启。
- 改造后：正在执行的 turn 若已经调用过 v1，后续工具步骤仍使用 v1；候选 v2 发布后，新进入的 turn 使用 v2。

### 主动 tick 中途发生修改

- tick A 以 v1 开始，在 Fetch 之后检测到并发布 v2。
- tick A 后续 Judge、Resolve、Deliver 仍绑定 v1，不会在一条主动消息里混用 v1/v2 Hook 或工具。
- tick B 开始时取得 v2，并重建该代对应的插件工具和 Hook 视图。

### 候选代码不可导入

- 保存了语法错误或产生工具名冲突的 v2。
- 候选加载/编译被拒绝，v1 继续服务；正在运行和新进入的 turn/tick 都不会看到半成品 v2。
- 再次保存可用代码形成新 revision 后，watcher 会重新尝试。

## 仍需重启或不保证代际一致的部分

以下内容不在本阶段热重载契约内：

- MCP server 在存活连接期间自行改变的 `tools/list`；只有插件或 workspace 拓扑 revision 变化才会候选重连和重发现；
- 声明了 `exclusive=True`、不能蓝绿并存的单实例 MCP server；其换代会保留旧版并要求重启；
- scheduler job、已派生的后台作业，以及 EventBus `enqueue()` 队列事件的“入队时版本”绑定；队列事件不承诺保留入队方的插件代；
- channel 连接、Telegram bot command 注册、dashboard 子应用与静态资源；
- Memory Engine、managed/exclusive service，以及其他在 bootstrap 中选择并长期持有的服务；
- `spawn`/subagent 已在 bootstrap 注入的 Tool Hook；被动主 turn 和 proactive tick 会更新，但已构造的 spawn 执行器不会随快照刷新；
- Python 依赖安装、原生扩展、环境变量、启动参数和 CPython 进程级全局状态。

新增、删除或改变上述拓扑时应重启进程。EventBus 队列需要严格的入队代际语义时，应等待后续为事件附加显式 snapshot lease，而不是依赖当前行为。

MCP 的声明方式、GitHub 可写工具风险分级、source 与普通工具的区别见 [MCP 插件与热重载](./mcp-plugins.md)。

## 插件作者约束

- 每个新代都会创建新的插件实例；普通内存字段不会从旧实例迁移。需要跨代保留的数据应写入 KV 或其他持久化存储。
- 长生命周期协程应通过 `self.context.create_task(...)` 创建；其他资源通过 `self.context.defer(name, cleanup)` 登记。这样旧代排空时才能统一清理。
- `initialize()` 中直接写文件、发网络请求、启动外部进程或直接修改共享服务属于插件自己的副作用，候选失败时框架无法自动回滚。应把可回收资源登记到 scope，并让初始化可重复执行。
- `terminate()` 需要可重复、可容错；框架会在代际不再被任何快照引用后调用它。
- 不应依赖旧模块仍存在于 `sys.modules`。框架会移除代际命名空间，但 Python 或原生库中的外部引用和进程级状态不保证可卸载。

## 本阶段达标条件

- 候选只有在完整加载和快照编译成功后才发布；失败保留最后可用代。
- 一个被动 turn 内不混代，下一个 turn 可见新代。
- 一个主动 tick 内不混代，下一个 tick 可见新代。
- MCP 候选先完成连接和 `tools/list`，再随快照发布；旧 turn、tick、feed poll 排空后才关闭旧连接。
- 旧代在最后一个租约释放前不清理，释放后执行代际 cleanup。
- watcher 能发现源、资源和配置变化，临时扫描失败后继续工作，并可在 shutdown 时无残留停止。
