# 本地 Agent Feature Gate 审计（Cursor 3.33.23）

本文审计 Cursor 3.33.23 中与本地 Agent 相关的 Statsig feature gate，按功能分组，
标注每个 gate 影响的本地 Cursor 功能，并给出本地 BYOK 场景的开启建议。

审计对象是当前安装的 Cursor：

- `workbench.desktop.main.js`
- `workbench.glass.main.js`
- `extensions/cursor-agent-exec`
- `extensions/cursor-agent-host`
- `extensions/cursor-always-local`
- `extensions/cursor-local-agent-runtime`
- `extensions/cursor-retrieval`
- `extensions/cursor-mcp`

仓库内的注入点：

- 实时 bootstrap：`server/src/cursor/services/analytics.rs:195` 的
  `patch_statsig_gates`
- 持久化缓存：`server/src/local_app/model_cache.rs:184` 的
  `patch_statsig_bootstrap`，复用同一份注入函数
- 官方 bootstrap 转发：`patch_upstream` 同样会调用 `patch_statsig_gates`

> **实现状态（2026-12-07）**：3.4 中的 gate 已在
> `feat/local-agent-runtime-alignment` 分支落地（gate 对齐、后台工具生命周期、
> background marker 清理）。
> `local_agent_request_size_compaction` 按本文约定不从 bootstrap 注入，
> 并从 live bootstrap / 持久化缓存 / 官方 upstream 中移除，保持
> `undefined`，让客户端 background summarization 保持开启。
> 本文档与实现放在同一个分支，避免文档引用的实现状态与实际代码分叉。

## 结论

1. 本地 bootstrap 中缺失的 gate 会被 Statsig 判为 `false`，不会回退到
   Cursor 的编译默认值。因此，本地 Agent 需要的能力必须显式出现在
   `feature_gates` 中。
2. 基线分支 `feat/subagent-management` 目前只显式注入了 9 个 gate；
   `feat/local-agent-runtime-alignment` 已按 3.5 补齐。两个本地限流 kill switch
   `local_agent_rate_limit_handling_kill_switch` 和
   `local_agent_gateway_rate_limiter_kill_switch` 在基线中是缺失状态，
   等于 `false`，Cursor 自带的本地 gateway rate limiter 仍然会生效。
   它们属于功能缺口，但不是“服务端已实现但前端未开”的问题。
3. 一批 Cursor 编译默认为 `true`、且直接影响本地 Agent 的 gate 也缺失。
   其中只有 `agent_context_injection` 和 `long_running_jobs` 是“cursor-byok
   服务端已经实现了对应能力，但前端 gate 没开，导致服务端代码基本不可达”
   的真正 mismatch；`dedupe_mcp_servers` 是服务端会做重复 MCP 校验，客户端
   gate 关闭会触发校验失败；其余 gate（限流、批处理、请求压缩、Bidi 传输、
   Windows sandbox）都是纯客户端行为，不直接对应某个服务端功能。
4. Agent Host、Cloud Agent、Glass、Agent Store、Marketplace 相关 gate
   不应打开。它们会把请求、会话状态或 UI 引导到本地服务没有实现的官方后端。
5. `local_agent_event_subscriptions`、`local_agent_transcript_search_in_glass`
   和 `agent_conversation_search_tool` 在桌面本地模式下不生效或只在 Glass 中
   生效，不应为了“补默认值”而打开。
6. 不要把 P0/P1 全部理解成“后端已实现但前端没开”。P0/P1 是按“建议注入
   顺序”排的；真正需要先补 gate 才能解锁服务端代码的，是
   `agent_context_injection` 和 `long_running_jobs`。后者的
   `BackgroundShellAction` / `BackgroundSubagentAction` 也已在实现分支补齐。

### 建议注入集合（TL;DR）

- **P0，建议直接加入**：
  - 后端对应：`agent_context_injection`
  - 服务端校验：`dedupe_mcp_servers`
  - 纯客户端限流：`local_agent_rate_limit_handling_kill_switch`、
    `local_agent_gateway_rate_limiter_kill_switch`
  - 客户端压缩：`local_agent_request_size_compaction`
  - 客户端 IPC 优化：`agent_skills_batch_update`、`cursor_rules_batch_update`
- **P1，验证后加入**：
  - 后端对应但不完整：`long_running_jobs`
  - 客户端传输行为：`bidi_append_fix`
  - 纯客户端 Windows sandbox：`sandbox_force_disable_win32`
- **P2，按需加入**：`mcp_settings_overhaul`、`enable_local_3p_plugin_imports`、
  `enable_cc_plugin_import`、`user_message_timestamps`、
  `composer_reuse_editor_input`、`composer_sandbox_settings_visible`、
  `local_agent_event_subscriptions`（仅 Glass）
- **保持关闭**：所有 `cursor_agent_host*`、`agent_host_*`、`cloud_agent_*`、
  `glass_*`、`agent_store_*`、Marketplace、遥测和 sandbox 调优类 gate

## 1. Gate 的判定语义

Cursor 的 `ExperimentService` 有两套读取方式：

- `checkFeatureGate(name)`：返回 `boolean`。Statsig 已初始化且 bootstrap
  中没有该 gate 时返回 `false`。
- `checkFeatureGateIfEvaluated(name)`：只有 Statsig 认为该 gate 已被识别时
  才返回值，否则返回 `undefined`。`local_agent_request_size_compaction`
  用的是这个语义。

编译默认值来自 `experimentConfig.gen.js` 的 `Cse` 表，只在 Statsig 尚未初始化
或 gate 检查抛异常时作为兜底。一旦本地 bootstrap 带有 `has_updates: true`，
未列出的 gate 就不会再使用编译默认值。审计时共提取到：

- 1156 个客户端 gate
- 178 个编译默认为 `true` 的 gate
- `workbench.desktop.main.js` 351 个 `checkFeatureGate` 调用点、218 个去重 gate
- `workbench.glass.main.js` 421 个调用点、257 个去重 gate
- `cursor-agent-exec` 40 个调用点、37 个去重 gate
- `cursor-agent-host` 51 个调用点、28 个去重 gate
- `cursor-always-local` 24 个调用点、13 个去重 gate
- `cursor-retrieval` 10 个调用点、9 个去重 gate
- `cursor-mcp` 11 个调用点、10 个去重 gate

## 2. 当前已注入的 gate（保持）

| Gate | Cursor 编译默认 | 当前 bootstrap | 作用 |
| --- | --- | --- | --- |
| `nal_agent_retries` | `true` | `true` | 开启 Agent 请求重试。本地 provider 出现瞬时错误时由 Agent 客户端重试。 |
| `cursor_agent_host` | `false` | `false` | 关闭 Agent Host，让本地模式继续走旧的本地 Agent 运行时和本地 HTTP 服务。 |
| `nal_websocket_client` | `false` | `false` | 关闭 Agent WebSocket 传输，强制走本地服务实现的 `BidiAppend` / `RunSSE`。 |
| `meta_mcp_tool` | `false` | `true` | 把 MCP 工具以动态 namespace 目录注入，而不是把每个 MCP schema 全量塞进请求。 |
| `mcp_meta_tool_slim_descriptors` | `true` | `true` | MCP meta descriptor 只保留工具名和服务说明，减少请求体积。 |
| `mcp_input_schema_json` | 不在客户端表 | `true` | 旧版 MCP 输入 schema 传输兼容开关。3.33.23 的客户端 bundle 已不再引用它，保留 `true` 没有副作用。 |
| `agent_goal_continuation` | `true` | `true` | 允许 Goal 在空闲时继续调度 `GoalContinuationAction`。 |
| `enableGoalTools` | 不在客户端表 | `true` | 向本地 Agent 暴露 `CreateGoal` / `UpdateGoal`。这是本地 Agent feature-config 的 gate 名，不在 `experimentConfig.gen.js` 中。 |
| `subagent_support_interrupt` | `true` | `true` | 允许对运行中的 subagent 执行 interrupt/resume。本地 Agent 的 `Vsr` / `SubagentComposerService` 直接读取该 gate。 |

## 3. 建议新增的 gate

### 3.1 P0：建议优先加入（后端解锁 + 客户端默认值补齐）

| Gate | Cursor 默认 | 当前 | 建议 | 类型 | 影响的本地 Cursor 功能 | 证据 |
| --- | --- | --- | --- | --- | --- | --- |
| `local_agent_rate_limit_handling_kill_switch` | `false` | 缺失 | `true` | 纯客户端 | 关闭 Cursor 本地 Agent 的 rate-limit handling。BYOK 的额度由 provider 决定，Cursor 不应在本地再套一层限流或限流提示。 | `runLocalAgentInExtensionHost` 把它写入 `runOptions.disableLocalRateLimitHandling`；`LocalAgentClient.run` 用它决定是否禁用 gateway rate limit。 |
| `local_agent_gateway_rate_limiter_kill_switch` | `false` | 缺失 | `true` | 纯客户端 | 关闭按 `baseUrl` 建立的本地 gateway rate limiter。只关前一个开关时，这个 limiter 仍会生效。 | `LocalAgentClient` 的 `C7e` 只有在 `disableGatewayRateLimit` 为真时才不创建 limiter；客户端还支持 `CURSOR_LOCAL_AGENT_GATEWAY_RATE_LIMIT=off` 的 env 绕过。 |
| `local_agent_request_size_compaction` | `true` | 缺失 | `true`（或按压缩归属改为 `false`） | 客户端压缩；服务端另有压缩 | 控制客户端按请求体字符数触发的 background summarization，不是服务端 `run/compaction.rs` 的上下文压缩。当前缺失时 `checkFeatureGateIfEvaluated` 返回 `undefined`，`undefined === false` 为 `false`，所以客户端压缩已经开启。若希望上下文压缩只由服务端负责，应设为 `false` 并实测 16MB 请求体上限。 | `runOptions.disableLocalRequestSizeCompaction: checkFeatureGateIfEvaluated("local_agent_request_size_compaction") === false`；服务端压缩见 `server/src/run/compaction.rs` 和 `server/src/run/engine.rs:208`。 |
| `agent_context_injection` | `true` | 缺失 | `true` | **后端对应** | 允许把排队中的用户消息作为 steer 注入正在运行的本地 Agent，而不是等当前 turn 完全结束。也用于运行中 composer 的上下文注入。 | 工作台 `isSteeringAvailable`、`tryInjectContextIntoRunningComposer`；服务端 `server/src/cursor/conversation/runtime.rs:473` 处理 `InjectContextAction`，`server/src/cursor/conversation/output.rs:869` 有 `forward_injection`，`:930` 有 `pending_injections`，`server/src/cursor/compile/break_messages.rs:22` 处理 `RuntimeAction::Inject`。 |
| `agent_skills_batch_update` | `true` | 缺失 | `true` | 纯客户端 IPC 优化 | Skills 变化时走 `updateAgentSkillsInBatches` 批量更新，减少扩展宿主与工作台之间的 IPC 次数；失败时仍有单条更新兜底。服务端没有对应 gate 代码，缺 gate 只影响更新方式。 | `cursor-agent-exec` 的 `eF = "agent_skills_batch_update"` 分支。 |
| `cursor_rules_batch_update` | `true` | 缺失 | `true` | 纯客户端 IPC 优化 | Cursor Rules 变化时走 `updateCursorRulesInBatches`，减少大量规则文件下的 IPC 次数。服务端没有对应 gate 代码。 | `cursor-agent-exec` 的 `fle = "cursor_rules_batch_update"` 分支。 |
| `dedupe_mcp_servers` | `true` | 缺失 | `true` | 服务端校验 | 合并隐藏的重复 MCP server runtime，避免同一 server 在工具、prompt、resource 快照里出现多份。服务端不会自动去重；重复路由会直接报错。 | 工作台 `dedupe_mcp_servers_hidden_duplicate` 清理流程；服务端 `server/src/cursor/compile/context/mod.rs:438` 报 `duplicate MCP tool route`，`:562` 报 `duplicate MCP tool name after normalization`。 |

### 3.2 P1：验证后开启（后端不完整 / 传输 / 平台）

| Gate | Cursor 默认 | 当前 | 建议 | 类型 | 影响的本地 Cursor 功能 | 证据与风险 |
| --- | --- | --- | --- | --- | --- | --- |
| `long_running_jobs` | `true` | 缺失 | 验证后 `true` | **后端对应（不完整）** | 客户端维护被移到后台的 shell/subagent 的“进行中”状态、完成后的父 Agent 唤醒，以及刷新后的后台工作恢复。没有它时后台任务会被当成已经结束。普通 `block_until_ms` 后台 shell 走 Shell 工具自己的客户端路径，不依赖这个 gate。 | `Klh` 要求 `long_running_jobs` 且 `composer.isNAL === true`；本地 composer 默认 `isNAL: true`。服务端 `server/src/cursor/compile/run.rs:540` 处理 `BackgroundTaskCompletionAction`，`server/src/cursor/compile/insert_messages.rs:30` 把完成投影成系统通知，`server/src/api/cursor/bidi.rs:67` 识别后台完成；`server/src/cursor/conversation/runtime.rs` 处理 `BackgroundShellAction` / `BackgroundSubagentAction`。 |
| `bidi_append_fix` | `true` | 缺失 | 验证后 `true` | 客户端传输行为 | `BidiTransport` 对 `BidiAppend` 致命错误的处理。开启后 append 失败会走新的 fatal/abort 路径，而不是旧行为。服务端的 `BidiAppend` 支持始终存在，不受这个 gate 控制。 | `cursor-always-local` / `cursor-agent-host` 的 `ws = "bidi_append_fix"`。本地服务已经支持二进制和十六进制 `BidiAppend`，但开启前应验证长流和断线场景。 |
| `sandbox_force_disable_win32` | `true` | 缺失 | `true` | 纯客户端 | 在 Windows 上强制关闭 Cursor 的 sandbox，并隐藏 sandbox 设置。若本机没有可用的 sandbox helper，开启它可以避免 Agent 走不可用的 sandbox 路径。服务端没有桌面 sandbox 实现。 | 工作台 `composer_sandbox_settings_visible` 与 `sandbox_force_disable_win32` 的组合判断只在 `Xo.Windows` 分支读取该 gate，因此可以全局设为 `true`，非 Windows 平台不受影响。`cursor-agent-exec` 找不到 sandbox helper 时会降级。 |

### 3.3 P2：只在确认使用对应 UI/插件能力时开启

| Gate | Cursor 默认 | 当前 | 建议 | 影响的本地 Cursor 功能 |
| --- | --- | --- | --- | --- |
| `mcp_settings_overhaul` | `true` | 缺失 | 可选 `true` | 新版 MCP 设置 UI。只影响设置页，不改变本地 MCP 工具调用协议。 |
| `enable_local_3p_plugin_imports` | `true` | 缺失 | 可选 `true` | 本地解析第三方插件/市场仓库。使用本地插件导入时再开。 |
| `enable_cc_plugin_import` | `true` | 缺失 | 可选 `true` | 导入 Claude Code 插件、hooks、commands。使用 CC 插件时再开。 |
| `user_message_timestamps` | `true` | 缺失 | 可选 `true` | 用户消息时间戳。纯 UI。 |
| `composer_reuse_editor_input` | `true` | 缺失 | 可选 `true` | Composer 复用编辑器输入。纯 UI。 |
| `composer_sandbox_settings_visible` | `true` | 缺失 | 可选 `true` | 显示 sandbox 设置；Windows 上若同时开启 `sandbox_force_disable_win32` 会被隐藏。 |
| `local_agent_event_subscriptions` | `true` | 缺失 | 仅 Glass 可选 | Glass 的本地订阅 mailbox。桌面本地 Agent 不读取。 |

### 3.4 与 cursor-byok 服务端的对应关系

P0/P1 是按“建议注入顺序”排的，不等于“服务端已经实现、只差前端 gate”。
逐个对照如下：

| Gate | 服务端对应实现 | 缺 gate 时的实际后果 | 结论 |
| --- | --- | --- | --- |
| `agent_context_injection` | `server/src/cursor/conversation/runtime.rs:473` 的 `InjectContextAction`；`output.rs:869` 的 `forward_injection`；`output.rs:930` 的 `pending_injections`；`break_messages.rs:22` 的 `RuntimeAction::Inject` | 客户端不把排队消息提升为 steer；通常退化为当前 turn 结束后再发新 turn。服务端的注入、排队、抢占状态机闲置，`InjectContextAction` 路径基本不可达。`runtime.rs:419` 的 `UserMessageAction` 是 gate 关闭时的主要退化路径（新 turn；活动 Run 可接收时也会投递）。 | **真正的后端/前端 mismatch** |
| `long_running_jobs` | `server/src/cursor/compile/run.rs:540` 的 `BackgroundTaskCompletionAction`；`insert_messages.rs:30` 的后台完成投影；`api/cursor/bidi.rs:67` 的后台完成识别；`conversation/runtime.rs` 处理 `BackgroundShellAction` / `BackgroundSubagentAction`，`tools/runtime.rs` 的 `mark_backgrounded` / `drain_running_except_backgrounded` 把被显式移到后台的工具从 abort 集合移除 | 客户端不调度、不恢复、不派发后台 shell/subagent 完成；工作台 `Dlh` 返回空 `Zpl()`，`jwh` 把状态标记为 `done`，`_maybeDispatchBackgroundCompletions` 提前返回。服务端后台完成投影闲置。开启 gate 后，`BackgroundShellAction` / `BackgroundSubagentAction` 会标记被显式移到后台的工具，message interrupt / cancel / run replacement 不再 abort 它们。 | **服务端 action 处理已补齐；调度、状态和完成唤醒仍由客户端负责** |
| `dedupe_mcp_servers` | 没有自动去重；`compile/context/mod.rs:438` 和 `:562` 对重复 MCP 路由/工具名直接报错 | 重复 MCP server 可能触发 `duplicate MCP tool route` 或 `duplicate MCP tool name after normalization`，服务端不会合并。 | 服务端校验，不是后端功能不可达 |
| `local_agent_rate_limit_handling_kill_switch` / `local_agent_gateway_rate_limiter_kill_switch` | 没有直接对应实现；服务端 `run/model_cycle.rs:402` 只是把 429 当成可重试错误，`run/model_retry.rs` 做通用重试 | 客户端本地 limiter 仍然生效；服务端 429 重试不能替代客户端 limiter。客户端代码另有 `CURSOR_LOCAL_AGENT_GATEWAY_RATE_LIMIT=off` 的 env 绕过，只覆盖 gateway limiter。 | 纯客户端限流 |
| `local_agent_request_size_compaction` | 服务端有独立的 `run/compaction.rs` + `run/engine.rs:208` 自动压缩；这个 gate 控制的是客户端按请求体字符数触发的 background summarization | 当前缺失时 `undefined === false` 为 `false`，客户端压缩**已经开启**。服务端压缩不受这个 gate 控制，两层可能同时工作。 | 不是后端不可达，是压缩归属问题 |
| `agent_skills_batch_update` / `cursor_rules_batch_update` | 没有对应 gate 实现；扩展只是选择批量或单条推送 Skills/Rules | 回退到单条更新；功能不受影响，只是 IPC 次数和更新延迟增加。 | 纯客户端 IPC 优化 |
| `bidi_append_fix` | 服务端始终支持二进制/十六进制 `BidiAppend`；gate 控制客户端 append 失败时走 fatal/abort 还是旧行为 | 服务端 `BidiAppend` 不受影响；只是客户端传输行为变化。 | 客户端传输行为 |
| `sandbox_force_disable_win32` | 服务端没有桌面 sandbox；`server_config.rs` 的 CLI sandbox 开关不是同一层 | Windows 上可能仍走 sandbox 路径；服务端不受影响。 | 纯客户端 |

结论：如果目标是“解锁服务端已经写好的能力”，优先补
`agent_context_injection`；`long_running_jobs` 的服务端 action 处理也已在实现分支补齐，
但调度、进行中状态和完成唤醒仍由客户端负责。
`dedupe_mcp_servers` 是为了避免服务端重复校验报错；两个限流 gate 仍然值得补，
但它们是纯客户端限流；批处理 gate 是性能优化。`local_agent_request_size_compaction`
最终按 3.5 处理为“不注入 / 从上游移除”，保持 `undefined`，让客户端压缩保持开启，
与服务端自动压缩同时工作。

### 3.5 落地记录

实现分支：`feat/local-agent-runtime-alignment`。

| Gate | 实现值 | 说明 |
| --- | --- | --- |
| `agent_context_injection` | `true` | 解锁服务端已有的 `InjectContextAction` / `UserMessageAction` 注入与抢占路径。 |
| `long_running_jobs` | `true` | 客户端启用长时间工具的后台生命周期（移到后台、进行中状态、完成唤醒）。服务端处理 `BackgroundShellAction` / `BackgroundSubagentAction`：标记被显式移到后台的工具，在 message interrupt / cancel / run replacement 时不 abort；完成由 `BackgroundTaskCompletionAction` 投影为系统通知。普通 `block_until_ms` 后台 shell 走 Shell 工具自己的路径，不依赖这两个 action。 |
| `dedupe_mcp_servers` | `true` | 避免重复 MCP server 触发服务端的 `duplicate MCP tool route` / 工具名冲突校验。 |
| `local_agent_rate_limit_handling_kill_switch` | `true` | 关闭客户端 rate-limit handling。 |
| `local_agent_gateway_rate_limiter_kill_switch` | `true` | 关闭客户端按 `baseUrl` 建立的 gateway rate limiter。 |
| `local_agent_request_size_compaction` | 不注入 / 已移除 | 保持 `undefined`，使 `disableLocalRequestSizeCompaction` 为 `false`，客户端压缩保持开启，与服务端自动压缩同时工作。 |
| `agent_skills_batch_update` | `true` | 启用 Skills 批量更新；单条更新仍保留为回退。 |
| `cursor_rules_batch_update` | `true` | 启用 Cursor Rules 批量更新；单条更新仍保留为回退。 |
| `bidi_append_fix` | `true` | 启用新的 BidiAppend fatal/abort 处理。 |
| `sandbox_force_disable_win32` | `true` | 非 Windows 平台不会读取该分支；Windows 上关闭桌面 sandbox 路径。 |

测试覆盖：

- 标准数据：`none` / `djb2` / `sha256` 三种 Statsig hash 模式，已注入 gate 全部为 `true`，`cursor_agent_host` / `nal_websocket_client` 仍为 `false`，`local_agent_request_size_compaction` 不存在。
- 非标准数据：缺失 `feature_gates`、已存在冲突 gate、`feature_gates` 为数组或 `null`、Statsig config 为 `null`、压缩帧、损坏的持久化 JSON、损坏的 `feature_gates` 缓存；均不会让 model sync 失败，能保持或恢复安全状态；失败路径不会修改输入 config 的 `has_updates`/`time`。
- 持久化缓存：`djb2` 缓存中的旧值会被覆盖，未知的 `custom_gate` 会保留，`local_agent_request_size_compaction` 会被移除。
- `long_running_jobs` 后端（标准）：message interrupt、cancel drain、run replacement 都不会 abort 已被 `BackgroundShellAction` / `BackgroundSubagentAction` 显式标记的 shell/subagent；前台 shell 仍会正常 abort。
- `long_running_jobs` 后端（非标准）：未知 tool call id 不会误放行正在运行的 shell；后台 marker 可以先于 exec 到达；重复 marker 幂等；空 tool call id 不会标记，并向当前 Run 返回 protocol error。
- `long_running_jobs` marker 生命周期：background marker 按 exec id 记录；action 先于 exec 到达时通过 pending call id 消费；exec 完成或丢弃时只清理自己的 marker；重复 tool call id 的多个 exec 互不清除，也不会互相放行。
- 本地验证：`cargo test -p cursor-server` 全量通过（523 个单元测试 + 各集成测试套件，包括 `interrupt` 的 background action 集成测试）。

## 4. 保持关闭的 gate

### 4.1 Agent Host / 传输 / 远程

这些 gate 属于 Agent Host 或远程 Agent 拓扑。打开它们会让 Cursor 尝试启动
Agent Host 或把流量切到官方后端，绕过当前本地服务实现的旧本地 Agent 路径。

| Gate | 默认 | 保持 | 原因 |
| --- | --- | --- | --- |
| `cursor_agent_host` | `false` | `false` | 保持旧本地 Agent 运行时。 |
| `cursor_agent_host_move_exec` | `false` | 缺失 | Agent Host 的 move-exec 路径。 |
| `agent_host_local_loop` | `false` | 缺失 | Agent Host 的 local loop 拓扑。 |
| `agent_host_child_attach_replay_from_start` | `false` | 缺失 | Agent Host 子会话镜像重放。 |
| `agent_host_daemon_release_idle_root_stores_disabled` | `false` | 缺失 | Agent Host daemon 的 root store 释放策略。 |
| `agent_host_own_request_context` | `false` | 缺失 | Agent Host 自己生成 request context。 |
| `agent_host_daemon_heap_snapshot` | `false` | 缺失 | Agent Host daemon 堆快照。 |
| `agent_host_daemon_lifecycle` | `false` | 缺失 | Agent Host daemon 生命周期。 |
| `agent_host_daemon_ignore_scan_no_home_root` | `false` | 缺失 | Agent Host daemon 扫描行为。 |
| `cursor_agent_host_subagent_interactions` | `false` | 缺失 | Agent Host subagent 交互。 |
| `cursor_agent_host_native_cloud_subagent` | `false` | 缺失 | Agent Host 原生 cloud subagent。 |
| `agent_websocket_cold_pool_dial` | `false` | 缺失 | Agent WebSocket 冷池拨号。 |
| `http1_keepalive_disabled` | `false` | 缺失 | HTTP/1 keepalive 行为。 |
| `retry_interceptor_disabled` | `false` | 缺失 | 全局重试拦截器关闭开关。 |
| `retry_interceptor_enabled_for_streaming` | `true` | 缺失 | 该 gate 只影响官方 backend client 的 header injection，不进入本地 `runLocalAgent` 路径。 |
| `transport_shared_secure_context_disabled` | `false` | 缺失 | 传输层共享 secure context。 |
| `quic_udp_reachability_probe` | `false` | 缺失 | QUIC/UDP 探测。 |
| `large_proto_logging_enabled` | `false` | 缺失 | 大 proto 日志。 |
| `submitlogs_flush_throttle` | `true` | 缺失 | 日志 flush 节流。 |
| `skip_git_telemetry_computations` | `false` | 缺失 | Git telemetry。 |
| `defer_cursor_agent_exec_activation` | `false` | 缺失 | 延迟扩展宿主激活。 |
| `agent_host_import_file_checkpoints` | `false` | 缺失 | Agent Host 导入文件 checkpoint。 |
| `agent_host_import_lacking_pieces` | `false` | 缺失 | Agent Host 导入缺失片段。 |

### 4.2 Cloud / Glass / 分享 / Agent Store

| Gate | 默认 | 保持 | 原因 |
| --- | --- | --- | --- |
| `local_agent_transcript_search_in_glass` | `true` | 缺失 | 只在 Glass UI 中参与 transcript search；`Ytd` 在 `isLocalMode` 时直接返回 `false`。 |
| `agent_conversation_search_tool` | `true` | 缺失 | 本地模式同样被 `Ytd` 排除，不会暴露给本地 Agent。 |
| `custom_agents_enabled` | `true` | 缺失 | 这是 Cloud profile / Agent Store 的 “New Agent” UI，不是本地 `.cursor/agents` 子代理。 |
| `agent_store_local_user_mount` | `true` | 缺失 | Agent Store 本地用户挂载；本地服务没有对应存储协议。 |
| `agent_store_principal_local_mounts` | `false` | 缺失 | Agent Store principal 挂载。 |
| `agent_store_sync_client` | `false` | 缺失 | Agent Store 同步客户端。 |
| `agent_store_citation_index_tier` | `false` | 缺失 | Agent Store citation 索引。 |
| `agent_message_reactions` | `false` | 缺失 | 只对 Agent Host / Cloud host 的 message reactions 生效。 |
| `agent_video_signed_url_uploads` | `false` | 缺失 | Cloud 视频上传。 |
| `shared_chats` | `false` | 缺失 | 共享会话。 |
| `share_transcripts_include_plan` | `false` | 缺失 | 分享 transcript 时附带 plan。 |
| `project_followups_use_steering` | `false` | 缺失 | Cloud project follow-up 的 steering；本地 Agent 不使用 project 模式。 |
| `auto_background_foreground_tools_on_followup` | `false` | 缺失 | 代码在 `localMode` 下直接返回 `false`，打开也没有效果。 |
| `agent_queued_prompt_new_request_id` | `false` | 缺失 | 新 request id 的排队语义；当前本地服务按 generation UUID 管理，不需要额外打开。 |
| `composer_local_agent_pr_merged_check` | `false` | 缺失 | 依赖 GitHub PR 状态，不是本地 Agent 核心能力。 |
| `cloud_agent_*` | 多数 `false` | 缺失 | 全部是 Cloud Agent 能力，本地服务不实现。 |
| `glass_*` | 多数 `false` | 缺失 | Glass 专属 UI / 远程工作区能力。 |

### 4.3 MCP 管理 / 日志 / 市场

| Gate | 默认 | 保持 | 原因 |
| --- | --- | --- | --- |
| `mcp_always_expose_auth_tool` | `false` | 缺失 | 始终暴露虚拟 MCP auth 工具；本地 MCP 已有 auth 流程，不需要。 |
| `mcp_structured_logging` | `false` | 缺失 | 只影响结构化日志。 |
| `mcp_access_network_allowlist` | `false` | 缺失 | 团队网络 allowlist。 |
| `mcp_user_extension_stdio_unsandboxed_win32` | `false` | 缺失 | Windows 用户扩展 stdio 不走 sandbox，属于安全开关，不应默认打开。 |
| `mcp_fs_parallel_writes_disabled` | `false` | 缺失 | 关闭 MCP FS 并行写；保持 Cursor 默认行为即可。 |
| `mcp_plugin_apply_schema_variable_defaults` | `false` | 缺失 | 插件 schema 默认值行为。 |
| `mcp_share_state_across_worktrees` | `false` | 缺失 | 跨 worktree 共享 MCP 状态。 |
| `origin_mcp` | `false` | 缺失 | Origin MCP。 |
| `team_marketplace_mcps` | `true` | 缺失 | 团队 Marketplace MCP；需要官方团队服务。 |
| `marketplace_origin_distribution` | `true` | 缺失 | Marketplace 分发。 |
| `enable_marketplace_plugin_logging` | `true` | 缺失 | Marketplace 插件日志。 |
| `mcp_profile_scoped_global_disabled_state` | `true` | 缺失 | MCP 设置状态；可选 UI 行为。 |
| `proper_well_known_for_mcp_scopes` | `true` | 缺失 | MCP OAuth scope 行为；本地 OAuth 不需要。 |
| `private_inference_mcp_servers` | `true` | 缺失 | Private Inference 的 MCP server。 |
| `plugin_aware_mcp_edit_modal` | `true` | 缺失 | MCP 编辑弹窗 UI。 |

### 4.4 索引 / 规则 / Skills

| Gate | 默认 | 保持 | 原因 |
| --- | --- | --- | --- |
| `instant_grep_indexing` | `false` | 缺失 | 依赖 Cursor 的索引式 grep；本地 Grep 走 ripgrep/服务端搜索。 |
| `instant_grep_user_search` | `false` | 缺失 | 同上，只对 UI 搜索生效。 |
| `agent_replace_graymatter` | `false` | 缺失 | 用 frontmatter 解析替换 graymatter；与本地上下文投影无关。 |
| `rules_discovery_respect_cursorignore` | `false` | 缺失 | 规则发现是否遵守 `.cursorignore`；Cursor 默认关闭，保持现状。 |
| `skills_watch_path_rebase_disabled` | `false` | 缺失 | Skills 文件监听路径 rebase 行为。 |
| `skill_catalog_ide_cache` | `false` | 缺失 | Skills 目录的 IDE 缓存。 |
| `cursor_skill_enabled` | `false` | 缺失 | Cursor 内置 Skills 的额外开关；本地 Skills 通过请求上下文注入。 |
| `skills_cli_install` | `false` | 缺失 | Skills CLI 安装 UI。 |
| `publish_user_skills` | `true` | 缺失 | 发布 Skills 到官方账户/团队。 |
| `private_skills_user_store` | `false` | 缺失 | 用户 Skills 私有存储。 |

### 4.5 Sandbox / 本地执行调优

| Gate | 默认 | 保持 | 原因 |
| --- | --- | --- | --- |
| `sandbox_read_control_portal` | `false` | 缺失 | Sandbox 读控制面板。 |
| `sandbox_linux_mount_budget` | `false` | 缺失 | Linux sandbox mount 预算。 |
| `local_exec_sandbox_git_patterns_scoped` | `false` | 缺失 | sandbox git pattern 作用域。 |
| `local_exec_ignore_scan_no_home_root` | `false` | 缺失 | 本地扫描忽略 home root。 |
| `local_exec_ignore_scan_roots_only` | `false` | 缺失 | 本地扫描只忽略 roots。 |
| `local_exec_ripwalk_network_fs_threads` | `false` | 缺失 | 网络文件系统 ripwalk 线程。 |
| `local_exec_encoding_slices` | `false` | 缺失 | 本地执行编码切片。 |
| `ripgrep_invocation_monitor` | `false` | 缺失 | ripgrep 调用监控。 |
| `windows_shell_tool_powershell_prestart_disabled` | `false` | 缺失 | Windows PowerShell 预启动。 |
| `windows_shell_tool_powershell_warm_spare_disabled` | `false` | 缺失 | Windows PowerShell warm spare。 |
| `agent_host_windows_hook_powershell_prestart_disabled` | `false` | 缺失 | Agent Host Windows hook 预启动。 |

### 4.6 UI / Review / 无效 gate

| Gate | 默认 | 保持 | 原因 |
| --- | --- | --- | --- |
| `use_byok_allowlist` | `true` | 缺失 | 3.33.23 客户端 bundle 没有字面引用，应该是服务端侧策略；不要为它单独改本地 bootstrap。 |
| `use_model_parameters` | `true` | 缺失 | 工作台 `availableModelsRequest` 已硬编码 `useModelParameters: !0`，本地 bootstrap 值不影响请求。 |
| `use_react_model_picker` | `true` | 缺失 | 同上，工作台已硬编码 `useReactModelPicker: !0`。 |
| `auto_open_review_during_plan_build` | `false` | 缺失 | Review UI。 |
| `agent_review_fake_dev` | `false` | 缺失 | 开发用 Review 假数据。 |
| `review_changes_fast_multi_diff` | `false` | 缺失 | Review 多 diff 性能。 |
| `composer_retry_resume_host_blob_reads_disabled` | `false` | 缺失 | Agent Host 重试时的 blob 读取。 |
| `composer_superseded_replay_header_scan_disabled` | `false` | 缺失 | 已被取代的 replay header 扫描。 |
| `composer_defer_submit_transcript_render` | `false` | 缺失 | Composer 提交后的 transcript 渲染。 |
| `composer_parallel_stream_setup` | `false` | 缺失 | Composer 并行流建立。 |
| `composer_submit_prediction_shadow` | `false` | 缺失 | 提交预测 shadow。 |
| `retry_hydration_optimization` | `false` | 缺失 | 重试时的 hydration 优化。 |
| `hooks_estimated_cost` | `false` | 缺失 | Hooks 预估成本 UI。 |
| `skip_hooks_ready_wait_without_hooks` | `false` | 缺失 | 没有 hooks 时跳过等待。 |
| `customize_hooks_execution_log_detail` | `true` | 缺失 | Hooks 执行日志详情。 |
| `local_request_tracing` / `local_request_trace_dd_slogs` | `false` | 缺失 | 调试 tracing。 |
| `search_telemetry` / `analytics_output_channel` / `client_numeric_metrics` | `false` | 缺失 | 遥测。 |

## 5. 本地 Agent 的 feature-config gate

`cursor-agent-exec` / `cursor-local-agent-runtime` 里还有一份
`featureFlags` schema（`H9e`），它把 68 个配置字段映射到 gate 名。它们与
`checkFeatureGate` 不是同一层：

- 其中一部分是客户端 Statsig gate，例如 `long_running_jobs`、
  `user_message_timestamps`、`shell_subagent`、`browser_subagent_gating`。
- 另一部分不在 `experimentConfig.gen.js` 中，例如 `read_tool_negative_offset`、
  `empty_response_retry`、`mcp_tool_search_descriptions`、
  `subagent_task_depth_limit`、`agent_execute_tool_deferred`。这些值来自
  Agent 的 feature-config / prompt metadata，而不是本地 Statsig bootstrap。
- `enableGoalTools` 属于后者，但已经在当前 patch 集合中显式打开；本地 Goal
  工具循环依赖它。

和本地 Agent 相关、值得继续观察的配置字段：

| 配置字段 | gate | 影响 |
| --- | --- | --- |
| `longRunningJobs` | `long_running_jobs` | 后台 shell / subagent。 |
| `userMessageTimestamps` | `user_message_timestamps` | 消息时间戳 UI。 |
| `enableShellSubagent` | `shell_subagent` | Shell 子代理。 |
| `enableBrowserSubagentGating` | `browser_subagent_gating` | Browser 子代理的额外 gating。 |
| `enableSubagentTaskDepthLimit` | `subagent_task_depth_limit` | Subagent 嵌套深度限制。 |
| `updateCurrentStepOnAllSubagents` | `update_current_step_on_all_subagents` | Subagent 步骤进度更新。 |
| `mcpToolSearchDescriptions` | `mcp_tool_search_descriptions` | MCP 工具搜索描述。 |
| `mcpSymbolicToolCalls` | `mcp_symbolic_tool_calls` | MCP 符号化工具调用。 |
| `mcpSteerReleaseReadOnlyTools` | `mcp_steer_release_read_only_tools` | Steer 时释放只读 MCP 工具。 |
| `enableReadToolNegativeOffset` | `read_tool_negative_offset` | Read 工具负 offset。本地服务未验证前不要强行打开。 |
| `agentEditFindInclWhitespace` | `agent_edit_find_incl_whitespace` | Edit 匹配包含空白。 |
| `compactToolResultRecord` | `agent_compact_tool_result_record` | 压缩工具结果记录。 |
| `readBoundedDecodeDisabled` | `agent_read_bounded_decode_disabled` | 关闭有界读取解码。 |
| `writeUnreadChangeGuardDisabled` | `agent_write_unread_change_guard_disabled` | 关闭未读变更保护。 |
| `deferExecuteTool` | `agent_execute_tool_deferred` | 延迟执行工具。 |
| `nalLoopDetection` | `nal_loop_detection` | 单消息循环检测。 |
| `promptPrefixObservation` | `agent_prompt_prefix_observation` | Prompt 前缀观测。 |
| `webFetchSpilledMarkdownTrimDisabled` | `agent_web_fetch_spilled_markdown_trim_disabled` | WebFetch 溢出 Markdown 的裁剪。 |
| `stripCredentialedUrls` | `web_fetch_strip_credentialed_urls` | WebFetch 去掉带凭据 URL。 |
| `protectLoopSkillDescription` | `skill_catalog_protect_loop` | Loop Skill 描述保护。 |
| `promptContextUsageTree` | `prompt_context_usage_tree` | Prompt context 用量树。 |
| `askQuestionPromptMarkdown` | `ask_question_prompt_markdown` | AskQuestion 的 Markdown 提示。 |
| `newConversationalSummary` | `new_conversational_summary` | 新版对话摘要。 |
| `enableReadonlyShell` | `readonly_shell` | 只读 Shell。 |
| `dropCustomPromptContext` | `drop_custom_prompt_context` | 丢弃自定义 prompt context。 |

结论：不要因为看到了 `{gate:"..."}` 就批量写入 bootstrap。只有同时满足
“客户端有 `checkFeatureGate` 调用点”或“本地服务明确实现了该能力”时，
才把它加入注入列表。

## 6. 建议的代码落点

实现分支 `feat/local-agent-runtime-alignment` 已按本文落地；代码落点：

- `server/src/cursor/services/analytics.rs`
  - 增加 gate 常量
  - 在 `patch_statsig_gates` 中注入/移除 gate
- `server/src/local_app/model_cache.rs`
  - 不需要新的注入逻辑；它复用 `patch_statsig_gates`
  - 更新 `disables_agent_host_in_persisted_statsig_cache` 等测试断言
- `server/src/cursor/conversation/runtime.rs`
  - 处理 `BackgroundShellAction` / `BackgroundSubagentAction`
  - `CancelAction` 改用 `drain_running_except_backgrounded`
- `server/src/cursor/tools/runtime.rs`
  - `backgrounded` 按 exec id 记录；`pending_backgrounded` 只保存动作先于 exec 到达的 call id
  - `mark_backgrounded` / `drain_running_except_backgrounded`
  - interrupt / run replacement 按 exec id 跳过已标记工具
  - exec 完成或丢弃时只清理自己的 marker
- `server/tests/interrupt.rs`
  - 后台 shell/subagent 跨 cancel 的集成测试
- `server/src/cursor/services/analytics.rs`、`server/src/local_app/model_cache.rs`、
  `server/src/cursor/tools/runtime.rs` 的单元测试
  - 标准/非标准 gate、缓存与 marker 生命周期断言

落地常量集合，按“解锁服务端能力 / 纯客户端”分组：

```rust
// 解锁 cursor-byok 服务端已经实现的注入能力
const AGENT_CONTEXT_INJECTION_GATE: &str = "agent_context_injection";

// 后端已实现 BackgroundTaskCompletion 投影，并处理 BackgroundShell/Subagent actions
const LONG_RUNNING_JOBS_GATE: &str = "long_running_jobs";

// 避免重复 MCP 路由触发服务端校验失败
const DEDUPE_MCP_SERVERS_GATE: &str = "dedupe_mcp_servers";

// 纯客户端限流
const LOCAL_RATE_LIMIT_HANDLING_GATE: &str = "local_agent_rate_limit_handling_kill_switch";
const LOCAL_GATEWAY_RATE_LIMITER_GATE: &str = "local_agent_gateway_rate_limiter_kill_switch";

// 纯客户端 IPC 优化
const AGENT_SKILLS_BATCH_UPDATE_GATE: &str = "agent_skills_batch_update";
const CURSOR_RULES_BATCH_UPDATE_GATE: &str = "cursor_rules_batch_update";

// 保持 undefined：客户端压缩保持开启，服务端也自动压缩
const LOCAL_REQUEST_SIZE_COMPACTION_GATE: &str = "local_agent_request_size_compaction";
```

P1 的 `long_running_jobs` 已在实现分支置为 `true`。客户端负责把前台工具移到后台、
维护进行中状态并在完成时唤醒父 Agent；服务端只补 `BackgroundShellAction` /
`BackgroundSubagentAction` 的标记与 abort 豁免，以及 `BackgroundTaskCompletionAction`
的系统通知投影。普通 `block_until_ms` 后台 shell 不经过这两个 action。
`bidi_append_fix` 是客户端传输行为；`sandbox_force_disable_win32` 只在
Windows 分支生效，二者也已在实现分支置为 `true`。

`local_agent_request_size_compaction` 不要和 `agent_context_injection` 一起
当作“解锁后端”。它控制客户端 background summarization；如果希望客户端不再
提前压缩、完全交给服务端 `run/compaction.rs`，应设为 `false` 并实测 16MB
请求体上限。当前实现选择保持 `undefined`（不注入并从上游移除），因此客户端
压缩保持开启，与服务端自动压缩同时工作。

## 7. 审计边界

- 本文只审计“客户端会读取的 Statsig gate”和“本地 Agent 的 feature-config
  gate”。Cloud Agent、团队管理、计费、遥测相关 gate 没有逐条展开。
- P0/P1 是“建议注入顺序”，不是“服务端已实现但前端未打开”的清单。
  真正的后端/前端 mismatch 只有 `agent_context_injection` 和
  `long_running_jobs`；`dedupe_mcp_servers` 是服务端重复校验；其余 P0/P1
  是纯客户端限流、压缩、批处理或传输行为。详见 3.4。
- `workbench.desktop.main.js` 和 `workbench.glass.main.js` 是压缩后的 bundle，
  调用点通过 `checkFeatureGate` / `checkFeatureGateIfEvaluated` 提取；少部分
  gate 通过常量间接传入，已通过常量定义反解。
- 3.33.23 中 `mcp_input_schema_json`、`enableGoalTools` 等名字不在客户端
  `experimentConfig.gen.js` 中，但当前项目仍然注入；它们属于旧版/服务端
  gate 名，保留是为了兼容，不代表 3.33.23 的客户端一定会读取。
- 本地 Agent 的 `featureFlags` 有一部分来自 Agent 的 prompt/model metadata，
  不是 Statsig bootstrap。只改 Statsig 不能保证所有 feature-config 字段都
  变成 `true`。
