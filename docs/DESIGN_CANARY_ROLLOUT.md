# LLM Gateway 灰度发布（渐进式交付）设计方案（定稿 · Route B 已落地验证）

> **状态**：**已按 Route B 定稿并完成工程实现、全量 PG+Redis `-race` 测试与 Chromium E2E 实测**  
> **核心原则**：**零重构 Kernel** —— Pipeline 编排与安全基线完全由主控掌握，流量切分下沉给可独立插拔的 Component（支持标准 ZIP Worker），轻量级控制面控制器消费 v1.4 聚合指标驱动步进、暂停、恢复与自动回滚，通用控制台复用 v1.5 自描述 7 类 Widget。

---

## 1. 职责边界与整体架构

```text
┌──────────────────────────────────────────────────────────────────────┐
│ 控制面：Rollout Controller (internal/rollout + internal/admin + Web) │
│  - 发布单状态机 (Draft / Running / Paused / Completed / RolledBack) │
│  - 步进定时推进、最小样本卡点、人工审批卡点、指标窗口分析与自动回滚  │
│  - 通过 SnapshotManager.Reload() 增量下发权重与状态 (0 Worker 重启)│
└───────────────────────────────┬──────────────────────────────────────┘
                                │ 标准配置契约 (canary_percent, rollout_id, ...)
                                ▼
┌──────────────────────────────────────────────────────────────────────┐
│ 数据面：流量侧灰度 Component（如 canary_router_worker / 用户自定义）  │
│  - 排除名单 → 白名单 → 受信 Header → 会话粘性单调一致性哈希百分比切流 │
│  - H02 轻量改写 LogicalModel 或 H03 指定目标 Channel                 │
│  - H06 / H10 上报 stable vs canary 分桶指标 (延迟/错误/Token/成本)   │
└───────────────────────────────┬──────────────────────────────────────┘
                                │ 受控 HookPatch (不触碰凭证 / URL / 安全链)
                                ▼
┌──────────────────────────────────────────────────────────────────────┐
│ 主控：Kernel + IPC Adapter（冻结核心不变量）                         │
│  - 强制保留 Pipeline 顺序、mandatory_guard 门禁、租户/模型鉴权       │
│  - 仅通过 Adapter + ModelCatalog 受信反查完成安全路由绑定            │
└──────────────────────────────────────────────────────────────────────┘
```

### 明确的非目标（职责边界）
- **Pipeline 级流量切分与同一 Pipeline 内组件双版本百分比灰度**不属于 Component 职责：Pipeline 必须在进入 `H01` 前由 Kernel 固定，以防流量侧组件绕过强制安全组件或切换鉴权链。
- 本方案聚焦**模型级灰度**（`source_model → canary_model`）与**渠道级灰度**（同模型不同 `channel`），用户可完全替换或自研 ZIP 灰度组件。

---

## 2. 零重构 Kernel 的 SDK 与 IPC Adapter 小增强

现有 Kernel 已具备所需底层能力，只需在 `pkg/componentsdk` 与 `internal/worker/adapter.go` 透传三处接口：

| 增强点 | 改动位置 | 具体机制与安全不变量 |
| --- | --- | --- |
| **1. 用户组透传 (`GroupIDs`)** | [protocol.go](file:///Users/lelin/antigravity/llm-gateway/pkg/componentsdk/protocol.go#L303-L311)<br>[adapter.go](file:///Users/lelin/antigravity/llm-gateway/internal/worker/adapter.go#L618-L628) | `toSDKIdentity` 将 `core.Identity.GroupIDs` 拷贝至 `sdk.Identity.GroupIDs`，使 ZIP Worker 原生支持“按用户组灰度 / VIP 组排除”。 |
| **2. 轻量改写模型 (`SetLogicalModel`)** | `pkg/componentsdk` (`HookContext` + `HookPatch`)<br>[adapter.go](file:///Users/lelin/antigravity/llm-gateway/internal/worker/adapter.go#L472-L476) | 允许 Worker 在 `H02` 仅声明 `WithFields(FieldLogicalModel, FieldRequestHeaders)` 调用 `ctx.SetLogicalModel(model)`，IPC 线上零请求体传输；`adapter.go` 写回时触发 `RequestContext` 修订号自增与 `mandatory_guard` / 租户模型重校验。*(可选在 `RequestContext` 补充 8 行原位只改 `Model` 的无克隆快路径)*。 |
| **3. `H03` 按 `Channel` 安全反查路由** | [adapter.go](file:///Users/lelin/antigravity/llm-gateway/internal/worker/adapter.go#L499-L509) | Worker 在 `H03` 通过 `SetTarget` 指定 `Channel`（或 `Model + Channel`）时，Master 从受信 `actx.ModelCatalog()` 反查对应 `EndpointURL`、`CredentialRef`、`AuthHeader` 并注入；未在目录注册或无权限的渠道直接 fail-closed 拒绝，零 SSRF 与凭证泄漏风险。 |

---

## 3. 标准化灰度组件契约与默认 ZIP Worker (`canary_router_worker`)

任何第三方或内置灰度组件只要遵守以下**配置与指标契约**，即可无缝接入控制面发布控制器（`examples/components/canary_router_worker` 将作为 v2 协议标准 ZIP 参考实现，覆盖现有内置 [traffic_canary.go](file:///Users/lelin/antigravity/llm-gateway/internal/components/traffic_canary.go)）：

### 3.1 流量决策优先级（由高到低）
1. **排除规则（Pinned Stable）**：`exclude_tenants`、`exclude_groups`、`exclude_keys` 命中时强制锁定 `stable`（保护高 SLA 核心客户）。
2. **精准白名单（Pinned Canary）**：`canary_tenants`、`canary_groups`、`canary_subjects`、`canary_keys` 命中时 100% 切入 `canary`。
3. **受信 Header 路由**：可选匹配指定 Header（如 `X-Canary`），仅允许白名单角色或内部签发头触发，严禁未授权外部请求自行切流。
4. **单调一致性哈希 + 会话粘性百分比分流**（`0.0 ~ 100.0`）：
   - **粘性键优先级**：`x-session-id` Header →（可选请求体 `user` / `prompt_cache_key`）→ `Identity.SubjectID` → `RequestID`；
   - **单调放量算法**：使用 FNV/XXHash 将粘性键映射至 `[0, 10000)` 桶位，`bucket < int(canary_percent * 100)` 进入 `canary`，确保从 `5%` 放量到 `20%` 时已命中灰度的会话持续留在灰度，避免多轮对话上下文撕裂或 Prompt Cache 失效。

### 3.2 双路由模式与最小字段声明
- `mode: "model"`：注册 `H02OnRequestReadyWith`（`WithFields(FieldLogicalModel, FieldRequestHeaders)`），命中后调用 `ctx.SetLogicalModel(canary_model)`。
- `mode: "channel"`：注册 `H03BeforeUpstreamAttemptWith`（`WithFields(FieldLogicalModel, FieldTarget, FieldRequestHeaders)`），命中后调用 `ctx.SetTarget(...)` 指定 `canary_channel`。
- 通过 `ctx.SetRequestState` 记录本请求的 `(rollout_id, cohort=stable|canary)` 供后续 Hook 读取。

### 3.3 控制面驱动的标准配置契约（`config.schema.json`）
| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `rollout_id` | `string` | 当前关联发布单 ID |
| `mode` | `"model" \| "channel"` | 灰度切流维度 |
| `source_model` / `canary_model` | `string` | 基线模型与灰度模型 |
| `stable_channel` / `canary_channel` | `string` | 基线渠道与灰度渠道 |
| `canary_percent` | `number (0~100)` | 当前生效百分比（由 Rollout Controller 推进或人工覆盖） |
| `paused` | `boolean` | 控制面暂停标记 |
| `sticky_header` | `string` | 会话粘性 Header（默认 `x-session-id`） |
| `exclude_*` / `canary_*` | `string[]` | 黑白名单维度（tenants / groups / subjects / keys） |

### 3.4 分桶可观测契约（`H06` / `H10`）
组件在 `OnUpstreamAttemptEndWith` / `OnRequestCompleteWith` 上报结构化指标（支持 `stable` 与 `canary` 对照）：
- `gateway_canary_requests_total{rollout_id, cohort, outcome}`
- `gateway_canary_latency_ms`（及 `TTFT` 分桶直方图）
- `gateway_canary_tokens_total{rollout_id, cohort, kind=prompt|completion}`

---

## 4. 控制面灰度发布控制器（Rollout Controller）

### 4.1 生命周期状态机

```text
Draft ─► Running (Step i) ◄──► Paused ─► Completed (100%)
              │                   │
              └─────► RollingBack ┴──► RolledBack (0%)
```

- **Pause（暂停）**：冻结推进定时器与自动步骤切换，保持当前 `canary_percent` 不变；不中断在途请求，仍继续健康检查并在严重故障时允许触发回滚。
- **Resume（恢复）**：从暂停点恢复当前步的浸泡计时与健康评估。
- **Promote（手动推进/全量）**：跳出当前等待直接进入下一阶梯，或一键推至 `100%` 并结单。
- **Rollback（手动/自动回滚）**：立即将实例 `canary_percent` 设为 `0` 并通过 `SnapshotManager.Reload()` 下发全网（v1.3 增量编译下耗时约 `20~40ms`、**0 Worker 重启**），记录原因并写入审计日志。

### 4.2 自动灰度节奏与健康护栏（Progressive Pacing & Guardrails）
- **阶梯计划（`steps`）**：如 `[{percent: 1, soak: "5m", min_samples: 50}, {percent: 5, soak: "10m", min_samples: 200}, {percent: 20, soak: "15m", manual_gate: true}, {percent: 50, soak: "10m"}, {percent: 100}]`。
- **最小样本门禁**：避免低流量时段因 `0` 错误直接误跳至下一阶段。
- **滑动窗口对比评估（`canary` vs `stable`）**：
  - **基础设施错误率**：HTTP `5xx` / 上游超时 / 熔断 Fallback 率超出绝对阈值或相对 `stable` 的倍率阈值；
  - **延迟劣化**：`p95` / `p99` 延迟及流式 `TTFT` 超过基线允许涨幅；
  - **大模型专属防线**：单请求平均 `completion_tokens` 激增、单次估算成本突增、`secret_guard` 拦截率或结构化调用错误异常飙升；
  - **连续失败阈值（`consecutive_failures`）**：连续 `K` 个评估周期越线触发自动回滚至 `0%`。

### 4.3 持久化、多副本与控制 API
- **控制面持久化（复用 `internal/replica` PG 存储）**：新增 `gateway_canary_rollouts` 与 `gateway_canary_events` 表，多副本间仅由选主或带租约/CAS 的单个控制器推进步进，实际组件权重通过现有 `PublishDesiredRevisionCAS` + `Reconciler` 同步至全部副本。
- **管理 API**：
  - `GET/POST /api/v1/rollouts`（列表与创建灰度单）
  - `GET /api/v1/rollouts/{id}`（含当前阶梯、时间线、`stable` vs `canary` 指标对比）
  - `POST /api/v1/rollouts/{id}/pause` · `/resume` · `/promote` · `/rollback` · `/weight`
- **Web 控制台**：新增“灰度发布”视图，展示发布进度条、双组实时指标对照面板及暂停/恢复/推进/回滚操作。

---

## 5. 下一轮任务后的重点复审清单（Re-Review Checklist）

待即将进行的另一项开发任务完成后，落地本方案前需重点复核以下 5 点是否发生变化：

1. **配置下发与并发写冲突**：新任务是否修改了 `PipelineConfig` 组件配置存储结构或 `PublishDesiredRevisionCAS` 机制？控制面自动调权与人工编辑 Pipeline 并发修改同一组件配置时的合并/锁策略是否仍兼容？
2. **指标聚合源**：新任务是否引入了独立的 Prometheus / 时序查询或更细粒度的流式 `TTFT` / Tool-call 解析事件？控制器健康检查是直接读内存聚合指标还是需对接外部指标源？
3. **多副本组件配置合并顺序**：控制面调权写 `instance.config` 与 v1.3 D72 的 `ResolveEffectiveConfig`（`Schema → Bundle Default → Instance Config`）优先级是否需要为“灰度覆盖字段”保留独立校验？
4. **SDK Hook 扩展**：新任务是否会调整 `HookContext`、`FieldID` 掩码或 Worker 握手协议？是否需要同步扩展 `SetLogicalModel` 到其他上下文？
5. **交互与权限模型**：新任务是否会改变现有租户/用户组（`user_groups`）或管理控制台路由/鉴权设计？

---

## v1.4 / v1.5 落地后复审修订（架构对齐与实测结论）

基于已实际交付并验证通过的 **v1.4（组件可观测体系）** 与 **v1.5（组件自描述与通用展示）** 能力，对本方案中“Kernel 原语 vs 独立组件 ZIP 职责边界”完成如下复审与定稿修订：

1. **已由 v1.4 + v1.5 直接落地的原计划前提（无需二次扩充 Kernel/Web 专用代码）**：
   - **分组定向能力**：`Identity.GroupIDs` 已在 Kernel 与 `sdk.Identity` 间透传，[canary_router_worker](file:///Users/lelin/antigravity/llm-gateway/examples/components/canary_router_worker/main.go) 已实测验证按 `GroupIDs`（如 `beta`）、用户白名单/排除名单及 `X-Session-Id` 粘性哈希分流。
   - **零拷贝逻辑模型与安全渠道切换**：`H02OnRequestReady` 已落地 `ctx.SetLogicalModel`（不序列化消息体）；`H03BeforeUpstreamAttempt` 通过 `ctx.SetTarget` 切换渠道时，`internal/worker/adapter.go` 强制经由 `AttemptContext.ModelCatalog()` 解析真实 Endpoint/凭证、校验 `id.AllowsModel`/`AllowsChannel` 并重新 `MarkTargetAuthorized()`（仍由下游 `model_ratelimit` 完成配额预留，零安全绕过）。
   - **权威发布态与 CAS 并发一致性**：`ctx.State.Get` / `CompareAndSet`（`FrameStateReq/Resp` -> PostgreSQL `gateway_component_states`）已落地；多副本并发更新通过 `revision` 冲突检测并持久化，Worker 重启与 Reload 后状态不丢失。
   - **通用控制面灰度展示（零专用前端代码）**：`manifest.yaml` 中的 `observability.metrics`、`state_views` 与 `dashboard.widgets`（`number` / `status` / `progress` / `steps` / `timeseries` / `distribution` / `table`）已在真实 Chromium 控制台中完整渲染 `canary-demo` 灰度放量进度、阶段流水线、Canary/Baseline 分流占比与判定耗时分位。
2. **后续增量迭代（若需自动渐进推进引擎）的最小收敛边界**：
   - 如后续需要“无人值守自动按错误率/耗时 SLA 定时递增比例、自动暂停与回滚”，建议**仅新增异步控制面控制器循环**读取 `telemetry.Store` 中的组件 `MetricAggregateResult`（如 `canary_requests_total` 错误率、`canary_decision_latency_ms` P99）并调用标准 `/api/v1/config/publish`（或更新组件 Desired Config）触发标准快照 Reload；
   - **仍不修改 Kernel 数据面，不在 Web 前端硬编码“灰度专用页面”**——所有自动化步进状态继续回写 `release_view` 并由通用 7 类 Widget 自动呈现。

---

## Route B 定稿落地清单与实测结论

1. **生产级数据面组件（[examples/components/canary_router_worker](file:///Users/lelin/antigravity/llm-gateway/examples/components/canary_router_worker/main.go)）**：
   - `source_model` 模型级精准过滤；`exclude_*` > `target_*` > 角色门禁 `trusted_canary_header` > SHA-256 万分比单调一致性哈希（`0.01%` 精度）。
   - 修复 `paused` 语义（保持当前权重并标记 `paused_hold`，与 `rolled_back` 强制 0% 区分）。
   - 移除热路径同步 `CompareAndSet`：改为 `H06 (OnUpstreamAttemptEnd)` 挂载上报 `canary_upstream_requests_total`、`canary_upstream_latency_ms`、`canary_tokens_total`，非托管模式下单飞限频同步 `release_view`。
2. **轻量控制面控制器（[internal/rollout](file:///Users/lelin/antigravity/llm-gateway/internal/rollout/controller.go) + [rollout_api.go](file:///Users/lelin/antigravity/llm-gateway/internal/admin/rollout_api.go)）**：
   - Memory/PostgreSQL CAS 存储（`gateway_canary_rollouts`、`gateway_canary_events`）、`PatchComponentConfig`（`POST /api/v1/components/config/patch`，0 Worker 重启）、自动步进/最小样本/浸泡时长/人工审批门禁/`paused` 期持续护栏巡检及连续超限自动回滚至 `0%`。
   - API 鉴权：`GET/POST /api/v1/rollouts`、`GET /api/v1/rollouts/detail`、`POST /api/v1/rollouts/{start,pause,resume,promote,rollback,weight}`（写操作严格限 `platform_admin`）。
3. **无专用前端页面（复用 [app.js](file:///Users/lelin/antigravity/llm-gateway/internal/web/static/app.js) 通用组件详情抽屉）**：
   - 在 `运营统计` Tab 顶部有发布单时按需挂载紧凑控制条（`暂停` / `恢复` / `推进下一步` / `全量完成` / `回滚至 0%`），其余全部 7 类 Widget 直接由 `manifest.yaml` 自描述与 `ScopedState` 驱动，已通过 Chromium 实机验证（[final_step_45.png](file:///Users/lelin/.gemini/antigravity/brain/d20a8e6d-b838-4963-9b83-023b55a17bc0/browser_evidence/4f30850a-685e-4ad7-ba15-82c01431fb3c/final_step_45.png)）。

---

## Plan 1 多模型统一灰度与默认路由透传升级（已落地验证）

为对齐 API 网关“一组件管多模型、未命中或 Baseline 直接透传 Pipeline 默认路由”的操作心智，在不改变 Kernel 职责边界与不破坏历史扁平配置的前提下完成以下增量升级：

1. **单组件多模型规则 (`rules[]`) + 默认路由透传**：
   - [canary_router_worker/main.go](file:///Users/lelin/antigravity/llm-gateway/examples/components/canary_router_worker/main.go) 将多条规则以 `source_model → canaryRule` 建立 `O(1)` 哈希表索引（1 次 IPC 即可完成分流判断）；
   - 新规则省略 `baseline_target`：Baseline 与未匹配模型的请求**不调用 `SetLogicalModel`/`SetTarget`**，直接透传 Pipeline 既有 `router_catalog` / `router_basic` 默认路由（保留根层级 `x-hidden` 扁平配置向后兼容）；
   - 哈希粘性种子按 `rule.ruleID + ":" + seed` 隔离，指标与 `H06` 观测统一附带 `rule` 维度标签（[manifest.yaml](file:///Users/lelin/antigravity/llm-gateway/examples/components/canary_router_worker/manifest.yaml)）。
2. **三大推进节奏模式（`pacing_mode`）与按规则隔离控制面**：
   - [controller.go](file:///Users/lelin/antigravity/llm-gateway/internal/rollout/controller.go) 新增 `parsePacingSteps` 支持：`step_interval`（起始比例 + 固定步长 + 每步停留）、`custom_steps`（逗号分隔比例序列 + 停留时长）、`linear_duration`（起始比例 + 总时长 + 均匀切分步数），并兼容历史 `rollout_speed`；
   - [types.go](file:///Users/lelin/antigravity/llm-gateway/internal/rollout/types.go) 与 [store.go](file:///Users/lelin/antigravity/llm-gateway/internal/rollout/store.go) 为 `gateway_canary_rollouts` 增加 `rule_id`、`source_model` 列及幂等 `ALTER TABLE ADD COLUMN IF NOT EXISTS` 迁移；
   - `SyncFromComponentConfig` 按 `(pipelineID, instanceID, ruleID)` 隔离发布单，`readMetricsSince` 按 `Dimensions["rule"] == rec.RuleID` 过滤指标，`PatchComponentConfig`（[rollout_api.go](file:///Users/lelin/antigravity/llm-gateway/internal/admin/rollout_api.go)）按 `_rule_id` 精确局部更新 `c.Config["rules"][i]`，实现单模型故障自动回滚或暂停不影响同实例其余模型。
3. **通用 JSON Schema 对象数组卡片编辑器（零专用前端代码）**：
   - [app.js](file:///Users/lelin/antigravity/llm-gateway/internal/web/static/app.js) 与 [styles.css](file:///Users/lelin/antigravity/llm-gateway/internal/web/static/styles.css) 为通用 Schema 表单新增 `x-hidden`、`items.type === "object"` 卡片编辑器（`x-default-one`、`x-add-label`、`x-item-title-fields`、折叠/展开/增删及动态 `x-visible-when`），[config.schema.json](file:///Users/lelin/antigravity/llm-gateway/examples/components/canary_router_worker/config.schema.json) 隐藏 `baseline_target`；
   - 详情抽屉 `loadRolloutControls` 遍历渲染同一实例下全部模型规则的独立发布控制条，已通过 Chromium E2E（[final_step_24.png](file:///Users/lelin/.gemini/antigravity/brain/d20a8e6d-b838-4963-9b83-023b55a17bc0/browser_evidence/0136b390-ec13-4134-bbfd-2ae06b56e648/final_step_24.png)，0 error/CSP）与多模型 `-race` E2E（[TestCanaryMultiRulePassThroughAndIsolatedRollbackE2E](file:///Users/lelin/antigravity/llm-gateway/internal/v12test/canary_rollout_e2e_test.go)）。



