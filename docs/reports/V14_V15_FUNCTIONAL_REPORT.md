# LLM Gateway v1.4 + v1.5 功能交付报告

## 1. 架构落点与核心变更

1. **双层链路与组件可观测模型（`D73`–`D75`）**：
   - **Kernel 网关层**：[engine.go](file:///Users/lelin/antigravity/llm-gateway/internal/kernel/engine.go) 与 [context.go](file:///Users/lelin/antigravity/llm-gateway/internal/kernel/context.go) 仅生成 `TraceID`、汇总 Hook 边界耗时（高频 SSE Hook 折叠计数防止体积膨胀）、TTFT 与最终 `Outcome`，绝不混入组件内部明细。
   - **组件遥测层**：[observability.go](file:///Users/lelin/antigravity/llm-gateway/pkg/componentsdk/observability.go) 提供 `ctx.Log`、`ctx.Trace`（支持父子 Span 与单调时钟微秒耗时）、`ctx.Metrics` / `ctx.Stats`（进程内按分钟分桶聚合 Counter / Gauge / Histogram），通过有界内存队列异步打包并随 Graceful Shutdown 同步 `Drain(800ms)`。
   - **Master 强归因入库**：[ipc_client.go](file:///Users/lelin/antigravity/llm-gateway/internal/worker/ipc_client.go) 与 [supervisor.go](file:///Users/lelin/antigravity/llm-gateway/internal/worker/supervisor.go) 维护有界 TTL Invocation Registry（容量 `32768`，TTL `60s`），强制覆盖 `component_id`、`component_version`、`package_digest`、`worker_generation`、`replica_id` 与 `tenant_scope`，并同步捕获 `worker_stdio`（`20 lines/s` 限流）与 `worker_lifecycle` 事件。

2. **组件自描述协议与 ScopedState CAS（`D81`–`D83`）**：
   - **包描述持久化**：[manifest.go](file:///Users/lelin/antigravity/llm-gateway/internal/bundle/manifest.go) 与 [store.go](file:///Users/lelin/antigravity/llm-gateway/internal/bundle/store.go) 扩展 `capabilities`、`observability.metrics`、`state_views`、`dashboard` 声明；`Install` 与启动恢复时写入不可变版本快照（[pg_store.go](file:///Users/lelin/antigravity/llm-gateway/internal/telemetry/pg_store.go) `gateway_component_descriptors`），支持历史已卸载版本查看。
   - **能力协商与 ScopedState**：握手协商 `HostCapabilities` vs `RequiredCapabilities`；`FrameStateReq(17)`/`FrameStateResp(18)` 支撑 `ctx.State.Get`/`CompareAndSet` 乐观并发写（PostgreSQL `gateway_component_states`），防止多副本覆盖冲突且跨 Worker 重启保留状态。

3. **只读治理 API 与零专用代码 Web 控制台（`D77`, `D82`）**：
   - [observability_api.go](file:///Users/lelin/antigravity/llm-gateway/internal/admin/observability_api.go) 新增 `/api/v1/traces`、`/api/v1/traces/detail`、`/api/v1/components/{logs,traces,metrics,dashboard}`、`/api/v1/telemetry/diagnostics`，按 RBAC/租户边界脱敏并解析 7 类只读 Widget（`number`、`timeseries`、`distribution`、`table`、`progress`、`status`、`steps`）。
   - [app.js](file:///Users/lelin/antigravity/llm-gateway/internal/web/static/app.js) 全程采用受控 DOM/SVG/`<progress>` API（无 `innerHTML`、无内联样式）：统一 `组件详情` 3 Tab 抽屉（`配置`、`组件日志`+内部 Span 下钻、`运营统计`）及 `请求追踪` 双层时间线，已在实机 Chromium 完成端到端交互验证（[final_step_53.png](file:///Users/lelin/.gemini/antigravity/brain/d20a8e6d-b838-4963-9b83-023b55a17bc0/browser_evidence/fcc8dbea-bdcf-4a2c-9724-9f0cf0e69184/final_step_53.png)）。

4. **独立灰度参考组件示例（`examples/components/canary_router_worker`）**：
   - 完全依赖 `pkg/componentsdk` 实现 `model` 模式（`H02 SetLogicalModel`）与 `channel` 模式（`H03 SetTarget` + Master `ModelCatalog` 目录重授权），集成 `GroupIDs`/白名单/排除名单/粘性哈希、`ctx.State.CompareAndSet` 发布进度态与全部 7 类 Dashboard 控件。
