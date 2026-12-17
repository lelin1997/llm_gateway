# LLM Gateway v1.4 + v1.5 安全与故障注入评估报告

## 1. 核心安全防线（已通过自动化门禁与 V3 变异验证）

1. **Master 强制归因与伪造拦截**：
   - `FrameTelemetryBatch` 中的 `ComponentID`、`ComponentVersion`、`PackageDigest`、`WorkerGeneration`、`ReplicaID` 全部由 Master 覆盖；请求级遥测必须命中活跃或 60s TTL 内的 `(instance_id, invocation_id, request_id)` 注册表，超时或伪造上报被直接拒绝并计入 `late_rejected`（`Ingester`）。
2. **RBAC 与租户强隔离**：
   - `caller` 角色访问全部观测接口返回 `403 FORBIDDEN`；`tenant_admin` 跨租户查询 `/api/v1/traces`、`/api/v1/components/{logs,traces,metrics,dashboard}` 返回 `403`，且无权限访问租户无关的 `worker_stdio` / `worker_lifecycle` 与非 `tenant_scoped` 平台级 `ScopedState` 或 `/api/v1/telemetry/diagnostics`。
   - V3 变异测试已验证：放行 `tenant_admin` 跨租户查询立即触发 `TestAdminObservabilityRBACTenantIsolationAndDashboardWidgets` 失败。
3. **Manifest、Schema 与前端 XSS/CSP 零绕过**：
   - [observability_spec.go](file:///Users/lelin/antigravity/llm-gateway/internal/core/observability_spec.go) 在 `UploadZIP` 阶段阻断 `<script>`、`javascript:`、`onerror=`、JSONPath (`$.`)、模板注入、高基数/敏感标签 (`request_id`/`secret`/`authorization`/`api_key`)、超上限（>64 metrics / >6 dims / >32 widgets）及未知必需能力。
   - [observability_api.go](file:///Users/lelin/antigravity/llm-gateway/internal/admin/observability_api.go) 自动剔除 `x-secret-ref` 配置字段与 `secret: true` 状态字段。
   - Web 前端遵循严格 CSP（无 `unsafe-inline` / `unsafe-eval`、`TestWebSecurityHeadersAndStaticAudit` 静态审计全绿，实机 Chromium `0` console/page/CSP 报错）。
4. **渠道灰度目录授权完整性**：
   - [adapter.go](file:///Users/lelin/antigravity/llm-gateway/internal/worker/adapter.go) 中 `H03BeforeUpstreamAttempt` 渠道改写强制校验 `id.AllowsModel`/`AllowsChannel` 并经 `ModelCatalog()` 解析，随后仍须通过下游 `model_ratelimit` 配额预留方可出站。

## 2. 故障隔离与优雅恢复（已实测）

- **遥测故障隔离**：通过 `SetFlushFaultHook` 注入 PG 写入持续异常及有界队列满压场景，Gateway `/v1/chat/completions` 请求保持 `200 OK` 无阻塞且无报错，诊断面板精准暴露 `FlushErrors` / `Dropped*`。
- **Candidate 失败保护与 Stdio 捕获**：Candidate Worker 初始化失败（`fail_init`）保留历史现役快照继续服务，同时保留 `candidate: true` 与 `worker_stdio` 错误输出供 `platform_admin` 排障。
- **PostgreSQL 隔离连接池**：`PGStore` 使用独立有界连接池（`MaxOpenConns=6`），不与配额/账本抢占连接资源，已通过 `TestPGStoreIfConfigured`（PostgreSQL 14.18）验证。
