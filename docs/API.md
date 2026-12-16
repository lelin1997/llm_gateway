# LLM Gateway v1.1 — API 文档

## 1. 数据面接口（Data Plane）

- **基地址**: `http://127.0.0.1:18080`（生产通过 Ingress/TLS 暴露）
- **鉴权方式**: `Authorization: Bearer <API_KEY>` 或 `X-Api-Key: <API_KEY>`
- **路由头（可选受控覆盖，客户端不可指定任意 Pipeline）**:
  - `X-Gateway-Entrypoint`: 入口名称，映射配置中的 `entrypoint_mappings`
  - `X-Gateway-Model`: 可信预绑定模型头，映射配置中的 `model_mappings`
  - 注意：`X-Gateway-Pipeline` 由客户端传入将被 Kernel 直接拒绝（`403 PIPELINE_UNAUTHORIZED`）

### 1.1 `POST /v1/chat/completions`

兼容 OpenAI Chat Completions JSON 请求体（有界大小，默认上限 `max_body_bytes`）：

```json
{
  "model": "gpt-4o-mini",
  "stream": false,
  "max_tokens": 256,
  "temperature": 0.2,
  "messages": [
    {"role": "system", "content": "You are helpful."},
    {"role": "user", "content": "Hello"}
  ],
  "tools": [],
  "parallel_tool_calls": true,
  "response_format": {"type": "json_schema", "json_schema": {"name": "out"}}
}
```

- **普通输出（`stream: false`）**: 返回标准 OpenAI JSON（含 `choices[0].message`、`tool_calls`、`reasoning_content`、`finish_reason`、`usage.cached_tokens`）。
- **流式输出（`stream: true`）**: 返回 `text/event-stream` SSE 事件（逐条 `data: {...}\n\n`，正常源结束经 H09 逐级刷新后输出 `data: [DONE]\n\n`；提交后异常中断输出 `event: error\ndata: {...}\n\n`）。

### 1.2 `GET /healthz`

数据面存活与就绪探针，返回 `200 {"status":"ok"}`。

### 1.3 统一内部错误与 HTTP 映射

错误响应格式：`{"error":{"message":"...","type":"...","code":"...","request_id":"..."}}`（自动脱敏）。

| Code | HTTP Status | 语义 |
|---|---|---|
| `AUTH_FAILED` | `401` | 缺失、无效或已撤销 API Key |
| `PIPELINE_UNAUTHORIZED` / `MODEL_UNAUTHORIZED` / `POLICY_VIOLATION` / `SSRF_BLOCKED` | `403` | 权限不足、安全策略拦截或 SSRF 阻断 |
| `PIPELINE_NOT_FOUND` | `404` | Pipeline 未配置或不存在 |
| `PIPELINE_CONFLICT` | `409` | 显式映射冲突 |
| `BODY_TOO_LARGE` | `413` | 请求体超过 `max_body_bytes` |
| `RATE_LIMITED` / `QUOTA_EXCEEDED` | `429` | 限流或额度/预算超限 |
| `INVALID_REQUEST` / `UNSUPPORTED_CAPABILITY` / `TARGET_MISSING` | `400` | 非法输入、Provider 不支持能力或缺少目标 |
| `UPSTREAM_ERROR` | `502` | 上游非预期错误或连接失败 |
| `SERVICE_UNAVAILABLE` | `503` | 熔断、SecretGuard 或 Redis 故障（fail-closed） |
| `UPSTREAM_TIMEOUT` | `504` | 上游 TTFB/总超时 |

---

## 2. 控制面 / 管理 API（Control Plane）

- **RBAC 权限**: `platform_admin` 拥有全局配置与跨租户管理权限；`tenant_admin` 仅限本租户范围只读与本租户 Key 撤销；`caller` 全部拒绝（`403`）。
- **认证方式**:
  - API 客户端：`Authorization: Bearer <ADMIN_KEY>`
  - Web 控制台：`HttpOnly` + `SameSite=Strict` Session Cookie（`llmgw_session`），所有 `POST/PUT/PATCH/DELETE` 状态变更请求必须携带 `X-CSRF-Token`。
- **限流**: 每个管理员 Key 默认每分钟 `120` 次请求。

| 方法与路径 | 权限 | 说明 |
|---|---|---|
| `GET /api/v1/health` | 公开 | 控制面健康与当前快照版本号 |
| `POST /api/v1/auth/login` | Admin | 验证管理员 API Key，下发 `HttpOnly` Cookie 与 `csrf_token` |
| `POST /api/v1/auth/logout` | Admin + CSRF | 服务端销毁会话并清除 Cookie |
| `GET /api/v1/auth/me` | Admin | 返回当前登录主体与活动 `csrf_token` |
| `GET /api/v1/overview` | `platform_admin` / `tenant_admin` | 快照版本、Pipeline 数、Attempt 统计、待对账数 |
| `GET /api/v1/models` | `platform_admin` / `tenant_admin` | 已配置逻辑模型、渠道、Provider 与策略视图 |
| `GET /api/v1/components` | `platform_admin` / `tenant_admin` | 注册组件 Descriptor、Schema 与真实挂载 Hook |
| `GET /api/v1/pipelines` | `platform_admin` / `tenant_admin` | 编译后真实 Hook 执行链（`H01`–`H11`） |
| `GET /api/v1/config/active` | `platform_admin` | 当前生效配置（不含明文 Key） |
| `POST /api/v1/config/validate` | `platform_admin` + CSRF | 校验 JSON/YAML 配置、Schema、HookOrder 与 H08/H09 一致性 |
| `POST /api/v1/config/publish` | `platform_admin` + CSRF | 编译并原子热切换快照，记录版本历史 |
| `POST /api/v1/config/rollback` | `platform_admin` + CSRF | 回滚至指定历史快照版本 |
| `GET /api/v1/config/versions` | `platform_admin` | 查询历史配置版本列表 |
| `GET /api/v1/tenants` | `platform_admin` / `tenant_admin` | 租户与脱敏 API Key 列表（仅展示 SHA-256 前 8 位） |
| `POST /api/v1/keys/revoke` | `platform_admin` / `tenant_admin` + CSRF | 立即撤销指定 Key，热更新快照并销毁对应 Web 会话 |
| `GET /api/v1/usage/attempts` | `platform_admin` / `tenant_admin` | 查询持久化 Attempt 用量账本 |
| `GET /api/v1/usage/pending` | `platform_admin` / `tenant_admin` | 查询 `pending_reconcile` 待对账记录 |
| `GET /api/v1/audit` | `platform_admin` / `tenant_admin` | 查询脱敏请求审计事件 |
| `GET /api/v1/cluster` | `platform_admin` / `tenant_admin` | 节点运行模式、快照版本、运行时长与历史版本数 |
| `GET /metrics` | `platform_admin` / `tenant_admin` | Prometheus 文本指标导出 |
