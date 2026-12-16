# LLM Gateway v1.1 — 安全验收报告

- **覆盖范围**: `ACCEPTANCE.md` 全部 12 项强制安全门禁 + `mandatory-secure-web-skills` 安全编码规范。
- **执行原则**: 所有安全门禁必须全部 PASS，不以总体通过率掩盖任何单项。

## 1. 强制安全门禁矩阵（12/12 PASS）

| 序号 | 门禁项 | 防护机制 | 验证证据（测试函数与结果） |
|---|---|---|---|
| 1 | **跨租户隔离** | 租户作用域鉴权、RBAC、`ResolveForTenant` AES-GCM AAD 绑定、审计/账本隔离 | `TestAdminRBACPublishRollbackRevokeAndMetrics`、`TestEncryptedCredentialStoreRoundTripAndTenantIsolation` (**PASS**) |
| 2 | **未授权模型/渠道** | `SelectPipeline` + `VerifyPreDispatchGate` + `AutoModel`/`TrafficCanary` 均校验 `Identity.AllowsModel/Channel` | `TestSecurityBodyTooLargeRevokedKeyCrossTenantAndSecretRedaction`、`TestAutoModelLabeledEvalSuite` (**PASS**) |
| 3 | **Key 撤销即时生效** | SHA-256 常数时间比较 + `Revoked` 检查 + `/api/v1/keys/revoke` 热更新并销毁 Web 会话 | `TestSecurityBodyTooLargeRevokedKeyCrossTenantAndSecretRedaction`、`TestAdminRBACPublishRollbackRevokeAndMetrics` (**PASS**) |
| 4 | **凭证加密与防泄露** | 上游 Key 仅存 `CredentialRef`，AES-256-GCM 加密，仅 `SafeTransport.Dispatch` 解密注入；`RedactSecrets` 脱敏日志/错误 | `TestSafeTransportTamperDetectionAndSSRFAndRedirects`、`TestEncryptedCredentialStoreRoundTripAndTenantIsolation` (**PASS**) |
| 5 | **SecretGuard 失败保护** | `fail_closed=true` 时 503/超时/解析失败一律拒绝（503），不放行外发 | `TestSecretGuardReuseH11ReCheckAndFailClosed` + V3 变异自检 (**PASS**) |
| 6 | **H11 后篡改检测** | `SafeTransport.Seal` 计算 SHA-256 摘要，`Dispatch` 校验封存快照与原引用摘要一致；H11 改体使内容审批失效 | `TestSafeTransportTamperDetectionAndSSRFAndRedirects`、`TestH11BodyTamperAndPreDispatchGatesAndFailClosedRateLimit` (**PASS**) |
| 7 | **短路（RespondLocal）防绕过** | `VerifyMandatoryShortCircuitGate` 强制校验内容审批；配置禁止省略/禁用 `mandatory_guard` | `TestMandatoryGuardCannotBeOmittedDisabledOrBypassed` (**PASS**) |
| 8 | **SSRF 与重定向防护** | `ssrfSafeDialContext` 解析后拦截回环/私网/链路本地/CGNAT IP（除非 `AllowPrivateAuthorized`）；重定向逐跳重检并剥离凭证头 | `TestSafeTransportTamperDetectionAndSSRFAndRedirects` (**PASS**) |
| 9 | **超大请求体截断** | `http.MaxBytesReader` + `transport.ReadBoundedBody` 联合限定，超限返回 `413 BODY_TOO_LARGE` | `TestSecurityBodyTooLargeRevokedKeyCrossTenantAndSecretRedaction` + M0 实机 E2E (**PASS**) |
| 10 | **恶意超大 SSE 防护** | `readBoundedLine` 限制单帧/多行累计不超过 `MaxSSEEventBytes` (256 KiB)，防 OOM | `TestSSEToolDeltasAndOversizedFrameAndCapabilityRejection` (**PASS**) |
| 11 | **Web / 管理 API 越权与 CSRF/XSS** | RBAC + 限流 + `HttpOnly`/`SameSite=Strict` Cookie + `X-CSRF-Token` + 严格 CSP（无 `unsafe-inline`）+ 禁用 `innerHTML`/`localStorage`/`alert` | `TestAdminRBACPublishRollbackRevokeAndMetrics`、`TestWebSecurityHeadersAndStaticAudit`、`TestWebSessionCookieLoginCSRFAndLogout` + 浏览器实测 (**PASS**) |
| 12 | **日志/审计无敏感数据** | 默认不记录原始 Prompt/Response，所有错误及审计元数据经 `RedactSecrets` 过滤 | `TestSecurityBodyTooLargeRevokedKeyCrossTenantAndSecretRedaction` + 浏览器 `7. 请求追踪` DOM 断言 (**PASS**) |

## 2. 数据库与参数化查询合规

- `internal/metering/pg_ledger.go` 所有 SQL 语句均使用 `$1, $2, ...` 参数化占位符，零字符串拼接；DDL 建表使用 PostgreSQL Advisory Lock 避免并发 Pod 建表竞态；对外错误信息不透传底层 SQL 细节。
- Web 测试与开发监听均严格绑定 `127.0.0.1`（禁止 `0.0.0.0`）。
