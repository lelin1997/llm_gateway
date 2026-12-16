# LLM Gateway v1.1 — 功能验收与协议兼容性报告

- **版本**: v1.1（M0–M4 工程代码已完成并验证）
- **测试规模**: 13 个 Go 包，36 项 `-race` 自动化测试（0 skipped），均连接真实本地 PostgreSQL 14.18 与 Redis 8.0.1，外加浏览器 8 页面端到端验证与双副本实机 E2E。

## 1. 功能验收总览（对照 `SPEC.md` 与 `ACCEPTANCE.md`）

| 能力域 | 实现状态 | 验证方式与依据 | 真实 vs Mock / 限制 |
|---|---|---|---|
| **Kernel 生命周期与 11 Hook** | 已实现并验证 | `internal/kernel/kernel_test.go`、`sse_test.go`、`security_test.go`（15 项 `-race` 测试） | 真实内核与本地 `127.0.0.1` HTTP Server |
| **Pipeline / Order / 快照热更新** | 已实现并验证 | 精确排列校验、H08/H09 冲突拒绝、原子切换、无 Goroutine 泄漏 | 真实运行态 |
| **SSE 0/1/N 与逐级 EOF** | 已实现并验证 | 双缓冲组件（`buf-a`, `buf-b`）级联 EOF、防绕过、取消丢弃未验证缓冲 + V3 变异 | 真实流式解析与传输 |
| **新组件 SDK（`RequestCostPredictor`）** | 已实现并验证 | `internal/components/cost_predictor_test.go`（零 Kernel 修改、Schema/指标/Web 展示） | 真实运行态 |
| **OpenAI-Compatible Provider** | 已实现并验证 | `internal/provider/openai_test.go`（并行工具 ID/增量、结构化输出、`reasoning`、`cached_tokens`、能力拒绝） | 本地可控 HTTP 端点；未调外部付费 API |
| **Anthropic Messages 原生 Provider** | 已实现并验证 | `internal/provider/anthropic_test.go`（`x-api-key`、top-level `system`、`tool_use`、thinking、原生 SSE、`529` 重试） | 本地可控 HTTP 端点；未调外部付费 API |
| **PG 持久化计量门禁与恢复** | 已实现并验证 | `internal/metering/pg_ledger_test.go`（外发前落盘阻塞、幂等结算、`pending_reconcile` 恢复与对账）+ V3 变异 | **真实局部 PostgreSQL 14.18** |
| **Redis 原子配额与双副本一致性** | 已实现并验证 | `internal/quota/redis_quota_test.go` + 双副本 `./bin/gateway` E2E（全局 RPM/并发不放大、TTL 租约回收、fail-closed） | **真实局部 Redis 8.0.1** |
| **熔断与主动探测** | 已实现并验证 | `internal/health/breaker_test.go` + `router_catalog_test.go` | 真实运行态 |
| **P1 特色（SecretGuard/AutoModel/TaskInterrupt/CacheMetrics/Canary/Eval）** | 已实现并验证 | `internal/eval/eval_test.go` + [m3-eval-report.json](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m3-eval-report.json)（10/10）+ V3 变异 | SecretGuard 使用本地 HTTP 端点模拟外部服务 |
| **Web 8 类页面与 RBAC 管理 API** | 已实现并验证 | `internal/admin/admin_test.go`、`internal/web/web_test.go` + 真实浏览器子代理访问全 8 页 | 真实运行实例；浏览器沙盒禁用 JS `evaluate` 检查 Storage，由 `web_test.go` 静态+HTTP 测试补全 |

## 2. Provider 与 Agent 协议兼容性矩阵

| 特性 | OpenAIProvider | AnthropicProvider | 未验证 / 外部依赖说明 |
|---|---|---|---|
| 普通文本对话（JSON） | 已验证 | 已验证 | 真实云端供应商配额与账户级错误待授权后接入 |
| 流式输出（SSE） | 已验证 | 已验证 | - |
| 并行工具调用 & ID 保留 | 已验证 | 已验证（`tool_use` / `tool_result`） | 外部自研 Agent 客户端实际联调待客户端提供 |
| 流式工具增量（`tool_deltas`） | 已验证 | 已验证（`input_json_delta`） | - |
| 结构化输出（`json_schema`） | 已验证 | 显式拒绝（`UNSUPPORTED_CAPABILITY`） | 按架构原则不静默丢弃不支持能力 |
| 推理字段（`reasoning` / `thinking`） | 已验证 | 已验证 | - |
| 缓存 Token 计量（`cached_tokens`） | 已验证（`prompt_tokens_details`） | 已验证（`cache_read_input_tokens`） | - |
| 多模态输入开关控制 | 已验证（可声明禁用并显式拒绝） | 已验证（可声明禁用并显式拒绝） | 真实图片/音频二进制多模态载荷未实测 |

## 3. 外部阻塞与未验收项（遵循 `ACCEPTANCE.md` 与 `OPEN_QUESTIONS.md`）

1. **真实外部商业模型供应商调用**：按规范“未获授权不发起真实付费调用”，M1–M4 仅使用本地可控 HTTP 端点完成全协议栈验证。
2. **外部自研 Agent 客户端联调**：外部客户端尚未接入，独立 Cancel API 跨 Pod 信号需求待确认。
3. **独立 SecretGuard 外部服务**：真实服务的误杀/漏杀质量报告与生产部署连通性待外部项目就绪后联调。
4. **真实 Kubernetes 集群部署**：本机未安装 `kubectl`/`helm`/`kind`，K8s 清单已通过 YAML Schema 与安全策略校验，双副本一致性已由本地双进程 + 真实 PG/Redis 验证；真实集群 Pod 强杀/扩缩容待集群环境执行。
