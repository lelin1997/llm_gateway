# LLM Gateway — 工程进度检查点（v1.1 + v1.2）

- **当前里程碑**: v1.1（M0–M4）及 v1.2（T01–T05）全部代码实现与本地全链路验证完成（保留外部未就绪项标注）
- **最后更新**: 2026-12-16

## v1.1 里程碑进度总览

| 里程碑 | 范围 | 状态 | 证据位置 |
|---|---|---|---|
| M0 | Kernel 原型（11 Hook、Order、Action、Context、SSE 逐级 EOF、安全门禁、热更新、`RequestCostPredictor`） | **已完成并验证** | [m0.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m0.md) |
| M1 | 最小真实纵向闭环（`OpenAIProvider`、鉴权授权、`router_catalog`、外发持久化门禁、RBAC 管理 API、`/metrics`） | **已完成并验证（本地可控端点）** | [m1.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m1.md) |
| M2 | 完整 P0 治理（`AnthropicProvider`、YAML 配置、AES-GCM 凭证、真实 PG/Redis 共享额度与恢复、熔断器） | **已完成并验证（真实局部 PG 14.18 + Redis 8.0.1 + 双副本实测）** | [m2.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m2.md) |
| M3 | P1 特色能力（`secret_guard`、`auto_model`、`task_interrupt`、`cache_metrics`、`traffic_canary`、Eval） | **已完成并验证（本地可控端点 + 10/10 Eval）** | [m3.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m3.md), [m3-eval-report.json](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m3-eval-report.json) |
| M4 | Web 页面 + 浏览器端到端验证、Docker/K8s 清单、故障注入、性能基准与交付报告 | **已完成并验证（含浏览器实测与真实压测；K8s 实机集群因无 `kubectl` 标注外部受限）** | [m4.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m4.md), [m4-bench-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m4-bench-raw.txt) |

## v1.2 增量开发进度总览（T01–T05 / A12-01–A12-09）

| 任务 / 验收组 | 范围 | 状态 | 证据位置 |
|---|---|---|---|
| **T01 (A12-04)** | `pkg/componentsdk`、16B 二进制 UDS 多路复用 IPC、`internal/worker.Supervisor`、0-partial Patch、反向 RPC、`examples/components/` | **已完成并验证** | [IPC_PROTOCOL.md](file:///Users/lelin/antigravity/llm-gateway/docs/IPC_PROTOCOL.md), [COMPONENT_SDK.md](file:///Users/lelin/antigravity/llm-gateway/docs/COMPONENT_SDK.md) |
| **T02 (A12-01/02)** | `internal/bundle` ZIP 安全门、两段式审批/握手安装、`cmd/compctl`、版本化注册与 `ComponentInstances` / `ComponentRefs` 分离 | **已完成并验证（含 V3 变异自检）** | [v12-acceptance.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v12-acceptance.md) |
| **T03 (A12-03)** | `internal/core/jsonschema.go`、`ApprovedResource` 目录、Web Console 通用 JSON Schema 表单引擎与 4 标签组件中心 | **已完成并验证（Chromium 1440×900 实测）** | [v12-acceptance.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v12-acceptance.md) |
| **T04 (A12-05/06/09)** | 双代 Worker 热切换、回滚保留 Key 吊销与 `CancelByAPIKey`、Worker 强杀恢复、Master 重启恢复、`secret_guard_worker` | **已完成并验证** | [V12_SECURITY_AND_FAULT_REPORT.md](file:///Users/lelin/antigravity/llm-gateway/docs/reports/V12_SECURITY_AND_FAULT_REPORT.md) |
| **T05 (A12-07/08)** | PG+Redis 双副本收敛、混跑共享额度守恒、`/readyz` 门禁、`bench-v12` 本地基准压测、全量 17 包 `-race` 回归 | **已完成并验证（含 15 分钟 K8s 稳态外边界说明）** | [v12-full-test-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v12-full-test-raw.txt), [V12_PERFORMANCE_REPORT.md](file:///Users/lelin/antigravity/llm-gateway/docs/reports/V12_PERFORMANCE_REPORT.md) |

## 交付文档与报告索引

- v1.1 交付：[API.md](file:///Users/lelin/antigravity/llm-gateway/docs/API.md) · [SDK_EXAMPLES.md](file:///Users/lelin/antigravity/llm-gateway/docs/SDK_EXAMPLES.md) · [RUNBOOK.md](file:///Users/lelin/antigravity/llm-gateway/docs/RUNBOOK.md) · [FUNCTIONAL_AND_COMPATIBILITY_REPORT.md](file:///Users/lelin/antigravity/llm-gateway/docs/reports/FUNCTIONAL_AND_COMPATIBILITY_REPORT.md) · [PERFORMANCE_REPORT.md](file:///Users/lelin/antigravity/llm-gateway/docs/reports/PERFORMANCE_REPORT.md) · [SECURITY_REPORT.md](file:///Users/lelin/antigravity/llm-gateway/docs/reports/SECURITY_REPORT.md) · [FAULT_INJECTION_REPORT.md](file:///Users/lelin/antigravity/llm-gateway/docs/reports/FAULT_INJECTION_REPORT.md)
- v1.2 新增交付：[IPC_PROTOCOL.md](file:///Users/lelin/antigravity/llm-gateway/docs/IPC_PROTOCOL.md) · [COMPONENT_SDK.md](file:///Users/lelin/antigravity/llm-gateway/docs/COMPONENT_SDK.md) · [v12-acceptance.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v12-acceptance.md) · [V12_FUNCTIONAL_REPORT.md](file:///Users/lelin/antigravity/llm-gateway/docs/reports/V12_FUNCTIONAL_REPORT.md) · [V12_PERFORMANCE_REPORT.md](file:///Users/lelin/antigravity/llm-gateway/docs/reports/V12_PERFORMANCE_REPORT.md) · [V12_SECURITY_AND_FAULT_REPORT.md](file:///Users/lelin/antigravity/llm-gateway/docs/reports/V12_SECURITY_AND_FAULT_REPORT.md)

## 外部阻塞与未验收项（遵循 `OPEN_QUESTIONS.md` 与 `ACCEPTANCE.md`，严禁以 Mock 冒充生产验收）

1. **真实商业模型供应商凭证与付费调用**：未获人类授权与密钥前不发起外部付费请求，OpenAI/Anthropic 协议栈已在本地可控 HTTP 端点全量实测通过。
2. **外部自研 Agent 客户端联调**：外部 Agent 尚未接入，跨 Pod 独立 Cancel API 需求待客户端确认。
3. **独立 SecretGuard 外部服务**：真实服务的误杀/漏杀质量报告待外部项目联调获取；`secret_guard_worker` 已按 Worker SDK 完成协议联调。
4. **真实 Kubernetes 集群与 `4 vCPU / 8 GiB` 15 分钟稳态压测（A12-08Pod 边界）**：当前环境未安装 `kubectl`/`helm`/`kind`，已完成 K8s 清单结构校验、本地 PG+Redis 双副本收敛实测与 `bench-v12` 突发压测；真机 2-Pod K8s 部署及目标 Pod 规格 15 分钟稳态压测待集群就绪后执行。
