# LLM Gateway v1.1 — 工程进度检查点

- **当前里程碑**: M0–M4 全部工程阶段实现与本地全链路验证完成（保留外部未就绪项标注）
- **最后更新**: 2026-12-16

## 里程碑进度总览

| 里程碑 | 范围 | 状态 | 证据位置 |
|---|---|---|---|
| M0 | Kernel 原型（11 Hook、Order、Action、Context、SSE 逐级 EOF、安全门禁、热更新、`RequestCostPredictor`） | **已完成并验证** | [m0.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m0.md) |
| M1 | 最小真实纵向闭环（`OpenAIProvider`、鉴权授权、`router_catalog`、外发持久化门禁、RBAC 管理 API、`/metrics`） | **已完成并验证（本地可控端点）** | [m1.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m1.md) |
| M2 | 完整 P0 治理（`AnthropicProvider`、YAML 配置、AES-GCM 凭证、真实 PG/Redis 共享额度与恢复、熔断器） | **已完成并验证（真实局部 PG 14.18 + Redis 8.0.1 + 双副本实测）** | [m2.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m2.md) |
| M3 | P1 特色能力（`secret_guard`、`auto_model`、`task_interrupt`、`cache_metrics`、`traffic_canary`、Eval） | **已完成并验证（本地可控端点 + 10/10 Eval）** | [m3.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m3.md), [m3-eval-report.json](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m3-eval-report.json) |
| M4 | Web 8 类页面 + 浏览器端到端验证、Docker/K8s 清单、故障注入、性能基准与交付报告 | **已完成并验证（含浏览器实测与真实压测；K8s 实机集群部署因本机无 `kubectl`/`kind` 标注为外部受限）** | [m4.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m4.md), [m4-bench-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m4-bench-raw.txt) |

## 交付文档与报告索引

- [API.md](file:///Users/lelin/antigravity/llm-gateway/docs/API.md)
- [SDK_EXAMPLES.md](file:///Users/lelin/antigravity/llm-gateway/docs/SDK_EXAMPLES.md)
- [RUNBOOK.md](file:///Users/lelin/antigravity/llm-gateway/docs/RUNBOOK.md)
- [FUNCTIONAL_AND_COMPATIBILITY_REPORT.md](file:///Users/lelin/antigravity/llm-gateway/docs/reports/FUNCTIONAL_AND_COMPATIBILITY_REPORT.md)
- [PERFORMANCE_REPORT.md](file:///Users/lelin/antigravity/llm-gateway/docs/reports/PERFORMANCE_REPORT.md)
- [SECURITY_REPORT.md](file:///Users/lelin/antigravity/llm-gateway/docs/reports/SECURITY_REPORT.md)
- [FAULT_INJECTION_REPORT.md](file:///Users/lelin/antigravity/llm-gateway/docs/reports/FAULT_INJECTION_REPORT.md)

## 外部阻塞与未验收项（遵循 `OPEN_QUESTIONS.md` 与 `ACCEPTANCE.md`，严禁以 Mock 冒充生产验收）

1. **真实商业模型供应商凭证与付费调用**：未获人类授权与密钥前不发起外部付费请求，OpenAI/Anthropic 协议栈已在本地可控 HTTP 端点全量实测通过。
2. **外部自研 Agent 客户端联调**：外部 Agent 尚未接入，跨 Pod 独立 Cancel API 需求待客户端确认。
3. **独立 SecretGuard 外部服务**：真实服务的误杀/漏杀质量报告待外部项目联调获取。
4. **真实 Kubernetes 集群与 4 vCPU/8 GiB 15 分钟稳态压测**：当前环境未安装 `kubectl`/`helm`/`kind`，K8s 清单已完成结构/安全 YAML 校验、双副本一致性及 `Shutdown` SSE 排空等效验证；真实集群 `kubectl apply`、Pod 强杀与目标 Pod 规格 15 分钟稳态压测待部署至 K8s 集群后执行。
