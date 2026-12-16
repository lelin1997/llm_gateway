# LLM Gateway v1.1 — 工程进度检查点

- **当前里程碑**: M4（Web 8 类页面、Kubernetes 双副本部署、性能/安全/故障报告与最终交付）
- **当前状态**: M0、M1、M2、M3 已完成并验证，进入 M4 规划
- **最后更新**: 2026-12-16

## 里程碑进度总览

| 里程碑 | 范围 | 状态 | 证据位置 |
|---|---|---|---|
| M0 | Kernel 原型（11 Hook、Order、Action、Context、SSE 逐级 EOF、安全门禁、热更新、RequestCostPredictor） | **已完成并验证** | [m0.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m0.md) |
| M1 | 最小真实纵向闭环（OpenAIProvider、鉴权授权、router_catalog、外发持久化门禁、RBAC 管理 API、`/metrics`） | **已完成并验证（本地端点）** | [m1.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m1.md) |
| M2 | 完整 P0 治理（AnthropicProvider、YAML 配置、AES-GCM 凭证、真实 PG/Redis 共享额度与恢复、熔断器） | **已完成并验证（真实 PG 14.18 + Redis 8.0.1）** | [m2.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m2.md) |
| M3 | P1 特色能力（SecretGuard、Auto Model、Task Interrupt、缓存指标、灰度与 Eval） | **已完成并验证（本地端点；待外部 SecretGuard 联调）** | [m3.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m3.md), [m3-eval-report.json](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m3-eval-report.json) |
| M4 | Web 管理端（8 类页面 + 浏览器验证）、K8s 双副本、性能/安全/故障报告与最终交付 | 进行中（待规划） | - |

## 已知阻塞与待验证条件（来自 `OPEN_QUESTIONS.md`）

- 真实模型供应商凭证、外部自研 Agent 客户端、独立 SecretGuard 真实服务质量报告：未授权/未就绪前标记为外部依赖未验证，不以 mock 冒充真实生产验收。
- K8s 集群工具（`kubectl`/`helm`/`kind`/`minikube`）：需检查 M4 环境可用性，构建可部署清单及容器配置并完成可用运行态验证。

## 下一步行动

1. 交回规划模型制定 M4 最终冲刺计划（Web 8 类页面 + 安全认证 + 浏览器端到端验证、K8s 部署文件与双副本/故障/排空验证、基准性能测试报告、全局安全/故障/兼容性/运维手册与 ReAct 终审）。
