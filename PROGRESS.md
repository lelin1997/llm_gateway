# LLM Gateway v1.1 — 工程进度检查点

- **当前里程碑**: M2（完整 P0 治理与 PG/Redis 分布式一致性）
- **当前状态**: M0、M1 已完成并验证，进入 M2 规划
- **最后更新**: 2026-12-16

## 里程碑进度总览

| 里程碑 | 范围 | 状态 | 证据位置 |
|---|---|---|---|
| M0 | Kernel 原型（11 Hook、Order、Action、Context、SSE 逐级 EOF、安全门禁、热更新、RequestCostPredictor） | **已完成并验证** | [m0.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m0.md) |
| M1 | 最小真实纵向闭环（OpenAIProvider、鉴权授权、router_catalog、外发持久化门禁、RBAC 管理 API、`/metrics`） | **已完成并验证（本地端点；待外部真实凭证/Agent 联调）** | [m1.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m1.md) |
| M2 | 完整 P0 治理（第二种原生 Provider、PG/Redis 共享额度与崩溃恢复、熔断健康、配置发布回滚） | 进行中（待规划） | `docs/evidence/m2.md`（待生成） |
| M3 | P1 特色能力（SecretGuard、Auto Model、Task Interrupt、缓存指标、灰度与 Eval） | 未开始 | - |
| M4 | Web 管理端（8 类页面 + 浏览器验证）、K8s 双副本、性能/安全/故障报告与最终交付 | 未开始 | - |

## M0–M1 已验证要点

- 全量 `go test -race -v -count=1 ./...`：23 项测试全部 PASS，0 skipped。
- M0 与 M1 V3 变异自检均通过（`FlushEOF` 级联与 `RecordIntent` 前置门禁均能有效抓出回归）。
- M0 与 M1 真实二进制 `./bin/gateway` 端到端 HTTP/SSE/RBAC/Ledger/Prometheus E2E 全部 PASS。

## 已知阻塞与待验证条件（来自 `OPEN_QUESTIONS.md`）

- 真实模型供应商、协议与安全凭证：未获人类授权前不发起真实付费调用。
- 外部自研 Agent 客户端、SecretGuard 真实接口、生产 SLA 基准：待外部依赖提供后补充真实验证。

## 下一步行动

1. 交回规划模型制定 M2 详细计划（Anthropic 非兼容原生 Provider、本地 PostgreSQL & Redis 共享额度/租约/幂等账本与故障恢复、熔断器与主动健康探测、加密凭证存储）。
