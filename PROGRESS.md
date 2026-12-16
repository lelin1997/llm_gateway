# LLM Gateway v1.1 — 工程进度检查点

- **当前里程碑**: M1（最小真实纵向闭环）
- **当前状态**: M0 已完成并验证，进入 M1 实施
- **最后更新**: 2026-12-16

## 里程碑进度总览

| 里程碑 | 范围 | 状态 | 证据位置 |
|---|---|---|---|
| M0 | Kernel 原型（11 Hook、Order、Action、Context、SSE 逐级 EOF、安全门禁、热更新、RequestCostPredictor） | **已完成并验证** | [m0.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/m0.md) |
| M1 | 最小真实纵向闭环（OpenAI-compatible、鉴权授权、模型映射、外发持久化门禁、基础观测与管理 API） | 进行中 | `docs/evidence/m1.md`（待生成） |
| M2 | 完整 P0 治理（第二种原生 Provider、PG/Redis 共享额度与崩溃恢复、熔断健康、配置发布回滚） | 未开始 | - |
| M3 | P1 特色能力（SecretGuard、Auto Model、Task Interrupt、缓存指标、灰度与 Eval） | 未开始 | - |
| M4 | Web 管理端（8 类页面 + 浏览器验证）、K8s 双副本、性能/安全/故障报告与最终交付 | 未开始 | - |

## M0 已验证要点

- `go test -race -v -count=1 ./...`：18 项测试全部 PASS，0 skipped（`internal/core`: 2、`internal/components`: 1、`internal/kernel`: 15）。
- V3 变异自检：注入 `FlushEOF` 跳过下游级缺陷后，SSE 级联与防绕过测试立即失败；恢复后全绿。
- V4 真实二进制 E2E：`./bin/gateway` 在 `127.0.0.1:18080` 通过 8 项实时 HTTP/SSE 验收。

## 已知阻塞与待验证条件（来自 `OPEN_QUESTIONS.md`）

- 真实模型供应商、协议与安全凭证：未获人类授权前不发起真实付费调用，M1 使用真实 `OpenAIProvider` 协议适配器对本地可控 HTTP 端点完成全协议联调。
- 自研 Agent 外部客户端、SecretGuard 真实接口、生产 SLA 基准：待外部依赖就绪后验证。

## 下一步行动

1. 实现 M1 持久化计量门禁（`AttemptLedger` / `FileLedger` + Kernel 外发前落盘阻塞）、`OpenAIProvider`、`router_catalog`、RBAC 管理 API 与 Prometheus `/metrics`。
