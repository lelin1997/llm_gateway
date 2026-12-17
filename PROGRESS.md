# LLM Gateway — 工程进度检查点（v1.1 – v1.5）

- **当前里程碑**: **v1.4（组件可观测体系 D73–D80 / A14-01–09）+ v1.5（组件自描述与通用展示 D81–D83 / A15-01–06）** 全部工程开发、本地实机验证、浏览器 E2E、性能压测与全量 PG+Redis `-race` 回归已完成（保留外部受限边界声明）
- **最后更新**: 2026-12-17

## v1.4 + v1.5 增量进度总览（D73–D83 / A14-01–09 & A15-01–06）

| 阶段 / 验收组 | 范围 | 状态 | 证据位置 |
| --- | --- | --- | --- |
| **Phase 1 (Core & Telemetry)** | `observability_spec.go` 描述符与 XSS/JSONPath/基数校验门禁；`internal/telemetry` 双层 `GatewayTrace` + 组件 `Log/Span/Metric/ScopedState CAS/Descriptor` + `PGStore` 隔离连接池（`MaxOpenConns=6`）+ 有界异步 `Ingester`（`batch_id` 去重、失败降级与重试） | **已完成并验证** | [v14-v15-acceptance.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v14-v15-acceptance.md) |
| **Phase 2 (SDK & IPC & Kernel)** | `MuxConn` 双优先级发送通道、`FrameTelemetryBatch(16)` / `FrameStateReq(17)/Resp(18)`、能力协商门禁、`ctx.Log/Trace/Metrics/Stats/State/SetLogicalModel/GroupIDs`、Master 强归因与 Invocation TTL 注册表、H03 目录安全授权、`stdioTelemetryWriter` + `worker_lifecycle` | **已完成并验证** | [IPC_PROTOCOL.md](file:///Users/lelin/antigravity/llm-gateway/docs/IPC_PROTOCOL.md), [COMPONENT_SDK.md](file:///Users/lelin/antigravity/llm-gateway/docs/COMPONENT_SDK.md) |
| **Phase 3 (Admin Query APIs)** | `/api/v1/traces`, `/api/v1/traces/detail`, `/api/v1/components/{logs,traces,metrics,dashboard}`, `/api/v1/telemetry/diagnostics`；严格 RBAC / 跨租户隔离、`x-secret-ref` 与敏感状态字段过滤、7 类 Widget 只读服务端解析 | **已完成并验证（含 V3 变异自检）** | [observability_api_test.go](file:///Users/lelin/antigravity/llm-gateway/internal/admin/observability_api_test.go) |
| **Phase 4 (Generic Web UI)** | 零组件专用 JS 代码的通用 3 Tab 组件详情抽屉（`配置`/`组件日志`+内部 Span 下钻/`运营统计` 7 类 SVG/`<progress>` Widget），Traces 双层视图（网关 Hook 边界 vs 授权组件内部细节）；Chromium 实机验证 0 error/CSP 违规 | **已完成并验证** | [final_step_53.png](file:///Users/lelin/.gemini/antigravity/brain/d20a8e6d-b838-4963-9b83-023b55a17bc0/browser_evidence/fcc8dbea-bdcf-4a2c-9724-9f0cf0e69184/final_step_53.png) |
| **Phase 5 (Example, Bench & Full Regression)** | `canary_router_worker` 参考 ZIP + 外部动态 `stranger_scorer` 未见 ZIP；`cmd/bench-v14` 开关对比/UI 轮询/SSE 压测；`./scripts/run-m2-tests.sh` 18 包全量 `-race` + PG + Redis（0 FAIL / 0 SKIP）；`DESIGN_CANARY_ROLLOUT.md` 复审修订 | **已完成并验证** | [v14-v15-bench-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v14-v15-bench-raw.txt), [v14-v15-full-test-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v14-v15-full-test-raw.txt) |
| **Route B Canary Rollout (Multi-Rule Plan 1)** | 单 `canary_router_worker` 多模型 `rules[]` 透传默认路由（去 `baseline_target`）+ 4 策略 + 3 种推进节奏（`step_interval`/`custom_steps`/`linear_duration`）+ 通用 `object[]` Schema 卡片表单 + 按模型独立 Rollout 控制与故障隔离；Chromium 0 error E2E & 全量 PG+Redis `-race` 回归通过 | **已完成并验证** | [DESIGN_CANARY_ROLLOUT.md](file:///Users/lelin/antigravity/llm-gateway/docs/DESIGN_CANARY_ROLLOUT.md), [canary-multirule-full-test-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/canary-multirule-full-test-raw.txt), [final_step_24.png](file:///Users/lelin/.gemini/antigravity/brain/d20a8e6d-b838-4963-9b83-023b55a17bc0/browser_evidence/0136b390-ec13-4134-bbfd-2ae06b56e648/final_step_24.png) |

## 历史里程碑（v1.1 + v1.2 + v1.3）

- **v1.1 (M0–M4)**：Kernel 11 Hooks、OpenAI/Anthropic 协议栈、AES-GCM 凭证、PG+Redis 双副本配额、P1 组件与 10/10 Eval、Web Console 浏览器实测。
- **v1.2 (T01–T05)**：Standalone Go Worker UDS IPC、`pkg/componentsdk`、ZIP 安全门禁与审批安装、JSON Schema 动态表单、`secret_guard_worker`、PG+Redis 副本收敛与全量回归。
- **v1.3 (O0–O5 / A13-01–09)**：5 级增量快照编译、Handler 级字段裁剪、`WithFields`、v2 混合二进制帧去 Base64、请求级序列化复用与多平台 Manifest/默认值。

## 外部受限与未在当前宿主机执行边界

1. **真实商业模型供应商凭证与付费调用**：未获人类授权前不执行外部付费请求。
2. **跨架构 Linux 目标节点实机拉起与 Kubernetes 2-Pod `4 vCPU / 8 GiB` 15 分钟稳态压测**：当前 macOS (`darwin/arm64`) 无 `kubectl`/`kind`/Linux 容器运行时，已完成 3 平台交叉编译、本地双副本 + 真实 PostgreSQL 14.18 & Redis 8.0.1 `-race` 全量验证及 `127.0.0.1:18080` 存活实测；K8s 多 Pod 长时间 soak 待集群就绪后补测。
