# LLM Gateway v1.4 + v1.5 验收证据矩阵（A14-01–09 & A15-01–06）

- **环境**: macOS (`darwin/arm64`, 14 CPU), Go `go1.24.3`, PostgreSQL `14.18` (`TEST_PG_DSN`), Redis `8.0.1` (`TEST_REDIS_ADDR`)
- **全量回归证据**: [v14-v15-full-test-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v14-v15-full-test-raw.txt)（`./scripts/run-m2-tests.sh`，18 个测试包全部 `PASS`，`0 FAIL` / `0 SKIP`，含 `TestPGStoreIfConfigured` 实库验证）
- **性能压测证据**: [v14-v15-bench-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v14-v15-bench-raw.txt)

| 验收项 | 验证目标 | 自动化测试 / 实机证据 | 结果 |
| --- | --- | --- | --- |
| **A14-01** | 网关 Trace 仅记录边界，组件内 Trace/Log 按 `trace_id`/`invocation_id` 下钻、PID/代次归因 | `TestV14V15_A14_01_02_03_CanaryRouterUnseenZIPAndReadOnlyDashboard` + Web UI `请求全链路时间线` | **PASS** |
| **A14-02** | 第三方未见独立 ZIP 无需修改网关即可入库并呈现指标/状态/历史 `no_data` 兼容 | `buildUnseenExternalWorkerZIP("stranger_scorer")` + `echo_guard` v1.3 兼容验证 | **PASS** |
| **A14-03** | 只读查询与 Dashboard 刷新零副作用、零 Reload；卸载/历史版本可查 | `TestAdminObservabilityRBACTenantIsolationAndDashboardWidgets` + `canary_router_worker@0.9.0` 历史版本查询 + Web `刷新统计 (只读)` | **PASS** |
| **A14-04** | 多副本 `batch_id` 去重、Counter 累加、Gauge avg/per_replica（不误加）、Histogram 分桶合并 | `TestV14V15_A14_04_MultiReplicaDedupGaugeHistogramAndStateCASRestart` + `TestPGStoreIfConfigured` | **PASS** |
| **A14-05** | 租户隔离、`tenant_admin` 越权返回 403、敏感词与 `x-secret-ref` 脱敏、高基数标签/NaN/Inf 拒收 | `TestAdminObservability...` + `TestValidateComponentDescriptors...` + V3 变异自检 | **PASS** |
| **A14-06** | 慢查询/PG 故障/满队列不阻塞业务请求；Reload/优雅停机可控 Drain | `TestV14V15_A14_05_06_07_A15_05_CapabilitiesFaultsCandidateAndDrain` (`SetFlushFaultHook`) + `TestMemoryStoreAndIngester` | **PASS** |
| **A14-07** | Worker 崩溃与 `worker_stdio` / `worker_lifecycle` 日志采集归因（仅 `platform_admin` 可见） | `TestV14V15_A14_01_02_03...` (`worker_stdio` 拦截校验) + `TestAdminObservability...` | **PASS** |
| **A14-08** | 遥测开关性能对比 + UI 并发轮询 + SSE 并发流零泄漏压测 | `cmd/bench-v14` -> [v14-v15-bench-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v14-v15-bench-raw.txt) | **PASS** |
| **A14-09** | 历史 v1.1/v1.2/v1.3 与 v1.4/v1.5 全量 `-race` 回归 | `./scripts/run-m2-tests.sh` -> 18 包全绿（0 FAIL / 0 SKIP） | **PASS** |
| **A15-01** | `capabilities` 握手协商门禁，缺能力/未声明 `state_views` 启动或调用 fail-closed 拒绝 | `TestV14V15_A14_05_06_07...` (`future_unknown_cap@9`) + `internal/worker` UDS 门禁测试 | **PASS** |
| **A15-02** | 第三方组件只改 `manifest.yaml` 即自动渲染 7 类 Widget，XSS/JSONPath/`$.` 被拒绝 | `canary_router_worker` 7 Widget + `stranger_scorer` + `TestValidateComponentDescriptors...` | **PASS** |
| **A15-03** | `StateViews` 非法字段/`secret: true` 阻断，租户管理员无权读取平台级状态或跨租户状态 | `TestAdminObservability...` + `observability_api_test.go` | **PASS** |
| **A15-04** | `ScopedState` 乐观并发 CAS（`revision` 递增、`ErrStateRevisionConflict` 拒绝覆盖、重启保留） | `TestV14V15_A14_04...` + `TestPGStoreIfConfigured` | **PASS** |
| **A15-05** | `candidate` Worker 初始化失败保留现役代次，同时保留诊断日志（`include_candidate=true`） | `TestV14V15_A14_05_06_07...` (`fail_init` 重载失败不破坏 `rel-fault-1`) | **PASS** |
| **A15-06** | Dashboard 与 Trace 真实 Chromium 控制台实操验证，0 console/page/CSP 错误 | `browser` 子代理实机验证 [final_step_53.png](file:///Users/lelin/.gemini/antigravity/brain/d20a8e6d-b838-4963-9b83-023b55a17bc0/browser_evidence/fcc8dbea-bdcf-4a2c-9724-9f0cf0e69184/final_step_53.png) | **PASS** |

## V3 变异自检记录

1. **注入点**: 在 [observability_api.go](file:///Users/lelin/antigravity/llm-gateway/internal/admin/observability_api.go) `resolveObsScope` 中临时放行 `tenant_admin` 的跨租户 `requestedTenant`。
2. **预期失败 (RED)**: 执行 `go test -race -v ./internal/admin -run TestAdminObservability` -> `FAIL`（`observability_api_test.go:236: t1admin querying t2 traces = 200, want 403`）。
3. **恢复验证 (GREEN)**: 立即恢复强跨租户拒绝条件并复测 -> `PASS`（`ok llm-gateway/internal/admin 1.289s`）。

## 外部环境未实测边界声明

- 真实商业模型供应商凭证及收费 API 调用未执行（无外部授权）。
- Kubernetes 2-Pod `4 vCPU / 8 GiB` 15 分钟长时间稳态 soak 与跨架构 Linux 容器拉起受限于当前 macOS (`darwin/arm64`) 无 `kubectl`/`kind`/Linux 容器节点，待容器集群环境就绪后补测。
