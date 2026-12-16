# LLM Gateway v1.2 验收证据记录（A12-01 – A12-09）

## 1. 全量回归与自动化测试证明

- **全量 PG 14.18 + Redis 8.0.1 + `-race` 回归命令**：`./scripts/run-m2-tests.sh`
- **原始日志**：[v12-full-test-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v12-full-test-raw.txt)
- **汇总结果**：**`17/17` 有测试文件的包全部 PASS，`PASS_COUNT=46`，`SKIP_COUNT=0`，`FAIL_COUNT=0`，Exit Code `0`**（含 `deploy`, `admin`, `bundle`, `components`, `config`, `core`, `crypto`, `eval`, `fault`, `health`, `kernel`, `metering`, `provider`, `quota`, `v12test`, `web`, `worker`）。

## 2. 逐项验收对照矩阵（A12-01 – A12-09）

| 验收项 | 目标能力 | 实测路径与测试/命令 | 真实结果 |
| --- | --- | --- | --- |
| **A12-01** | ZIP 包上传 → 审批 → UDS 握手安装 → 多实例挂载与 Order 排序 | `TestUnseenZIPComponentUploadApproveInstallTwoInstancesAndOrderA12_01` (`internal/bundle`) + Chromium 浏览器上传 `echo_guard-1.0.0.zip` 实测 | **PASS**（双实例共存 `echo-1`/`echo-2`，`H01/H02/H08/H09/H10` 与 `RequiresBefore` 生效） |
| **A12-02** | ZIP 恶意包安全门禁（路径穿越 / symlink / 假扩展名 / zip bomb / 伪造 sha256 / 错误 `sdk_protocol` / 缺 schema） | `TestMaliciousAndInvalidZIPSecurityGatesA12_02` (`internal/bundle`) + V3 变异自检 | **PASS**（恶意/残缺包 100% 拒绝） |
| **A12-03** | 标准 JSON Schema 校验、默认值填充、Web 通用表单自动渲染、`x-resource-type` / `x-secret-ref` 联动 | `internal/core/jsonschema_test.go` + Live Chromium 浏览器实测 `echo_guard` 8 字段自动渲染与抽屉编辑 | **PASS**（0 console/page error） |
| **A12-04** | Worker 独立进程 UDS 多路复用、24 并发、取消传播、零部分非法 Patch、反向 RPC 租户隔离、多 SSE H08/H09 级联 | `TestWorkerUDSIPCConcurrencyCancelPatchAndStreamingSSE` (`internal/worker`) | **PASS**（4.98s on `-race`） |
| **A12-05** | 同版/跨版配置复用、Nginx 式双代 Worker Reload、非挂载拒绝、依赖阻塞卸载、回滚保留 Key 吊销且 `CancelByAPIKey` 立即中断 | `TestReloadUpgradeConfigReuseRollbackAndUninstallA12_05` (`internal/v12test`) | **PASS** |
| **A12-06** | Worker SIGKILL fail-closed/fail-open 与恢复、`ApprovedResource` SSRF 拦截、Master 重启恢复、`/readyz` 与 `/api/v1/workers` 状态观测 | `TestWorkerKillRecoveryFailClosedAndMasterRestartA12_06` (`internal/v12test`) | **PASS** |
| **A12-07** | 双副本（PG+Redis）配置同步、故障制造版本错位可观测、混跑共享额度不放大、自愈后 `/readyz=200` 与独立 Worker PID | `TestTwoReplicaConvergenceMixedVersionsQuotaAndRevokeA12_07` (`internal/v12test`, 真实 PG 14.18 + Redis 8.0.1) | **PASS**（`okCount==4` 共享额度精确命中） |
| **A12-08** | UDS IPC 吞吐、P50/P99、SSE 并发流、Payload 阶梯及双代 Reload 开销压测 | `go run ./cmd/bench-v12 -json-reqs 1000 -json-conc 32 -sse-streams 200 -sse-events 30` -> [v12-bench-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v12-bench-raw.txt) | **本地爆发实测 PASS（见 [V12_PERFORMANCE_REPORT.md](file:///Users/lelin/antigravity/llm-gateway/docs/reports/V12_PERFORMANCE_REPORT.md) 外部 15 分钟 K8s Pod 压测边界标注）** |
| **A12-09** | `secret_guard_worker` 与 `echo_guard` / `sse_buf_worker` / `noop_bench_worker` 独立 SDK 实现 | `examples/components/` + 编译打包与实机运行验证 | **PASS** |

## 3. Web Console 真实浏览器端到端实测记录（1440×900 Chromium）

1. 上传打包生成的 `echo_guard-1.0.0.zip` -> 执行审批 (`Approve`) -> 安装 (`POST /api/v1/packages/install` HTTP 200，触发 UDS 握手探测)。
2. 前端 `组件中心` 自动解析 `config.schema.json` 并渲染全部 8 个配置字段及 `可视化表单 / 高级 JSON` 双向切换；挂载实例 `echo-ui-e2e`。
3. `Worker 运行态` 标签实时展示运行中 OS Worker（实测 PID `23778`，状态 `ready`，挂载实例数 `1`）。
4. `测试台 (Playground)` 发送含 `ECHO_BLOCK` 请求触发 HTTP `403`（`blocked by echo_guard tag: ECHO_BLOCK`）。
5. 卸载实例与组件包均清理成功，全流程 `0` console error / page error。

## 4. `loop-workflow` V3 变异自检证明

- **变异点**：临时注释 `internal/bundle/store.go` 中 `validateZipEntryMeta` 的 `os.ModeSymlink` 拒绝检查。
- **红色失败验证**：执行 `go test -v -run TestMaliciousAndInvalidZIPSecurityGatesA12_02 ./internal/bundle/...` -> **Exit Code 1 FAIL**（`bundle_test.go:126: expected symlink entry rejected`）。
- **恢复与绿色复验**：立即还原检查后重新执行相同测试 -> **Exit Code 0 PASS**（`1.24s`）。

## 5. 外部依赖与未在本机覆盖项（诚实边界）

- 本机未安装 `kubectl`/`kind`/Kubernetes 集群，因此真实 Kubernetes 2-Pod `kubectl apply` 联调与目标 `4 vCPU / 8 GiB` Pod 上连续 15 分钟稳态压测属于**外部环境阻塞**，已在双副本真实 PG+Redis 进程与本地 `bench-v12` 实测之上诚实标注。
- 真实付费商业大模型与企业级外部 SecretGuard 服务凭证仍属人工授权外部边界。
