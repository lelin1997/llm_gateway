# LLM Gateway v1.2 安全与故障注入报告

## 1. 安全控制点与实测证据

| 安全域 | 机制实现 | 验证测试 | 结论 |
| --- | --- | --- | --- |
| **ZIP 包供应链安全门禁** | 拒绝 `..` / `/` / `\` 非法路径、symlink、非普通文件、zip bomb 超限、非法 `sdk_protocol`、篡改 `sha256`、缺失/非法 Schema；强制 `Upload` → `platform_admin Approve` → `Install`（真实 Worker UDS 握手匹配） | `TestMaliciousAndInvalidZIPSecurityGatesA12_02` + V3 变异自检（注释 symlink 校验立即 FAIL，还原即 PASS） | **PASS** |
| **零部分生效（Zero-Partial）Hook Patch** | Master 对 Worker 返回的 `HookPatch` 按 SPEC Hook 写权限矩阵校验，任一非法写入整包拒绝、绝不半生效 | `TestWorkerUDSIPCConcurrencyCancelPatchAndStreamingSSE` | **PASS** |
| **反向 RPC 能力与跨租户隔离** | 仅允许调用已授权 `ApprovedResource`，Master 通过 `SafeTransport` 执行请求并拦截 SSRF/私网跃点；跨租户引用或越权 service 名直接拒绝 | `TestWorkerUDSIPCConcurrencyCancelPatchAndStreamingSSE`, `TestWorkerKillRecoveryFailClosedAndMasterRestartA12_06` | **PASS** |
| **UDS 套接字与工作目录权限** | Worker socket 目录 `0700`、socket `0600`、解压只读保护，macOS 下映射至紧凑 `/tmp/lgw-*` 路径 | `internal/worker/supervisor.go`, `internal/bundle/store.go` | **PASS** |
| **回滚防越权与 Key 吊销即时中断** | `/api/v1/config/rollback` 保留现行吊销密钥列表，吊销 API Key 时触发 `Engine.CancelByAPIKey` 立刻终止在途请求 | `TestReloadUpgradeConfigReuseRollbackAndUninstallA12_05`, `TestTwoReplicaConvergenceMixedVersionsQuotaAndRevokeA12_07` | **PASS** |
| **SSE 取消不触发 H09 EOF 绕过** | 客户端断连时丢弃未提交缓冲，跳过下游未审批的 `H09` 刷出，防止半截未校验内容外泄 | `TestWorkerUDSIPCConcurrencyCancelPatchAndStreamingSSE` | **PASS** |

## 2. 故障注入与恢复实测

1. **Worker 强杀（`SIGKILL`）与 fail-closed / fail-open 恢复**：`TestWorkerKillRecoveryFailClosedAndMasterRestartA12_06` 强制杀死运行中 Worker 进程，验证安全类节点进入 fail-closed、非阻断节点降级符合策略，且 `Supervisor` 在退避窗口内拉起新 Worker PID 并恢复服务。
2. **Nginx 式双代热替换（Dual-Generation Reload）**：`TestReloadUpgradeConfigReuseRollbackAndUninstallA12_05` 与 `cmd/bench-v12` Part D 验证新代 Worker 就绪并切换后优雅排空旧代，`8409` 并发请求零错误。
3. **Master 重启收敛**：重启新节点后依据本地 ZIP 持久化索引（`bundle.Store`）与共享状态仓库恢复已安装组件包与运行态 Worker。
4. **双副本同步故障与混跑额度守恒**：`TestTwoReplicaConvergenceMixedVersionsQuotaAndRevokeA12_07` 在 Replica B 注入拉取失败钩子制造 `rep-v2` / `rep-v1` 版本偏斜，验证 `/api/v1/replicas` 清晰暴露差异及失败原因，且混跑期间共享 Redis `rpm_limit=4` 严格命中 4 次；故障解除后 Replica B 自动收敛并各自维持独立 Worker PID，新 Replica C 在收敛前 `/readyz` 返回 `503`，收敛后返回 `200`。
