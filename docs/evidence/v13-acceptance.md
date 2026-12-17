# LLM Gateway v1.3 验收证据清单（A13-01 ~ A13-09）

- **基准基线 Commit**: `5cffae79f8292b81ce76c8404642c88f47d027a3`（原始数据见 [v13-baseline-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v13-baseline-raw.txt)）
- **验证环境**: `go1.24.3 darwin/arm64` · Apple M4 Pro (14 cores) · 本地 PostgreSQL 14.18 (`127.0.0.1:55432`) & Redis 8.0.1 (`127.0.0.1:56379`)
- **全量回归证据**: [v13-full-test-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v13-full-test-raw.txt)（`./scripts/run-m2-tests.sh` 17 测试包全过，`0` 失败、`0` 跳过）
- **压测原始证据**: [v13-bench-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v13-bench-raw.txt)

## 1. A13-01 ~ A13-09 逐项验收结果

| 验收项 | 覆盖能力与设计决策 | 验证测试 / 命令 | 实际观测结果 | 状态 |
| --- | --- | --- | --- | --- |
| **A13-01** | **D69 增量快照编译与子快照复用**：单 Key / 模型权重 / 单 Pipeline 变更分别仅重建受影响子快照，跨模块失效引用拒绝并保留现网快照 | `TestIncrementalSnapshotSubReuseSharedWorkerAndLifecycleA13_01_02` ([v13_acceptance_test.go](file:///Users/lelin/antigravity/llm-gateway/internal/v12test/v13_acceptance_test.go)) | Key 新增复用 `Models/Routing/Quota/Pipelines`；模型权重变更加载进 `ModelCatalog` 且 `Identity/Pipelines` 复用；非法 `Pipeline` 引用拦截且保留 `o2-v4-quota` | **PASS** |
| **A13-02** | **D69 共享 Worker 原子引用计数与生命周期**：未变更 Pipeline 复用同 PID Worker（`restarts=0`），并发 JSON+SSE 连续重载 + 回滚 + 紧急吊销 Key（`401`）零错 | `TestIncrementalSnapshotSubReuseSharedWorkerAndLifecycleA13_01_02` | 6 路并发 JSON+SSE 下连续 6 次重载 `ok>0 fail=0`，`echo_guard` PID 全程不变；吊销 `k-rev` 后返回 `401` | **PASS** |
| **A13-03** | **D69 万级~十万级配置编译扩展性** | `go run ./cmd/bench-v13` Part C ([bench-v13/main.go](file:///Users/lelin/antigravity/llm-gateway/cmd/bench-v13/main.go)) | `1k`: `keyInc=791µs` / `modelInc=489µs`；`10k`: `keyInc=4.587ms` / `modelInc=2.943ms`；`100k`: `cold=51.686ms` -> `keyInc=37.898ms` / `modelInc=28.088ms` / `pipeInc=23.023ms`，全档位 `workerRestarts=0 pidMatch=true` | **PASS** |
| **A13-04** | **D70 Handler 级字段声明与运行时最小投影**：`WithFields` / `WithOptionalFields` 编译 `Declared ∩ ManifestAllowed ∩ HookLegalMask`；非法/缺失必填字段拒绝，可选字段优雅裁剪；metadata-only 线帧不带 `Messages`/`RawData`；`secret_guard_worker` 不可绕过 | `TestHandlerFieldProjectionA13_04` ([v13_ipc_test.go](file:///Users/lelin/antigravity/llm-gateway/internal/worker/v13_ipc_test.go)) + `TestHandlerProjectionAndSecretGuardNotBypassedA13_04` | metadata-only 线帧断言不含 `SUPER_SECRET_USER_PROMPT` 与 `raw_data`；含秘密请求被 `secret_guard_worker` 返回 `403` | **PASS** |
| **A13-05** | **D71 v2 混合二进制帧与畸形故障注入**：16B `'LG'` 帧头保留，v2 Payload 无 Base64 膨胀且逐比特保真全 `0x00..0xff`；越界/截断/尾随垃圾/溢出/未知及重复段类型/超 4MiB 均洁净报错不崩溃 | `TestV2HybridBinaryFramingAndFaultInjectionA13_05` + **V3 变异自检** | 32KiB 二进制包体无 Base64 膨胀；10 类畸形注入全拒；V3 临时注释 `SliceV2Segments` 总长校验后测试转红 (`v13_ipc_test.go:311`)，恢复后 `-race` 转绿 | **PASS** |
| **A13-06** | **D71/v1.3 请求级序列化复用与 v1/v2 混跑平滑升降级**：4 读者命中复用 `MarshalCount=1 CacheHits=3`，改写内容立即失效重建，并发多租户 `-race` 零串扰；`sdk_protocol` `"1"` 与 `"2"` 同流水线混跑及 `v1 -> v2 -> v1` 在线回滚零错 | `TestRequestEncodeCacheReuseInvalidationAndIsolationA13_06` + `TestMixedV1V2CompatReloadAndRollbackA13_05_06` | `MarshalCount=1, CacheHits=3` -> 改写后 `MarshalCount=2` -> `ClearEncodeCache` 归零；`v1->v2->v1` 在线热切换并发错误 `0` | **PASS** |
| **A13-07** | **D72 多平台 ZIP 清单、确定性配置与副本恢复/CAS**：`platforms` 多平台校验、`checksums.sha256`、`default_config` 校验与 `Schema -> Bundle -> Instance` 合并；不可变 Digest 冲突拒绝、CAS 版本冲突拒绝与空目录重建恢复 | `TestMultiArchManifestBundledDefaultsAndDeterministicResolveA13_07` + `TestMultiReplicaBundleRecoveryAndCASConflictA13_07` + `./scripts/build-component-multiarch.sh` | `build-component-multiarch.sh` 打包 `linux/amd64,linux/arm64,darwin/arm64` 3 平台并完成 `compctl verify -cross`；冲突覆盖返回 `ErrImmutableArtifactConflict`；过期版本返回 `ErrRevisionConflict` | **PASS** |
| **A13-08** | **渐进式消融压测与多 Worker 扩展验证** | `go run ./cmd/bench-v13` -> [v13-bench-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v13-bench-raw.txt) | 5 读者 `1MiB` 场景 `p50` `56.0ms -> 15.2ms` (-72.9%)、分配 `-43.2%`、`marshals` `-90%`；20-Worker `100KiB` HTTP 从 `108.2 RPS` 提升至 `198.9`（读取请求体）及 `1101.9`（仅读元数据，`10.2x`）；100 路并发 SSE `errs=0` | **PASS** |
| **A13-09** | **全量历史回归与新门禁无回归 + 存活进程验证** | `./scripts/run-m2-tests.sh` + `curl /api/v1/health /readyz` | 17 个 `-race` 测试包全部 PASS，0 失败，0 跳过；本地 `127.0.0.1:18080` 实机 `/api/v1/health` 与 `/readyz` 均返回 OK/ready | **PASS** |

## 2. 诚实外部环境边界声明（未以 Mock 冒充生产）

以下项受当前本地 macOS (`darwin/arm64`) 单机环境所限，明确标注未执行实机验证边界：
1. **跨架构 Linux 目标节点实机拉起 Worker**：`compctl pack -platforms linux/amd64,linux/arm64,darwin/arm64` 与 `compctl verify -cross` 已验证 3 平台二进制打包及全部 SHA-256/Schema/Manifest 校验；实际 OS 执行仅在宿主 `darwin/arm64` 完成，Linux 容器节点实机拉起待进入 Linux CI/K8s 环境验证。
2. **真实 Kubernetes 2-Pod 集群与目标 Pod 规格（`4 vCPU / 8 GiB`）15 分钟稳态压测**：当前环境未安装 `kubectl`/`kind`/`helm`，已完成 PG+Redis 状态同步、不可变制品/CAS 冲突、`deploy/` K8s 清单结构测试及本地高并发/SSE 压测；真实多 Pod K8s 滚动升级与 15 分钟 Pod 稳态留待集群就绪后执行。
3. **真实商业模型供应商密钥调用**：未发生未授权付费外调，所有推理链路均通过本地可控 Mock 上游验证。
