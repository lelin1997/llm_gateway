# LLM Gateway v1.3 安全审查与兼容性迁移报告

## 1. 安全不变量保持与增强验证

1. **Kernel / Component 职责边界零破坏**：
   - `D69` 增量快照编译（`internal/kernel/pipeline.go`）保留强制安全组件校验、`Hook Order` 编译以及全量跨模块引用校验（`validateSnapshotReferences`），非法候选配置在 `Reload` 阶段被原子拒绝且不影响线上请求 pinned snapshot。
   - `RouterCatalog`（`internal/components/router_catalog.go`）通过只读 `AttemptContext.ModelCatalog()` 动态合并全局模型路由，保持熔断器状态并严格走 Kernel `SetTarget` + `MandatoryGuard` 授权链路，未绕过任何访问控制。
2. **字段最小化投影 (`D70`) 不可降级安全门禁**：
   - `EffectiveMask = Declared ∩ ManifestAllowed ∩ HookLegalMask` 在 `Install` 与 Worker 启动握手里强制编译（[supervisor.go](file:///Users/lelin/antigravity/llm-gateway/internal/worker/supervisor.go)）；任何尝试在非合法 Hook 声明字段（如在 `H02` 请求 `FieldAttemptOutcome`）、未知字段或突破 `manifest.allowed_fields` 的必填声明均立即拒绝挂载。
   - `TestHandlerProjectionAndSecretGuardNotBypassedA13_04` 实测证明 `secret_guard_worker` 继续接收完整内容并拦截含密请求返回 HTTP `403`。
   - 为旧组件提供透明 `LegacyHookMask` 兼容路径，并在 `/api/v1/workers` 状态暴露 `legacy_projection: true` 便于逐步收敛。
3. **Wire v2 二进制帧边界与模糊畸形输入防御 (`D71`, V3 实证)**：
   - `DecodeV2Payload` / `SliceV2Segments`（[protocol.go](file:///Users/lelin/antigravity/llm-gateway/pkg/componentsdk/protocol.go)）强制校验证：最小长度 (`>= 4B`)、`metadataLen > 0`、`4 + metadataLen <= payloadLen`、载荷上限 `4 MiB`、段长度之和精确匹配尾长（无截断、无尾随垃圾、`uint64` 无溢出）及 `kind` 唯一合法性。
   - 已执行 **V3 变异自检**：人为放宽 `sum != uint64(len(rawTail))` 校验时 `TestV2HybridBinaryFramingAndFaultInjectionA13_05` 立即报红失败，恢复后全量 `-race` 恢复绿灯。
4. **请求级编码缓存与内容篡改一致性 (`A13-06`)**：
   - `RequestContext.EncodeCache`（[context.go](file:///Users/lelin/antigravity/llm-gateway/internal/kernel/context.go)）使用独立 `encodeMu` 互斥、单条 `<= 4 MiB`、总容量上限 `16` 条 / `8 MiB`，键绑定 `(Kind, Mask, ContentRevision, NativeRevision, WireVer)`；在 `H02` 调用 `SetLogicalRequest` 或 `H11` 调用 `SetNativeBody` 时修订号自增自动失效缓存，并在 `H10` 与 `Cancel` 时立刻释放切片，零跨租户串联与内存滞留。
5. **多平台制品不可变性与并发 CAS 保护 (`D72`)**：
   - `replica.PGStateStore` / `MemoryStateStore`（[store.go](file:///Users/lelin/antigravity/llm-gateway/internal/replica/store.go)）对同 `(package_id, version)` 写入不同 `package_digest` 返回 `ErrImmutableArtifactConflict`；`PublishDesiredRevisionCAS` 对过期修订返回 `ErrRevisionConflict`；多平台 ZIP 校验 `checksums.sha256`、`default_config` Schema 合法性与 `allowed_fields` 范围。

## 2. 协议迁移与无损回滚兼容矩阵 (`A13-05`, `A13-06`)

| 场景 | Master 行为 | Worker 行为 | 实测结论 |
| --- | --- | --- | --- |
| 新 Master + 旧 `sdk_protocol: "1"` Worker | 握手下发 `--protocol 1` | 返回 `ProtocolVersion: "1"`，纯 JSON+Base64 | 与 `v2` Worker 同 Pipeline 混跑正常（`TestMixedV1V2CompatReloadAndRollbackA13_05_06`） |
| 新 Master + 新 `sdk_protocol: "2"` Worker | 握手协商 `["2", "1"]` | 锁定 `WireVersion2`，启用混合二进制帧 | 消除 33% Base64 膨胀及反复 `Marshal` 开销 |
| 运行时热升级/回滚 `v1 -> v2 -> v1` | 并发流量下双代无缝切换 | 老代 drain 退出，回滚立即恢复 `"1"` | 并发请求错误率为 `0` |
| 不带 `WithFields` 声明的旧 Worker | 自动标定 `LegacyHookMask` + `legacy_projection: true` | 无感知运行 | 零破坏现有 `v1.2` 包与测试 |
