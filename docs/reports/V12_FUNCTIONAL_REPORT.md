# LLM Gateway v1.2 功能交付报告

## 1. 增量架构总览（严守冻结约束）

v1.2 在完全保留 v1.1 内核职责与所有已有组件（不引入共享内存、不建设独立组件微服务、不推倒重来 Kernel）的前提下，实现了从**静态内置组件**到**可插拔 ZIP 组件包 + 独立本地 Worker 进程 + 多副本配置收敛 + Schema 通用 Web 控制台**的增量升级：

| 模块 | 新增/升级实现文件 | 核心能力 |
| --- | --- | --- |
| **公开 Component SDK & UDS IPC** | `pkg/componentsdk/{protocol.go,transport.go,sdk.go}` | 16 字节二进制分帧协议（`sdk_protocol: "1"`）、单 `Write()` 合并发帧、`MaxFramePayloadBytes = 4 MiB`、11 Hooks、`HookPatch`、本地请求/流状态桶、反向 Core RPC（`approved_detector_call`、`inc_metric`、`record_audit`） |
| **Worker 监管与内核适配器** | `internal/worker/{supervisor.go,ipc_client.go,adapter.go}` | Worker 进程孵化与句柄管理、`/tmp/lgw-*` 短路径适配 macOS `sun_path` 限制、异步重连与退避、握手探活、0-partial Patch 校验、取消传播与 SSE H08/H09 级联 |
| **组件 ZIP 包仓库与 CLI** | `internal/bundle/{manifest.go,store.go}`, `cmd/compctl/main.go` | ZIP 安全校验门（防穿越/symlink/zip bomb/篡改 sha256/协议错配）、Upload → Approve → UDS Install 两段式治理、依赖引用防误删 |
| **版本化注册与引用分离** | `internal/core/schema.go`, `internal/kernel/{component.go,pipeline.go,engine.go}` | `RegisterVersioned`/`UnregisterVersion`、`ComponentInstances` 与 `ComponentRefs` 分离、配置复用校验、`CancelByAPIKey` 紧急吊销中断 |
| **JSON Schema 与受信外部资源** | `internal/core/jsonschema.go`, `internal/resources/registry.go` | 标准 JSON Schema 校验/默认值注入、租户授权 `ApprovedResource` 目录与 SSRF 安全客户端联动 |
| **多副本状态与收敛控制面** | `internal/replica/{store.go,reconciler.go}`, `internal/admin/admin.go`, `cmd/gateway/main.go` | PG 14.18 (`pg_advisory_lock(784122)`) / Memory 期望配置与制品分发、`Reconciler` 摘要校验与双代切换、`/readyz` 就绪门、`/api/v1/packages*`、`/api/v1/workers`、`/api/v1/resources*`、`/api/v1/replicas` |
| **Web Console v1.2** | `internal/web/static/{app.js,styles.css}` | 通用 JSON Schema 表单渲染器（嵌套对象、数组、`x-resource-type`、`x-secret-ref`、`x-visible-when`、可视化/JSON 双向同步）、组件中心 4 标签页、受信外部资源管理、多副本收敛视图 |
| **示例 Worker 组件** | `examples/components/{echo_guard,secret_guard_worker,sse_buf_worker,noop_bench_worker}` | 全部仅依赖 `pkg/componentsdk` 编译为独立可执行 Worker |

## 2. 管理控制面与 CLI 兼容说明

- v1.1 原有内嵌组件（`mandatory_guard`、`router_basic`、`router_catalog`、`model_rate_limit`、`quota_guard`、`secret_guard`、`auto_model`、`task_interrupt`、`cache_metrics`、`traffic_canary` 等）保留向后兼容，可与外部 Worker 组件混排在同一 Pipeline 中。
- `compctl pack` / `compctl verify` 提供离线开发自测与自动化 ZIP 校验打包。
- 回滚 (`POST /api/v1/config/rollback`) 保留被吊销 API Key 状态并主动终止在途违规请求，避免历史快照覆盖安全吊销决策。
