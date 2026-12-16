# LLM Gateway v1.1 — 故障注入与多副本/K8s 验证报告

## 1. 故障注入验证（真实本地 PostgreSQL 14.18 + Redis 8.0.1）

测试位置：[fault_test.go](file:///Users/lelin/antigravity/llm-gateway/internal/fault/fault_test.go)、[redis_quota_test.go](file:///Users/lelin/antigravity/llm-gateway/internal/quota/redis_quota_test.go)、[pg_ledger_test.go](file:///Users/lelin/antigravity/llm-gateway/internal/metering/pg_ledger_test.go)、[kernel_test.go](file:///Users/lelin/antigravity/llm-gateway/internal/kernel/kernel_test.go)。

| 故障场景 | 注入方法 | 预期与实际结果 | 状态 |
|---|---|---|---|
| **上游 429 / 5xx** | Mock 上游返回 429 / 503 | 有界重试并切换 Fallback 通道，最终 200；H06 执行 2 次、H10 执行 1 次 | **PASS** |
| **连接/TTFB 超时** | 上游延迟 400ms > `TTFBTimeout=120ms` | 返回 `504 UPSTREAM_TIMEOUT`；PG 账本标记不确定态 | **PASS** |
| **DNS 解析失败** | 请求 `http://nonexistent.invalid.local` | 返回 `502 UPSTREAM_ERROR`，无协程/连接泄漏 | **PASS** |
| **流式提交后断流** | 上游发送首帧后注入非法 JSON 帧 | **禁止透明重试**，按 SSE `event: error` 协议终止；不执行 H09 正常 EOF 放行 | **PASS** |
| **组件 Panic 隔离** | 在 H02 / H06 / H10 注入 `panic()` | H02 panic 转 500 安全响应；H06/H10 panic 不跳过后续清理处理器 | **PASS** |
| **客户端取消 / 慢读** | 流式传输中途 `context.Cancel` | 立即终止并丢弃未审核缓冲，不触发 H09 放行，TaskInterrupt 协程零泄漏 | **PASS** |
| **Redis 故障** | 关闭 Redis 客户端模拟连接断开 | `quota_guard` **fail-closed (503)**，上游收到 0 次请求 | **PASS** |
| **PostgreSQL 故障 / 崩溃** | `InjectIntentError` 模拟落盘失败；未结算记录重启恢复 | 落盘失败阻断外发（0 次上游调用）；重启 `RecoverOnStartup` 转为 `pending_reconcile`（`usage_unknown=true`），幂等结算不重复扣减 | **PASS** |

## 2. 多副本一致性与控制面/数据面分离验证

1. **双副本全局额度原子性（两独立进程 + 真实 PG/Redis）**:
   - 测试与实机 E2E 启动两个独立网关实例共同连接同一 PostgreSQL 与 Redis。
   - 并发限流（`concurrency_limit=2`）严格限制跨副本同时在途数 `<= 2`；全局 `rpm_limit=3` / `5` 不随副本数翻倍；TTL 过期后死 Pod 租约自动回收。
2. **控制面故障有效期与 SSE 优雅排空（`TestFaultInjectionSuiteAgainstRealInfra`）**:
   - 模拟控制面（`admin.Handler`）停止服务后，数据面继续使用内存中固定的快照服务请求。
   - 在途慢 SSE 流期间调用 `srv.Shutdown(ctx)`，服务端等待在途 SSE 完整发送至 `[DONE]` 后才退出，无截断。

## 3. Kubernetes 清单与集群验证限制说明

- **已完成**:
  - 交付完整 [Dockerfile](file:///Users/lelin/antigravity/llm-gateway/Dockerfile)、[docker-compose.yaml](file:///Users/lelin/antigravity/llm-gateway/deploy/docker-compose.yaml) 与 [deploy/k8s/](file:///Users/lelin/antigravity/llm-gateway/deploy/k8s/) 清单（Namespace、ConfigMap、Secret 模板、Service、Control Plane Deployment、Data Plane >=2 副本 Deployment + HPA + PDB + 65s 排空 + 非 Root 安全上下文）。
  - `deploy/k8s_validate_test.go` 自动化解析全部 YAML 清单并校验非 Root、探针、副本数及排空期限全部 **PASS**。
- **环境限制（未验证项）**:
  - 当前宿主机未安装 `kubectl`、`helm`、`kind`、`minikube` 或 `k3d`，因此**未在真实 K8s 集群中执行 `kubectl apply`、真实 Pod `SIGKILL` 演练与 HPA 真实扩缩容**；该部分已通过本地多进程双副本 + 真实 PG/Redis + `Shutdown` 排空与 Redis 租约 TTL 过期等效验证，待接入 K8s 集群后执行最终集群验收。
