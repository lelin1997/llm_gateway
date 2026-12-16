# LLM Gateway v1.1 — 运维与回滚手册

## 1. 部署模式

网关支持同一二进制 `cmd/gateway` 通过 `-mode` 切换三种运行形态：
- **All-in-One（开发/单机）**: `-mode=all`（同时提供 `/v1/chat/completions`、`/api/v1/*`、`/ui/`、`/metrics`）
- **控制面（Control Plane）**: `-mode=control`（仅 `/api/v1/*`、`/ui/`、`/metrics`、`/healthz`）
- **数据面（Data Plane）**: `-mode=data`（仅 `/v1/chat/completions`、`/_debug/*`、`/healthz`，至少 2 副本）

必需外部基础设施环境变量（生产禁止明文提交密钥）：
- `GATEWAY_PG_DSN`: PostgreSQL 连接串（建议生产使用 `sslmode=require` 或 mTLS）
- `GATEWAY_REDIS_ADDR`: Redis 地址（分布式 RPM/TPM/并发租约/预算）
- `GATEWAY_MASTER_KEY`: 32 字节（64 位十六进制或 Base64）AES-256-GCM 主密钥，用于加解密租户上游凭证

## 2. 本地与容器启动

```bash
# 本地验证（含本地 PG/Redis 全量竞态测试）
./scripts/run-m2-tests.sh

# 本地基准压测
./scripts/run-bench.sh

# Docker Compose（控制面 + 2 数据面 + PG + Redis）
GATEWAY_MASTER_KEY="<64-hex-key>" docker compose -f deploy/docker-compose.yaml up --build -d
```

## 3. Kubernetes 部署与升级

部署清单位于 [deploy/k8s/](file:///Users/lelin/antigravity/llm-gateway/deploy/k8s/)：
- 非 Root 运行（`runAsNonRoot: true`, `runAsUser: 10001`, 只读根文件系统）
- 数据面默认 `replicas: 2`，配备 HPA（2–10 副本）与 PDB（`minAvailable: 1`）
- `RollingUpdate`（`maxUnavailable: 0`）+ `preStop: sleep 5` + `terminationGracePeriodSeconds: 65` 保障在途 SSE 流优雅排空

## 4. 配置热更新、回滚与应急处置

1. **配置校验与发布**:
   - Web 控制台进入 `4. Pipeline` 编辑 JSON/YAML -> 先点 `校验配置 (Validate)` -> 通过后点 `热发布 (Publish)`。
   - 或调用 `POST /api/v1/config/validate` 与 `POST /api/v1/config/publish`。校验失败时旧快照保持不变，零中断。
2. **版本回滚**:
   - Web `4. Pipeline` 点击目标历史版本 `回滚至此版本`，或调用 `POST /api/v1/config/rollback`（Body: `{"version":"<target>"}`）。
3. **紧急撤销 API Key**:
   - Web `5. 用户与租户` 点击对应 Key 的 `撤销 Key`，或调用 `POST /api/v1/keys/revoke`（Body: `{"key_id":"<id>"}`）。撤销后立即触发快照重载与会话销毁，后续请求立即返回 `401`。
4. **控制面故障**:
   - 控制面不可用时，已就绪的数据面副本继续按内存中已固定的有效快照处理数据请求，不依赖控制面实时在线。
5. **崩溃恢复与 `pending_reconcile` 对账**:
   - 实例重启时自动调用 `RecoverOnStartup()`，将遗留 `pending` 外发意图转为 `pending_reconcile`（保留 `usage_unknown=true`，不置零、不重放）。
   - 通过 `GET /api/v1/usage/pending`（或 Web `6. 用量与成本`）排查待对账记录，核对上游账单后调用 `PGLedger.Reconcile()` 完成结算。
