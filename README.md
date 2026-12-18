# LLM Gateway

[![CI](https://github.com/lelin1997/llm_gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/lelin1997/llm_gateway/actions/workflows/ci.yml)
[![Go Version](https://img.shields.io/badge/Go-1.24+-00ADD8?logo=go)](go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

一个基于 **6 阶段 · 11 Hook 不可变快照内核** 的 Go 大模型治理网关，提供多模型/多渠道路由、OpenAI / Anthropic 协议适配、外部 ZIP 组件扩展（UDS IPC v2 + Ed25519 签名 + Linux `bwrap` 沙箱）、渐进式多规则灰度发布、双层可观测性，以及面向管理员与普通调用方的内置 Web 控制台。

---

## 核心特性

- **Kernel 与 Component 职责隔离**
  - **6 阶段 · 11 Hook 生命周期**（`H01`~`H11`）：强制 `Action` 权限矩阵、响应头提交后禁止回退重试（`POST_COMMIT_MUTATION`）、`mandatory_guard` 强制安全门禁与 H11 后请求篡改校验（`TAMPER_DETECTED`）。
  - **原子快照热更新与增量复用**：Pipeline 配置变更通过原子快照切换，无变更组件与长驻 Worker 进程自动复用，在途请求平稳排空。
- **多协议与企业级流量治理**
  - 兼容 **OpenAI `/v1/chat/completions`**（JSON / SSE 流式 / Tool Calls）与 **Anthropic** 上游协议。
  - **模型目录与智能路由**：支持全局 `ModelCatalog` 与 Pipeline 级 `router_catalog`（优先级 / 加权 / 最低成本 / 回退），以及内置 `auto_model`、`request_cost_predictor`、`model_ratelimit`、`quota_guard`（Redis 原子配额预占与结算）、`secret_guard`（DLP 敏感检测）、`task_interrupt`。
  - **渐进式多规则灰度（Canary Rollout）**：支持按模型独立规则配置权重/用户组/用户白名单/粘性会话，并提供控制面节奏推进、暂停、全量与自动回滚。
- **外部 ZIP 组件平台（SDK v2 + 安全沙箱）**
  - 通过 **ZIP 包** 导入外部治理组件（`manifest.yaml` + `config.schema.json` + 多平台二进制 + `checksums.sha256`），Web 端依据 JSON Schema 自动渲染配置表单。
  - **UDS IPC v2 混合二进制帧**：基于 Hook 字段掩码按需裁剪传输，大幅降低大包体序列化开销。
  - **供应链与运行时双层防线**：支持 `Ed25519` 公钥验签（`-bundle-verify-pubkey`）与 Linux `bwrap` + `prlimit` 子进程隔离（`-worker-sandbox=bwrap`，断网 / PID 隔离 / 只读挂载 / 资源配额）。
- **双角色 Web 控制台 & 严格安全底座**
  - **管理员控制台**：Pipeline 6 阶段 DAG 可视化编排、组件市场/实例管理、租户/分组/API Key/AES-256-GCM 凭证库、受信外部资源注册、双层 Trace 追踪与通用只读 Dashboard。
  - **Caller 自助工作台**：普通调用方可使用自己的 API Key 登录，查看授权模型与 Base URL、一键 Playground 调试、创建/吊销个人子 Key 及查看个人 Token 消耗（严格隔离管理面接口与上游凭证）。
  - **纵深安全**：默认关闭数据面 `/_debug/*` 端点、跨租户凭证解析隔离、登录按 IP 限流、Trusted Proxy 与 `__Host-` Secure Cookie 控制、SSRF DNS 重绑定与重定向剥离保护、严格 CSP（零 `innerHTML` / `localStorage`）。

---

## 架构概览

```mermaid
flowchart LR
  Client["Caller / Web Console"] --> Data["Kernel Data Plane (/v1/chat/completions)"]
  Client --> Ctrl["Control Plane (/api/v1/* & /ui/)"]
  Data --> Hooks["6-Phase 11-Hook Snapshot Engine"]
  Hooks --> Builtin["Built-in Components"]
  Hooks <-->|"UDS IPC v2 (bwrap + prlimit)"| Worker["External ZIP Worker"]
  Hooks --> SafeT["SafeTransport (SSRF + AES-GCM Creds)"]
  SafeT --> Upstream["LLM Providers (OpenAI / Anthropic)"]
  Data --> Store["PostgreSQL Ledger & Telemetry / Redis Quota"]
  Ctrl --> Store
```

---

## 快速开始（本地开发）

### 环境要求
- Go `1.24+`
- 可选（用于完整生产持久化及全部集成测试）：PostgreSQL `14+`、Redis `7+`
- 可选（Linux Worker 沙箱）：`bubblewrap` (`bwrap`) 与 `prlimit`

### 1. 编译并启动本地单节点（内置 Mock 上游）

```bash
git clone https://github.com/lelin1997/llm_gateway.git
cd llm_gateway

go build -o bin/gateway ./cmd/gateway
go build -o bin/compctl ./cmd/compctl

./bin/gateway \
  -addr 127.0.0.1:18080 \
  -config configs/m1-local.json \
  -ledger var/local-dev-ledger.jsonl \
  -bundles-dir var/bundles-dev \
  -worker-sandbox auto
```

启动后访问 Web 控制台：`http://127.0.0.1:18080/ui/`

- **内置本地演示 Key（来自 `configs/m1-local.json`，仅限本地开发）**：
  - 平台管理员：`gw-admin-key`（进入完整治理控制台）
  - 租户管理员：`gw-tenant-admin-key`
  - 普通调用方：`gw-demo-key`（进入 **Caller 自助工作台**）

### 2. 调用数据面 API

```bash
curl -s http://127.0.0.1:18080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer gw-demo-key" \
  -d '{"model":"gpt-4o-mini","messages":[{"role":"user","content":"Hello LLM Gateway"}]}'
```

---

## 生产部署与安全参数

### Docker Compose（控制面 + 多副本数据面 + PostgreSQL + Redis）

```bash
export GATEWAY_MASTER_KEY="$(openssl rand -hex 32)"
docker compose -f deploy/docker-compose.yaml up --build
```

### Kubernetes

生产 K8s 清单位于 [`deploy/k8s/`](deploy/k8s/)（含 `runAsNonRoot`、Probe、双副本数据面及持久化配置）。

### 生产推荐启动参数

```bash
export GATEWAY_MASTER_KEY="<64位hex主密钥>"
./bin/gateway \
  -prod \
  -mock-upstream=false \
  -addr 0.0.0.0:8080 \
  -config /etc/llmgw/config.yaml \
  -pg-dsn "$GATEWAY_PG_DSN" \
  -redis-addr "$GATEWAY_REDIS_ADDR" \
  -worker-sandbox=bwrap \
  -bundle-verify-pubkey=@/etc/llmgw/bundle-signing.pub \
  -trust-proxy=true
```

---

## 外部组件打包与签名 (`compctl`)

网关提供 [`pkg/componentsdk`](pkg/componentsdk) 供外部开发者编写独立组件并打包签名：

```bash
# 1. 生成 Ed25519 签名密钥对（私钥 0600 妥善离线保存）
./bin/compctl keygen -out-priv release.key -out-pub release.pub

# 2. 编译多平台组件 ZIP 并写入 checksums.sha256 + Ed25519 签名
./bin/compctl pack \
  -src examples/components/echo_guard \
  -platforms linux/amd64,linux/arm64 \
  -sign-key release.key \
  -out echo_guard.zip

# 3. 离线校验 ZIP 完整性与签名
./bin/compctl verify -cross -pubkey @release.pub -zip echo_guard.zip
```

示例组件位于 [`examples/components/`](examples/components/)（包含 `echo_guard`、`secret_guard_worker`、`canary_router_worker`、`sse_buf_worker`、`noop_bench_worker`）。

---

## 测试与压测

运行包含真实 PostgreSQL 与 Redis（临时实例）及 `-race` 竞态检测的全量测试套件：

```bash
./scripts/run-m2-tests.sh
```

快速运行不依赖外部 PG/Redis 的单元测试：

```bash
go test ./deploy ./internal/admin ./internal/bundle ./internal/components ./internal/config ./internal/core ./internal/crypto ./internal/health ./internal/kernel ./internal/provider ./internal/rollout ./internal/telemetry ./internal/transport ./internal/v12test ./internal/web ./internal/worker
```

---

## 目录结构

```text
├── cmd/
│   ├── gateway/          # 网关主程序入口 (all / data / control)
│   ├── compctl/          # 组件 ZIP 打包、Ed25519 签名与校验 CLI
│   └── bench*/           # 内核、IPC v2 与遥测性能压测工具
├── pkg/componentsdk/     # 外部组件 Go SDK（UDS IPC v1/v2、裁剪掩码、遥测与 State）
├── internal/
│   ├── kernel/           # 6 阶段 11 Hook 引擎、不可变快照编译器、SSE 状态机与安全门禁
│   ├── components/       # 内置治理组件实现
│   ├── worker/           # Worker 进程管理器、IPC 客户端与 bwrap/prlimit 沙箱
│   ├── bundle/           # ZIP 包校验、Ed25519 验签、默认配置与多副本制品同步
│   ├── admin/            # 管理面 API (/api/v1/*) 与 Caller 自助 API (/api/v1/self/*)
│   ├── web/              # 内嵌纯原生 Web 控制台 (无构建依赖 / 严格 CSP)
│   ├── transport/        # SafeTransport (SSRF 防护、H11 密封校验、TLS 1.2+、凭证注入)
│   ├── crypto/           # AES-256-GCM 租户隔离凭证库
│   ├── metering/         # Pre-dispatch 账本 (File / PostgreSQL)
│   ├── quota/            # 分布式原子配额引擎 (Redis Lua)
│   ├── telemetry/        # 双层 Trace 与组件指标/日志/State 存储
│   └── rollout/          # 多规则渐进式灰度控制器
├── deploy/               # Docker Compose 与 Kubernetes 生产部署清单
├── configs/              # 本地开发样例配置
├── examples/components/  # 官方示例 Worker 组件源码
└── docs/                 # API 手册、SDK 指南、运维手册、测试报告与规格归档 (docs/specs/)
```

---

## 文档导航

- [管理面 API 文档](docs/API.md)
- [组件开发 SDK 指南](docs/COMPONENT_SDK.md) · [示例说明](docs/SDK_EXAMPLES.md) · [IPC 协议说明](docs/IPC_PROTOCOL.md)
- [多规则灰度设计文档](docs/DESIGN_CANARY_ROLLOUT.md)
- [运维手册](docs/RUNBOOK.md) · [安全说明](SECURITY.md) · [贡献指南](CONTRIBUTING.md)
- [项目规格与演进归档](docs/specs/)

## License

本项目基于 [MIT License](LICENSE) 开源。
