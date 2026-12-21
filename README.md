# LLM Gateway

[![CI](https://github.com/lelin1997/llm_gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/lelin1997/llm_gateway/actions/workflows/ci.yml)
[![Go Version](https://img.shields.io/badge/Go-1.24+-00ADD8?logo=go)](go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

**一个以「高自由度可编程 Component」为核心的 Go 大模型治理网关。**

传统 LLM 网关大多把限流、敏感词检测、缓存、灰度策略写死在主程序里；而 **LLM Gateway** 将完整的 **6 阶段 · 11 Hook 请求与流式生命周期**开放给外部独立组件。你可以用纯 Go（仅依赖 [`pkg/componentsdk`](pkg/componentsdk)）或**直接用本仓库内置的 AI Skill 让大模型按需求生成组件代码并打成 `.zip` 热插拔上线**——无需修改一行网关内核或前端代码。

---

## 核心差异化能力：高自由度 Component 扩展体系

1. **11-Hook 全生命周期深度干预（含 SSE 流式控制）**
   - 覆盖请求头（`H01`）、请求体（`H02`）、尝试前路由（`H03`）、上游原生请求（`H11`）、上游响应头/分片/结束（`H04`–`H06`）、下游响应头/分片/EOF（`H07`–`H09`）到收尾结算（`H10`）。
   - 组件可在不同阶段实现：**本地短路响应**（缓存命中直接返回）、**无拷贝改写模型/渠道**（`SetLogicalModel` / `SetTarget`）、**建议重试**（`SuggestRetry`）、**H02→H11 二次防篡改复核**，以及**跨 SSE Chunk 缓冲与逐级 EOF 脱敏**。
2. **零重启 ZIP 热插拔 + 增量快照复用**
   - 通过 `compctl pack` 打包为多平台（`linux/amd64`、`linux/arm64`、`darwin/arm64`）`.zip` 制品，在 Web 控制台或 API 一键「上传 → 审批 → 安装 → 挂载」。
   - 配置热更新采用原子快照编译，未受影响的组件实例与长驻 Worker 进程自动复用，在途流式请求平滑排空。
3. **零前端代码的自描述控制台（Schema Form + 通用监控大盘）**
   - 组件只需自带 `config.schema.json`（支持 `x-secret-ref` 凭证选择器、`x-resource-type` 受信外部服务选择器、嵌套 `object[]` 动态卡片等），Web 端自动生成可视化编辑表单。
   - 在 `manifest.yaml` 中声明 `observability`、`state_views` 与 `dashboard`，控制台自动渲染指标卡片/折线图/直方图/进度条/步骤流水线，并统一展示组件结构化日志与内部 Span 调用链。
4. **Core Services + 进程级安全防越狱**
   - **受控宿主服务**：组件无法接触明文密钥或裸出站网络，统一通过 `CallApprovedDetector`（走 Master `SafeTransport` SSRF 代理）、`Log` / `Trace` / `Metrics` 和乐观锁 `ScopedState CAS`（跨副本状态同步）协同。
   - **高性能 IPC 与双层沙箱**：UDS IPC v2 基于 `WithFields(...)` 做按 Hook 字段掩码裁剪；导入支持 **Ed25519 公钥验签**，运行时支持 Linux **`bwrap` + `prlimit` 无网沙箱**（断网、隐藏主进程树、只读挂载、FD/进程数硬限额）。

---

## AI 原生开发：用内置 Skill 让大模型一键生成 Component

仓库内置标准 Agent Skill：**[`skills/llm-gateway-component-dev/SKILL.md`](skills/llm-gateway-component-dev/SKILL.md)**（兼容 Antigravity、Claude Code、Codex、Cursor）。

它内置了完整的 11-Hook 权限与字段矩阵、`manifest.yaml` / `config.schema.json` 规范、6 类常见组件范式以及 `compctl` 打包验签流程。你只需让大模型加载该 Skill 并说出需求，即可自动产出可直接上传的组件 ZIP：

- *示例 1*：「结合 `skills/llm-gateway-component-dev/SKILL.md`，帮我写一个按租户和模型做关键词拦截 + 命中计数统计的 `compliance_guard` 组件并打包验证。」
- *示例 2*：「基于这个 Skill 实现一个 `token_watermark` 组件，在 H08/H09 阶段对流式返回内容做正则脱敏，并在控制台展示脱敏次数大盘。」
- *示例 3*：「结合 Skill 写一个 `vip_canary_router` 组件，按请求头灰度百分比把指定用户组路由到新渠道，用 ScopedState 记录实时命中比例。」

---

## 其他核心网关能力

- **协议与路由**：兼容 OpenAI `/v1/chat/completions`（JSON / SSE / Tool Calls）与 Anthropic 协议；支持全局 `ModelCatalog` 与 Pipeline 级 `router_catalog`（优先级 / 加权 / 最低成本 / 回退）、多规则渐进式灰度（按模型独立推进/暂停/自动回滚）。
- **内置治理组件**：强制安全护栏（`mandatory_guard`）、敏感信息检测（`secret_guard`）、智能选模（`auto_model`）、成本预估（`request_cost_predictor`）、模型限流（`model_ratelimit`）、Redis 分布式配额（`quota_guard`）、长任务中断（`task_interrupt`）、遥测审计（`telemetry_audit`）。
- **双角色 Web 控制台**：
  - **管理员工作台**：6 阶段 Pipeline DAG 编排、插件市场/包管理、租户/分组/API Key/AES-256-GCM 凭证库、受信外部资源、双层 Trace 与审计日志。
  - **Caller 自助工作台**：普通调用方可使用自己的 API Key 登录，查看已授权模型与接入示例、在线 Playground 调试、自助签发/吊销个人子 Key（严格隔离管理面与上游凭证）、查看个人 Token 用量。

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

## 外部组件打包与签名 (`compctl`)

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

官方示例组件位于 [`examples/components/`](examples/components/)：
- [`echo_guard`](examples/components/echo_guard)：多 Hook 基础防护与 Header 注入
- [`secret_guard_worker`](examples/components/secret_guard_worker)：调用受信外部检测器 + H02/H11 复核
- [`canary_router_worker`](examples/components/canary_router_worker)：多规则渐进灰度路由 + ScopedState + 7 类通用大盘 Widget
- [`sse_buf_worker`](examples/components/sse_buf_worker)：跨 SSE 分片流式缓冲过滤与逐级 EOF 吐出
- [`noop_bench_worker`](examples/components/noop_bench_worker)：IPC v2 字段裁剪消融压测组件

---

## 生产部署与安全参数

### Docker Compose（控制面 + 多副本数据面 + PostgreSQL + Redis）

```bash
export GATEWAY_MASTER_KEY="$(openssl rand -hex 32)"
docker compose -f deploy/docker-compose.yaml up --build
```

### 生产配置体系（2+1 分离）

覆盖优先级严格遵循：**CLI Flag > 环境变量 > `server.yaml` > 内置默认值**。

- **[`configs/server.example.yaml`](configs/server.example.yaml)**（`-server-config`）：进程与基础设施配置（监听地址、TLS、优雅停机、PostgreSQL 连接池上限、Redis URL/密码/DB/TLS、上游超时与内网 CIDR 白名单、`bwrap` 沙箱配额、遥测保留时长）。
- **[`configs/gateway.example.yaml`](configs/gateway.example.yaml)**（`-config`）：业务治理配置（全局模型目录、Pipeline 编排、租户、分组与 API Keys，支持 `SIGHUP` 热重载）。
- **[`.env.example`](.env.example)**：所有敏感凭证与环境变量模板（`GATEWAY_MASTER_KEY`、`GATEWAY_PG_DSN`、`GATEWAY_REDIS_URL` 等）。

### Kubernetes 与生产启动参数

K8s 生产清单位于 [`deploy/k8s/`](deploy/k8s/)。生产启动建议加载独立 `server.yaml` 并开启 `-prod`、`-worker-sandbox=bwrap` 与 `-bundle-verify-pubkey`：

```bash
export GATEWAY_MASTER_KEY="<64位hex主密钥>"
export GATEWAY_PG_DSN="postgres://llmgw:<PASS>@pg:5432/llmgw?sslmode=require"
export GATEWAY_REDIS_URL="rediss://:<PASS>@redis:6380/0"
./bin/gateway \
  -server-config /etc/llmgw/server.yaml \
  -config /etc/llmgw/gateway.yaml \
  -prod \
  -mock-upstream=false \
  -worker-sandbox=bwrap \
  -bundle-verify-pubkey=@/etc/llmgw/bundle-signing.pub \
  -trust-proxy=true
```

---

## 测试与压测

```bash
# 运行包含真实 PostgreSQL + Redis + -race 竞态检测的全量测试套件
./scripts/run-m2-tests.sh

# 仅运行无外部 PG/Redis 依赖的测试包
go test ./deploy ./internal/admin ./internal/bundle ./internal/components ./internal/config ./internal/core ./internal/crypto ./internal/health ./internal/kernel ./internal/provider ./internal/rollout ./internal/telemetry ./internal/transport ./internal/v12test ./internal/web ./internal/worker
```

---

## 目录结构

```text
├── skills/
│   └── llm-gateway-component-dev/  # AI Agent 组件开发 Skill (配合大模型生成 ZIP 插件)
├── cmd/
│   ├── gateway/                    # 网关主程序入口 (all / data / control)
│   ├── compctl/                    # 组件 ZIP 打包、Ed25519 签名与校验 CLI
│   └── bench*/                     # 内核、IPC v2 与遥测性能压测工具
├── pkg/componentsdk/               # 外部组件 Go SDK（UDS IPC v1/v2、字段裁剪、遥测与 State）
├── examples/components/            # 5 个官方外部组件参考实现
├── internal/
│   ├── kernel/                     # 6 阶段 11 Hook 引擎、不可变快照编译器、SSE 状态机与安全门禁
│   ├── components/                 # 内置治理组件实现
│   ├── worker/                     # Worker 进程管理器、IPC 客户端与 bwrap/prlimit 沙箱
│   ├── bundle/                     # ZIP 包校验、Ed25519 验签、默认配置与多副本制品同步
│   ├── admin/                      # 管理面 API (/api/v1/*) 与 Caller 自助 API (/api/v1/self/*)
│   ├── web/                        # 内嵌纯原生 Web 控制台 (无构建依赖 / 严格 CSP)
│   ├── transport/                  # SafeTransport (SSRF 防护、H11 密封校验、TLS 1.2+、凭证注入)
│   ├── crypto/                     # AES-256-GCM 租户隔离凭证库
│   ├── metering/                   # Pre-dispatch 账本 (File / PostgreSQL)
│   ├── quota/                      # 分布式原子配额引擎 (Redis Lua)
│   ├── telemetry/                  # 双层 Trace 与组件指标/日志/State 存储
│   └── rollout/                    # 多规则渐进式灰度控制器
├── deploy/                         # Docker Compose 与 Kubernetes 生产部署清单
├── configs/                        # 本地开发样例配置
└── docs/                           # API 手册、SDK 指南、运维手册、测试报告与规格归档 (docs/specs/)
```

---

## 文档导航

- [Component AI 开发 Skill](skills/llm-gateway-component-dev/SKILL.md)
- [组件开发 SDK 指南](docs/COMPONENT_SDK.md) · [示例说明](docs/SDK_EXAMPLES.md) · [IPC 协议说明](docs/IPC_PROTOCOL.md)
- [管理面 API 文档](docs/API.md) · [多规则灰度设计](docs/DESIGN_CANARY_ROLLOUT.md)
- [运维手册](docs/RUNBOOK.md) · [安全说明](SECURITY.md) · [贡献指南](CONTRIBUTING.md)
- [项目规格与演进归档](docs/specs/)

## License

本项目基于 [MIT License](LICENSE) 开源。
