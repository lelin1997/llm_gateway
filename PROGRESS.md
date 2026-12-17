# LLM Gateway — 工程进度检查点（v1.1 + v1.2 + v1.3）

- **当前里程碑**: v1.1（M0–M4）、v1.2（T01–T05）及 **v1.3 架构性能优化（O0–O5 / A13-01–A13-09）** 全部代码实现与本地验证完成（保留外部受限边界声明）
- **最后更新**: 2026-12-17

## v1.3 架构优化进度总览（O0–O5 / A13-01–A13-09）

| 阶段 / 验收组 | 范围 | 状态 | 证据位置 |
| --- | --- | --- | --- |
| **O0 (基线冻结)** | 基线 Commit `5cffae7` 下压测基线固化（0/5/10/20 Worker、200 SSE、0B~1MiB 单跳、热重载） | **已完成并固化** | [v13-baseline-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v13-baseline-raw.txt) |
| **O1 / D72 (A13-07)** | 多平台 Manifest (`platforms`)、`checksums.sha256`、`default_config` 验证与跨副本同步、`ResolveEffectiveConfig`、制品不可变 & CAS 修订保护、`compctl verify -cross`、多架构打包脚本 | **已完成并验证** | [v13-acceptance.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v13-acceptance.md), [COMPONENT_SDK.md](file:///Users/lelin/antigravity/llm-gateway/docs/COMPONENT_SDK.md) |
| **O2 / D69 (A13-01/02)** | 5 级不可变子快照增量编译、原子共享 Worker 引用计数（0 无关重启）、`AttemptContext.ModelCatalog()` 动态路由、`compile_stats` 可观测 | **已完成并验证** | [v13-acceptance.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v13-acceptance.md) |
| **O3 / D70 (A13-04)** | `WithFields` / `WithOptionalFields`、`Declared ∩ ManifestAllowed ∩ HookLegalMask`、零拷贝元数据访问与运行时投影、`secret_guard_worker` 不可绕过 | **已完成并验证** | [v13-acceptance.md](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v13-acceptance.md) |
| **O4 / D71 (A13-05/06)** | v2 混合二进制帧（去 Base64 + `sync.Pool` + 严格解码门禁）、v1/v2 握手协商与在线回滚、有界请求级 `EncodeCache`（`H10`/`Cancel` 即时清理） | **已完成并验证（含 V3 变异自检）** | [IPC_PROTOCOL.md](file:///Users/lelin/antigravity/llm-gateway/docs/IPC_PROTOCOL.md), [V13_SECURITY_AND_MIGRATION_REPORT.md](file:///Users/lelin/antigravity/llm-gateway/docs/reports/V13_SECURITY_AND_MIGRATION_REPORT.md) |
| **O5 (A13-03/08/09)** | 4 示例 Worker 升级、`cmd/bench-v13` 消融与 `1k/10k/100k` 规模压测、全量 17 包 `-race` + 真实 PG/Redis 回归、`127.0.0.1:18080` 存活验证 | **已完成并验证** | [v13-bench-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v13-bench-raw.txt), [v13-full-test-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v13-full-test-raw.txt), [V13_PERFORMANCE_REPORT.md](file:///Users/lelin/antigravity/llm-gateway/docs/reports/V13_PERFORMANCE_REPORT.md) |

## 历史里程碑（v1.1 + v1.2）

- **v1.1 (M0–M4)**：Kernel 11 Hooks、OpenAI/Anthropic 协议栈、AES-GCM 凭证、PG+Redis 双副本配额、P1 组件与 10/10 Eval、Web Console 浏览器实测。
- **v1.2 (T01–T05)**：Standalone Go Worker UDS IPC、`pkg/componentsdk`、ZIP 安全门禁与审批安装、JSON Schema 动态表单、`secret_guard_worker`、PG+Redis 副本收敛与全量回归。

## 外部受限与未在当前宿主机执行边界

1. **真实商业模型供应商凭证与付费调用**：未获人类授权前不执行外部付费请求。
2. **外部自研 Agent 客户端联调 / 独立 SecretGuard 外部服务**：待外部服务对接获取误杀/漏杀质量指标。
3. **跨架构 Linux 目标节点实机执行 & Kubernetes 2-Pod `4 vCPU / 8 GiB` 15 分钟稳态压测**：当前 macOS (`darwin/arm64`) 无 `kubectl`/`kind`/`helm` 与 Linux 运行时环境，已通过 3 平台 (`linux/amd64`, `linux/arm64`, `darwin/arm64`) 交叉编译打包与 `compctl verify -cross` 及本地 PG+Redis 双副本收敛压测，真机多 Pod 稳态待集群就绪后补测。
