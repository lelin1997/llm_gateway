# Security Policy

## 内置安全基线

LLM Gateway 在内核与控制面默认实施以下安全边界：

1. **Kernel 强隔离**：组件不可直接接触 `http.ResponseWriter` 或原始上游明文凭证；`SafeTransport` 在 `Seal` 后校验请求摘要（`TAMPER_DETECTED`），并仅在发送前注入凭证。
2. **SSRF 与传输安全**：默认拦截回环、内网、CGNAT 与云元数据（`169.254.0.0/16`）IP，防止 DNS 重绑定；强制 TLS 1.2+；禁止非授权明文公网 HTTP 与 HTTPS→HTTP 降级重定向，并在跨主机重定向时剥离认证头。
3. **多租户隔离**：管理面接口与 `SafeTransport` 凭证解密（`ResolveForTenant`）严格校验证件与资源的租户归属；Caller 自助工作台（`/api/v1/self/*`）无法访问管理面路由、他人密钥或上游底层端点。
4. **认证、限流与浏览器安全**：`/api/v1/auth/login` 实施按 IP 限流与有界会话淘汰；`-prod` / `-secure-cookie` 下强制 `Secure` 与 `__Host-` Cookie 前缀与 `X-CSRF-Token` 校验；Web 控制台下发严格 CSP（禁止 `unsafe-inline`、`innerHTML` 与 `localStorage`）。
5. **外部组件防越狱**：支持 `Ed25519` 包签名强制校验（`-bundle-verify-pubkey`）及 Linux `bwrap` + `prlimit` Worker 子进程沙箱（`-worker-sandbox=bwrap`）。

## 生产部署自检清单

- 务必设置 `-prod` 与 `-mock-upstream=false`，并注入 32 字节强随机 `GATEWAY_MASTER_KEY`（禁止使用演示配置中的 `gw-admin-key` / `gw-demo-key`）。
- 生产环境禁止在非受控网络开启 `-enable-debug-endpoints`。
- Linux 部署导入第三方组件时，建议同时开启 `-worker-sandbox=bwrap` 与 `-bundle-verify-pubkey`。

## 漏洞反馈

如发现潜在安全漏洞，请**不要**直接在公开 Issue 中披露利用细节，请通过 GitHub Security Advisories（Private Vulnerability Reporting）或联系仓库维护者私密报告，并提供复现步骤与影响范围说明。
