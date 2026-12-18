# Contributing to LLM Gateway

感谢关注和贡献 LLM Gateway！

## 开发环境准备

- **Go**: `1.24+`
- **PostgreSQL**: `14+`（仅跑完整持久化和多副本集成测试需要）
- **Redis**: `7+`（仅跑分布式配额与灰度集成测试需要）

## 本地构建与测试

```bash
# 运行代码静态检查与二进制构建
go vet ./...
go build ./...

# 运行完整测试套件（自动拉起临时 PostgreSQL 与 Redis 并启用 -race）
./scripts/run-m2-tests.sh
```

## 代码与安全规范

1. **保持 Kernel / Component 边界**：组件不得绕过 `SafeTransport` 发起出站请求，不得直接访问数据库或凭证明文。
2. **Web 前端零不安全 DOM / 存储 API**：`internal/web/static/app.js` 严禁出现 `innerHTML`、`outerHTML`、`insertAdjacentHTML`、`document.write`、`localStorage`、`sessionStorage`、`alert(`、`confirm(`、`prompt(`；`styles.css` 禁止 `transition: all`（由 `TestWebSecurityHeadersAndStaticAudit` 自动门禁检查）。
3. **SQL 安全**：所有 PostgreSQL 查询必须使用参数化占位符（`$1, $2, ...`）。
4. **测试充分性**：任何新增路由、权限逻辑或安全边界修改均需附带 `-race` 单元测试与回归测试，禁止跳过或弱化断言。
5. **不提交秘密信息**：请勿在代码、测试或配置中提交真实 API Key、签名私钥（`*.key`）或 `.env` 文件。
