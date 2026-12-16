# LLM Gateway v1.1 — 组件 SDK 与客户端接入示例

## 1. 新增治理组件示例（不修改 Kernel）

以已验收组件 `RequestCostPredictor`（[cost_predictor.go](file:///Users/lelin/antigravity/llm-gateway/internal/components/cost_predictor.go)）为例，新增组件只需 3 步：

### Step 1：声明 Schema、描述与构建器

```go
func MyComponentDescriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{
		Type:        "request_cost_predictor",
		Version:     "1.0.0",
		Description: "Predicts request cost before upstream dispatch and reports prediction metrics",
		Schema: core.ConfigSchema{
			Fields: []core.FieldSchema{
				{Name: "price_per_1k_input_tokens", Type: core.FieldFloat, Default: 0.002, Min: core.PtrFloat64(0)},
				{Name: "max_estimated_cost_usd", Type: core.FieldFloat, Default: 1.0, Min: core.PtrFloat64(0.0001)},
			},
		},
		MountedHooks: []core.HookID{
			core.H02OnRequestReady,
			core.H03BeforeUpstreamAttempt,
			core.H06OnUpstreamAttemptEnd,
			core.H10OnRequestComplete,
		},
	}
}
```

### Step 2：通过类型化 `kernel.Registrar` 挂载 Hook

组件仅能访问受控 `RequestContext` / `AttemptContext` / `StreamContext` 及 `ComponentDeps`（`Metrics`、`Audit`、`Quota`、`AuxClient`），禁止直接接触明文凭证或 `http.ResponseWriter`：

```go
func (p *RequestCostPredictor) Register(r kernel.Registrar) {
	r.OnRequestReady(func(rctx *kernel.RequestContext) kernel.Action {
		// 使用实例隔离的私有状态存储预测成本
		rctx.ComponentState(p.id)["estimated_cost_usd"] = 0.005
		return kernel.Continue()
	})
	r.BeforeUpstreamAttempt(func(actx *kernel.AttemptContext) kernel.Action {
		if p.deps.Metrics != nil {
			p.deps.Metrics.ObserveHistogram("cost_predictor_estimated_usd", map[string]string{
				"component": p.id,
			}, 0.005)
		}
		return kernel.Continue()
	})
}
```

### Step 3：编译期注册与 YAML/JSON 启用

在 `internal/components/register.go` 调用 `reg.Register(...)` 注册后，即可通过 YAML/JSON 配置启用并自动在 Web `3. 组件` 与 `4. Pipeline` 页面展示，无需修改 Kernel 或新建前端页面：

```yaml
pipelines:
  - id: pipe-default
    components:
      - id: guard-1
        type: mandatory_guard
      - id: cost-1
        type: request_cost_predictor
        config:
          max_estimated_cost_usd: 0.5
```

---

## 2. 客户端接入示例（curl / Python）

### OpenAI-Compatible 普通与 SSE 调用

```bash
curl -s http://127.0.0.1:18080/v1/chat/completions \
  -H "Authorization: Bearer gw-demo-key" \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o-mini","stream":true,"messages":[{"role":"user","content":"Hello"}]}'
```

### 管理 API 配置校验与热发布

```bash
curl -s -X POST http://127.0.0.1:18080/api/v1/config/validate \
  -H "Authorization: Bearer gw-admin-key" \
  -H "Content-Type: application/yaml" \
  --data-binary @deploy/k8s/configmap.yaml
```
