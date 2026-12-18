---
name: llm-gateway-component-dev
description: Build, configure, package, sign, and verify standalone external Component ZIP plugins for LLM Gateway using pkg/componentsdk (SDK v2), 11-Hook field masks, JSON Schema auto-forms, Manifest self-describing dashboards, and compctl. Use whenever a user wants to create a custom LLM Gateway plugin, guard, router, prompt rewriter, canary controller, SSE stream filter, or billing/telemetry extension.
---

# LLM Gateway Component Development Skill

Use this skill when generating a new external Component for **LLM Gateway** (`github.com/lelin1997/llm_gateway`) from user requirements. You can translate almost any LLM governance, routing, security, caching, rewrite, or observability idea into an isolated, hot-pluggable **ZIP Worker Component** without touching a single line of Kernel or Web frontend code.

---

## 1. Golden Rules & Security Boundaries

Always obey these architectural invariants (violation causes compile errors or fail-closed rejection at `UploadZIP` / `ProbeBinary` / `Install`):

1. **Public SDK Only**: Import ONLY `github.com/lelin1997/llm_gateway/pkg/componentsdk` (alias `sdk`) and the Go standard library. **Never** import `internal/...`.
2. **Sandbox-Safe Networking (`bwrap --unshare-net`)**: External Workers run with zero direct network access and read-only binary mounts. **Never** call `net/http`, `net.Dial`, or read gateway config/ledger files directly. To invoke an external HTTP service or safety LLM, declare service `approved_detector_call` and call `ctx.CallApprovedDetector(resourceID, body)`.
3. **Never Store Plaintext Secrets**: In `config.schema.json` and `default_config.yaml`, reference secrets via `"x-secret-ref": true` or approved external endpoints via `"x-resource-type": "detector"` (or `"external_model"`).
4. **Protocol v2 + Minimal Field Projection**: Always set `sdk_protocol: "2"` and register handlers with `*With(..., sdk.WithFields(...))` so Master sends only the fields the handler actually reads over UDS IPC v2.
5. **Immutable Packaging Layout**: Every declared binary `entrypoint` MUST live cleanly under `bin/` (e.g. `bin/my_comp` or `bin/linux-amd64/my_comp`), and `manifest.yaml` `hooks` MUST match the hooks registered in `Register(r sdk.Registrar)` (validated at `Install` via `ProbeBinary`).
6. **Self-Describing UI & No Custom JS**: Use `config.schema.json` (plus UI hints like `title`, `description`, `enum`, `x-resource-type`, `x-secret-ref`, nested `object[]` arrays) for auto-generated edit forms, and `manifest.yaml` (`observability`, `state_views`, `dashboard`) for read-only Web UI monitoring.

---

## 2. 6-Phase / 11-Hook Lifecycle, Legal Fields & Allowed Actions

Select ONLY the minimum hooks your component needs. Registering an illegal field or returning a disallowed `Action` fails closed.

| Hook (`HookID`) | `Registrar` Method (`*With`) | Legal `sdk.FieldID`s | Allowed `sdk.Action`s | Typical Use |
| :--- | :--- | :--- | :--- | :--- |
| **H01** `OnRequestHeaders` | `OnRequestHeadersWith` | `FieldRequestHeaders`, `FieldElapsedTime` | `Continue`, `Reject`, `Cancel` | Tenant header tags, signature check, early block |
| **H02** `OnRequestReady` | `OnRequestReadyWith` | `FieldRequestHeaders`, `FieldLogicalModel`, `FieldLogicalMetadata`, `FieldLogicalRequestBody`, `FieldElapsedTime` | `Continue`, `Reject`, `RespondLocal`, `Cancel` | Prompt DLP, cache hit short-circuit, `SetLogicalModel`, `ApproveContent` |
| **H03** `BeforeUpstreamAttempt` | `BeforeUpstreamAttemptWith` | `FieldLogicalModel`, `FieldLogicalMetadata`, `FieldLogicalRequestBody`, `FieldTarget`, `FieldElapsedTime` | `Continue`, `Reject`, `RespondLocal`, `Cancel` | Model/channel routing (`SetTarget`), quota/rate guard |
| **H11** `OnUpstreamRequestReady` | `OnUpstreamRequestReadyWith` | `FieldLogicalModel`, `FieldTarget`, `FieldNativeHeaders`, `FieldNativeRequestBody`, `FieldElapsedTime` | `Continue`, `Reject`, `Cancel` | Final provider-native payload DLP re-check, `SetNativeBody` / `SetNativeHeader` |
| **H04** `OnUpstreamHeaders` | `OnUpstreamHeadersWith` | `FieldLogicalModel`, `FieldTarget`, `FieldUpstreamHeaders`, `FieldElapsedTime` | `Continue`, `Reject`, `Cancel` | Inspect upstream response headers before commit |
| **H05** `OnUpstreamData` | `OnUpstreamDataWith` | `FieldLogicalModel`, `FieldTarget`, `FieldUpstreamEventMeta`, `FieldUpstreamEventRaw`, `FieldElapsedTime` | `Continue`, `Cancel` | Inspect upstream SSE chunks before downstream projection |
| **H06** `OnUpstreamAttemptEnd` | `OnUpstreamAttemptEndWith` | `FieldLogicalModel`, `FieldTarget`, `FieldAttemptOutcome`, `FieldAttemptUsage`, `FieldElapsedTime` | `Continue`, `SuggestRetry` | Token/latency telemetry, circuit feedback, retry suggestion |
| **H07** `OnResponseHeaders` | `OnResponseHeadersWith` | `FieldLogicalModel`, `FieldResponseHeaders`, `FieldAttemptOutcome`, `FieldElapsedTime` | `Continue`, `Cancel` (`Reject` illegal if committed) | Inject safe downstream headers (`SetResponseHeader`) |
| **H08** `OnResponseData` | `OnResponseDataWith` | `FieldLogicalModel`, `FieldResponseEventMeta`, `FieldResponseEventRaw`, `FieldElapsedTime` | `Continue`, `Reject`, `Cancel` | Stream buffering, PII/secret redaction across SSE chunk boundaries |
| **H09** `OnResponseEnd` | `OnResponseEndWith` | `FieldLogicalModel`, `FieldResponseEventMeta`, `FieldElapsedTime` | `Continue`, `Reject`, `Cancel` | Flush buffered SSE tail (`[]sdk.StreamEvent`) before EOF |
| **H10** `OnRequestComplete` | `OnRequestCompleteWith` | `FieldLogicalModel`, `FieldAttemptOutcome`, `FieldAttemptUsage`, `FieldElapsedTime` | `Continue` (only) | Final request billing, audit log, aggregated stats |

### Key `HookContext` & Mutation APIs (`pkg/componentsdk`)
- **Read**: `ctx.Identity()` (`TenantID`, `SubjectID`, `APIKeyID`, `Role`, `GroupIDs`), `ctx.RequestHeaders()`, `ctx.LogicalModel()`, `ctx.LogicalRequest()`, `ctx.Target()`, `ctx.NativeRequest()`, `ctx.UpstreamHeaders()`, `ctx.AttemptOutcome()`, `ctx.AttemptErrorCode()`, `ctx.AttemptUsage()`, `ctx.ResponseStatus()`, `ctx.ResponseHeaders()`, `ctx.ElapsedMillis()`, `ctx.ContentRevisions()`, `ctx.MaxBufferEvents()`, `ctx.MaxBufferBytes()`.
- **Mutate**: `ctx.SetRequestHeader(k, v)`, `ctx.DelRequestHeader(k)`, `ctx.SetLogicalModel(m)`, `ctx.SetLogicalRequest(req)`, `ctx.ApproveContent(policyVer, digest)`, `ctx.SetTarget(sdk.Target{...})`, `ctx.SetNativeBody(b)`, `ctx.SetNativeHeader(k, v)`, `ctx.SetResponseStatus(code)`, `ctx.SetResponseHeader(k, v)`.
- **Per-Request / Per-Stream Scratch State**: `ctx.GetRequestState(k)` / `ctx.SetRequestState(k, v)` and `ctx.GetStreamState(k)` / `ctx.SetStreamState(k, v)`.
- **Core Services** (declare matching names in `manifest.yaml` `services:`):
  - `approved_detector_call`: `ctx.CallApprovedDetector(resourceID, body)`
  - `inc_metric`: `ctx.IncMetric(name, labels, val)`
  - `record_audit`: `ctx.RecordAudit(eventType, outcome, meta)`
  - `telemetry_batch` (`capabilities: [{name: telemetry_batch, version: "1", required: true}]`):
    - `ctx.Log.Info/Warn/Error(msg, kv...)`
    - `sp := ctx.Trace.Start(name, kv...); sp.SetAttr(k, v); sp.RecordError(err); sp.End()`
    - `ctx.Metrics.Counter(name).With(kv...).Add(v)`, `ctx.Metrics.Gauge(name).Set(v)`, `ctx.Metrics.Histogram(name, buckets...).Observe(v)`
  - `scoped_state` (`capabilities: [{name: scoped_state, version: "1", required: true}]`):
    - `snap, err := ctx.State.Get(key)`
    - `snap, err = ctx.State.CompareAndSet(key, expectedRev, releaseID, schemaVer, payload)` (returns `sdk.ErrStateRevisionConflict` on CAS race)

---

## 3. Component Archetypes Cookbook

Pick the closest archetype to the user's request (or combine them):

1. **Metadata / Header / Auth / Budget Gate (`H01` / `H02`)**:
   - Declare only `FieldRequestHeaders` or `FieldLogicalModel`, `FieldElapsedTime` -> zero body serialization overhead.
   - Return `sdk.Reject("POLICY_VIOLATION", "reason", false)` or `sdk.Continue()`.
2. **Prompt Enhancer / Cache Short-Circuit (`H02`)**:
   - Declare `FieldLogicalRequestBody`; inspect/rewrite `LogicalRequest` via `ctx.SetLogicalRequest(req)` or return `sdk.RespondLocal(&sdk.LogicalResponse{...})` on cache hit.
3. **Custom Canary / Smart Model & Channel Router (`H02` + `H03` + `H06`)**:
   - In `H02`: rewrite logical model cleanly via `ctx.SetLogicalModel(newModel)` using `FieldLogicalModel` (zero body copy!).
   - In `H03`: route to an authorized channel via `ctx.SetTarget(sdk.Target{LogicalModel: model, Channel: channel})` (Master resolves real endpoint & encrypted credential securely; never hardcode URLs/keys in component).
   - Reference implementation: `examples/components/canary_router_worker/`.
4. **Fail-Closed External Guard / DLP (`H02` + `H11`)**:
   - Call `ctx.CallApprovedDetector(cfg.DetectorResourceID, payload)`.
   - Save `(lRev, nRev) := ctx.ContentRevisions()` in `ctx.SetRequestState(...)` at `H02`, and re-check at `H11` if `nRev` changed after `SetNativeBody`!
   - Reference implementation: `examples/components/secret_guard_worker/`.
5. **Cascading SSE Stream Redactor / Watermark (`H08` + `H09`)**:
   - Buffer partial tokens in `ctx.GetStreamState("buf")`, respect `ctx.MaxBufferEvents()` / `ctx.MaxBufferBytes()`, emit sanitized `[]sdk.StreamEvent` chunks, and flush residual buffer in `OnResponseEndWith` before `EOF`.
   - Reference implementation: `examples/components/sse_buf_worker/`.
6. **Observable Stateful Control Component (v1.4/v1.5)**:
   - Declare `telemetry_batch` + `scoped_state`, emit metrics/spans/logs, update `ctx.State.CompareAndSet(...)`, and declare `observability`, `state_views`, and `dashboard` widgets (`number|timeseries|distribution|table|progress|status|steps` from `config|metric|state`) in `manifest.yaml`.

---

## 4. Starter Package Templates

Create a dedicated directory (e.g. `components/<id>/`) containing **three files** (`manifest.yaml`, `config.schema.json`, `main.go`) plus optional `default_config.yaml` and `README.md`.

### Template A: `manifest.yaml`

```yaml
id: my_custom_component
version: "1.0.0"
sdk_protocol: "2"
platform: linux/amd64   # or omit platform/entrypoint and use compctl -platforms linux/amd64,darwin/arm64
entrypoint: bin/my_custom_component
hooks:
  - OnRequestReady
  - OnRequestComplete
services:
  - inc_metric
  - record_audit
  - telemetry_batch
capabilities:
  - name: telemetry_batch
    version: "1"
    required: true
allowed_fields:
  OnRequestReady:
    - logical_model
    - logical_request_body
  OnRequestComplete:
    - logical_model
    - attempt_outcome
    - elapsed_time
schema: config.schema.json
description: 简明中文描述：说明组件能力与适用场景
observability:
  metrics:
    - name: my_component_events_total
      title: 处理事件总数
      category: business
      type: counter
      unit: req
      aggregation: sum
      dimensions:
        - name: outcome
          allowed_values: ["allow", "block"]
dashboard:
  version: 1
  widgets:
    - id: total_events
      title: 累计拦截与放行事件
      type: timeseries
      unit: req
      source:
        kind: metric
        ref: my_component_events_total
```

### Template B: `config.schema.json`

```json
{
  "type": "object",
  "properties": {
    "mode": {
      "type": "string",
      "title": "运行模式",
      "enum": ["enforce", "audit"],
      "default": "enforce"
    },
    "max_chars": {
      "type": "integer",
      "title": "最大字符限制",
      "minimum": 1,
      "maximum": 1000000,
      "default": 8000
    },
    "detector_resource": {
      "type": "string",
      "title": "受信外部检测服务（可选）",
      "x-resource-type": "detector",
      "default": ""
    }
  },
  "additionalProperties": false
}
```

### Template C: `main.go`

```go
package main

import (
	"fmt"
	"strings"

	sdk "github.com/lelin1997/llm_gateway/pkg/componentsdk"
)

type myComp struct {
	instanceID string
	mode       string
	maxChars   int
}

func (c *myComp) Register(r sdk.Registrar) {
	r.OnRequestReadyWith(func(ctx *sdk.HookContext) sdk.Action {
		req := ctx.LogicalRequest()
		if req == nil {
			return sdk.Continue()
		}
		total := 0
		for _, m := range req.Messages {
			total += len(fmt.Sprintf("%v", m.Content))
		}
		if total > c.maxChars {
			ctx.Metrics.Counter("my_component_events_total").With("outcome", "block").Add(1)
			ctx.Log.Warn("prompt exceeded char budget", "chars", total, "limit", c.maxChars)
			if strings.EqualFold(c.mode, "enforce") {
				return sdk.Reject("POLICY_VIOLATION", "prompt exceeds configured char limit", false)
			}
		}
		ctx.Metrics.Counter("my_component_events_total").With("outcome", "allow").Add(1)
		return sdk.Continue()
	}, sdk.WithFields(sdk.FieldLogicalModel, sdk.FieldLogicalRequestBody))

	r.OnRequestCompleteWith(func(ctx *sdk.HookContext) sdk.Action {
		return sdk.Continue()
	}, sdk.WithFields(sdk.FieldLogicalModel, sdk.FieldAttemptOutcome, sdk.FieldElapsedTime))
}

func main() {
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"mode":     map[string]any{"type": "string", "default": "enforce"},
			"max_chars": map[string]any{"type": "integer", "default": 8000},
		},
		"additionalProperties": false,
	}

	sdk.Serve(sdk.ComponentSpec{
		ID:          "my_custom_component",
		Version:     "1.0.0",
		Description: "Custom component built with componentsdk",
		Schema:      schema,
		Services:    []string{"inc_metric", "record_audit", "telemetry_batch"},
		RequiredCapabilities: []string{"telemetry_batch@1"},
		Factory: func(instanceID string, cfg map[string]any) (sdk.Component, error) {
			mode, _ := cfg["mode"].(string)
			if mode == "" {
				mode = "enforce"
			}
			maxChars := 8000
			if v, ok := cfg["max_chars"].(float64); ok && v > 0 {
				maxChars = int(v)
			}
			return &myComp{instanceID: instanceID, mode: mode, maxChars: maxChars}, nil
		},
	})
}
```

---

## 5. Build, Package, Sign & Deploy Workflow

After generating `main.go`, `config.schema.json`, and `manifest.yaml`:

1. **Compile Check** (if inside a standalone Go module, reference `github.com/lelin1997/llm_gateway`):
   ```bash
   go test ./... || go vet ./<component_dir>
   ```
2. **Pack & Generate `checksums.sha256`** (supports multi-arch & optional Ed25519 signing):
   ```bash
   ./bin/compctl pack \
     -src ./<component_dir> \
     -platforms linux/amd64,linux/arm64,darwin/arm64 \
     -protocol 2 \
     -out ./<component_id>-1.0.0.zip
   # Optional signing for production (-bundle-verify-pubkey):
   # ./bin/compctl pack -src ./<component_dir> -sign-key release.key -out ./<component_id>-1.0.0.zip
   ```
3. **Offline Verification** (MUST succeed with exit code 0 before handing to user):
   ```bash
   ./bin/compctl verify -cross -zip ./<component_id>-1.0.0.zip
   ```
4. **Mount in Gateway**:
   - Web Console -> **组件扩展 -> 组件包与安装** -> **上传组件 ZIP** -> **批准** -> **安装** -> in **Pipeline 编排** mount instance and configure via auto-rendered Schema form.

---

## 6. Pre-Flight Rejection Checklist

Before finishing any component implementation, verify ALL of these:

- [ ] `id` matches `^[a-z0-9][a-z0-9_-]{1,62}$` and does **not** collide with built-in components (`mandatory_guard`, `router_catalog`, `router_basic`, `request_cost_predictor`, `model_ratelimit`, `quota_guard`, `telemetry_audit`, `secret_guard`, `auto_model`, `task_interrupt`, `traffic_canary`, `cache_metrics`, `cache_mock`, `sse_buffer_filter`).
- [ ] `hooks` in `manifest.yaml` exactly matches registered hooks in `Register(r)`.
- [ ] Every `WithFields(...)` field is legal for that Hook AND allowed by `allowed_fields` (if specified).
- [ ] `config.schema.json` parses as valid JSON, sets `"additionalProperties": false`, uses `"title"` in clear UI language, and never accepts raw API keys directly (`x-secret-ref: true` instead).
- [ ] Metric `dimensions` avoid banned high-cardinality keys (`request_id`, `trace_id`, `span_id`, `api_key`, `authorization`, `secret`, `token`, `prompt`, `message`).
- [ ] `state_views` UI fields never include `secret: true`.
- [ ] `dashboard.widgets` count <= 32, using only `number|timeseries|distribution|table|progress|status|steps` with `source.kind` in `config|metric|state`.
- [ ] `compctl verify` passes with zero errors.
