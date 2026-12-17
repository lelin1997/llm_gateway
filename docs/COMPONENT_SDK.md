# LLM Gateway v1.3 Component SDK & Packaging Guide

## 1. Overview

`pkg/componentsdk` is the sole public Go SDK dependency for external Worker components in LLM Gateway v1.2/v1.3. Component authors implement `componentsdk.Component` without importing any `internal/...` gateway packages, package binaries and multi-architecture assets into an immutable `.zip` bundle via `cmd/compctl`, and distribute/sync bundles across replicas via Control Plane & Admin API.

## 2. Implementing a Worker Component (`WithFields` & v2 Framing)

1. Define a `componentsdk.ComponentSpec`:
   - `ID`, `Version`, `Description`
   - `Services`: subset of `approved_detector_call`, `inc_metric`, `record_audit`
   - `Schema`: default/probed JSON Schema map (matching `config.schema.json`)
   - `Factory`: `func(instanceID string, cfg map[string]any) (componentsdk.Component, error)`
2. Implement `Register(r componentsdk.Registrar)` using typed Hook methods and `WithFields(...)` / `WithOptionalFields(...)` (`D70`):
   - Example metadata-only handler (never pays request body serialization cost):
     `r.OnRequestReadyWith(fn, sdk.WithFields(sdk.FieldLogicalModel, sdk.FieldElapsedTime))`
   - Example body inspection handler:
     `r.OnRequestReadyWith(fn, sdk.WithFields(sdk.FieldLogicalRequestBody))`
   - Available `FieldID` constants (`pkg/componentsdk/fields.go`): `FieldRequestHeaders`, `FieldLogicalModel`, `FieldLogicalMetadata`, `FieldLogicalRequestBody`, `FieldTarget`, `FieldNativeHeaders`, `FieldNativeRequestBody`, `FieldUpstreamHeaders`, `FieldUpstreamEventMeta`, `FieldUpstreamEventRaw`, `FieldAttemptOutcome`, `FieldAttemptUsage`, `FieldResponseHeaders`, `FieldResponseEventMeta`, `FieldResponseEventRaw`, `FieldElapsedTime`.
   - Declaring a required field illegal for that Hook (e.g. `FieldAttemptOutcome` on `H02`) or excluded by manifest `allowed_fields` fails closed at `Install` / `ProbeBinary`.
3. Inside Hook callbacks, use `*componentsdk.HookContext` (`LogicalModel()`, `LogicalRequest()`, `ElapsedMillis()`, `Target()`, `NativeRequest()`, typed `Set*` mutations, local state, and `CallApprovedDetector` / `IncMetric` / `RecordAudit`).
4. Call `componentsdk.Serve(spec)` (accepts `--socket` and `--protocol 1|2`, negotiating `"2"` by default).

## 3. Package Layout, Multi-Arch Manifest & Default Config (`D72`)

A `.zip` bundle supports single-platform or multi-platform distribution:

- `manifest.yaml`:
  - `id`, `version`, `sdk_protocol`: `"2"` (or `"1"` for legacy)
  - `platforms`: list or map of target architectures (`linux/amd64`, `linux/arm64`, `darwin/arm64`, ...) each with `entrypoint` & `sha256` (single-platform `platform` + `entrypoint` also remains supported)
  - `default_config` (optional, e.g. `default_config.yaml`): validated against `config.schema.json` on upload and synced to all replicas via `gateway_bundle_artifacts.default_config_json`
  - `allowed_fields` (optional): per-Hook field allowlist (`map[HookID][]FieldID`) enforcing least privilege alongside `WithFields`
  - `hooks`, `services`, `schema`, `description`
- `checksums.sha256`: deterministic SHA-256 manifest verified across all packaged files on `UploadZIP` and `compctl verify -cross`.
- Deterministic config merge precedence (`bundle.ResolveEffectiveConfig`):
  `Schema Defaults -> Bundle default_config -> Pipeline explicit instance.config`.

## 4. Packaging & Verification CLI (`cmd/compctl`)

```bash
go build -o ./bin/compctl ./cmd/compctl

# Multi-platform compile, checksum generation & ZIP packing
./bin/compctl pack -src ./examples/components/echo_guard -out ./bin/component-multiarch.zip \
  -platforms linux/amd64,linux/arm64,darwin/arm64 -protocol 2

# Cross-verify all declared platforms, checksums, schemas & allowed_fields
./bin/compctl verify -zip ./bin/component-multiarch.zip -cross
```

CI automation helper: [build-component-multiarch.sh](file:///Users/lelin/antigravity/llm-gateway/scripts/build-component-multiarch.sh).

### Immutability & Security Gates (`internal/bundle/store.go`, `internal/replica/store.go`)

- Rejects path traversal (`..`, non-canonical segments, backslashes, leading `/`), symlinks, non-regular files, and zip bombs.
- Enforces immutable `(package_id, version) -> package_digest` (`ErrImmutableArtifactConflict`) and CAS desired-revision checks (`ErrRevisionConflict`).
- Requires two-step governance (`UploadZIP` -> `Approve` -> host-platform binary extraction + SHA-256 check + `Install` UDS Handshake).

## 5. Reference Examples (`examples/components/`)

1. [echo_guard](file:///Users/lelin/antigravity/llm-gateway/examples/components/echo_guard/main.go): Multi-hook Worker (`sdk_protocol: "2"`, explicit `WithFields`).
2. [secret_guard_worker](file:///Users/lelin/antigravity/llm-gateway/examples/components/secret_guard_worker/main.go): Fail-closed SecretGuard Worker (`sdk_protocol: "2"`, `H02` `FieldLogicalRequestBody` + `H11` `FieldNativeRequestBody`).
3. [sse_buf_worker](file:///Users/lelin/antigravity/llm-gateway/examples/components/sse_buf_worker/main.go): Cascading `H08`/`H09` SSE filter Worker declaring `FieldResponseEventMeta` + `FieldResponseEventRaw`.
4. [noop_bench_worker](file:///Users/lelin/antigravity/llm-gateway/examples/components/noop_bench_worker/main.go): Multi-mode ablation benchmark Worker (`meta` / `body` / `legacy` controlled via `-ldflags "-X main.noopFieldMode=..."`).
5. [canary_router_worker](file:///Users/lelin/antigravity/llm-gateway/examples/components/canary_router_worker/main.go): Full v1.4/v1.5 reference Component ZIP implementing `model` (`ctx.SetLogicalModel` at H02) & `channel` (`ctx.SetTarget` at H03), `GroupIDs`/allowlist/exclude/sticky session split, `ctx.Log`, `ctx.Trace`, `ctx.Metrics` (Counter/Gauge/Histogram), `ctx.State.Get`/`CompareAndSet("release_view", ...)`, and all 7 generic Dashboard widgets.

## 6. v1.4 / v1.5 Observability, Capabilities & ScopedState SDK (`D73`–`D83`)

1. **HookContext Telemetry & State API (`pkg/componentsdk/observability.go`)**:
   - `ctx.Log.Debug/Info/Warn/Error(msg, kv...)`: Structured logs sanitized via `SanitizeSDKString` (secrets redacted, newlines stripped) and buffered in bounded async queue (`512` logs, flushed every `500ms` or `64` items, drained gracefully via `Drain(800ms)`).
   - `sp := ctx.Trace.Start(name, kv...)` -> `sp.SetAttr(k, v)`, `sp.RecordError(err)`, `sp.End()`: Nested Worker-internal spans linked to Master `TraceID`/`InvocationID`/`AttemptID`, measured with Go monotonic clocks inside the Worker.
   - `ctx.Metrics` (aliased as `ctx.Stats`): `Counter(name).With(kv...).Add(v)`, `Gauge(name).Set(v)`, `Histogram(name, bounds...).Observe(v)`. Aggregates per-minute in-process, filters high-cardinality/secret label keys (`request_id`, `trace_id`, `authorization`, `api_key`, etc.), and discards `NaN`/`Inf`.
   - `ctx.State.Get(stateKey)` / `ctx.State.CompareAndSet(stateKey, expectedRev, releaseID, schemaVersion, payload)`: Authoritative optimistic-CAS scoped state persisted by Master (`MemoryStore` / PostgreSQL `gateway_component_states`); returns `sdk.ErrStateRevisionConflict` on stale revision.
   - `ctx.SetLogicalModel(model)`: Lightweight H02 model rewrite without cloning request messages; `ctx.Identity().GroupIDs` exposes caller groups.
2. **Self-Describing `manifest.yaml` Descriptors**:
   - `capabilities`: `[{name, version, required}]` (`telemetry_batch@1`, `scoped_state@1`, ...).
   - `observability.metrics`: `counter|gauge|histogram` descriptors, `unit`, `semantic_version`, `aggregation` (`sum|latest|max|min|avg|per_replica|bucket_merge`), `buckets`, and bounded `dimensions`.
   - `state_views`: `[name, schema_version, tenant_scoped, fields]` (`secret: true` fields rejected for UI display).
   - `dashboard`: Up to 32 read-only generic widgets of types `number|timeseries|distribution|table|progress|status|steps` backed strictly by `config`, `metric`, or `state` (`ValidateComponentDescriptors` blocks HTML/XSS/`$.`/SQL/undeclared refs).
