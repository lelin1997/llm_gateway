# LLM Gateway v1.2 Component SDK & Packaging Guide

## 1. Overview

`pkg/componentsdk` is the sole public Go SDK dependency for external Worker components in LLM Gateway v1.2. Component authors implement `componentsdk.Component` without importing any `internal/...` gateway packages, package their binary and metadata into a signed/digested `.zip` archive via `cmd/compctl`, and upload/approve/install it via Web Console or Admin API.

## 2. Implementing a Worker Component

1. Define a `componentsdk.ComponentSpec`:
   - `ID`, `Version`, `Description`
   - `Services`: subset of `approved_detector_call`, `inc_metric`, `record_audit`
   - `Schema`: default/probed JSON Schema map (matching `config.schema.json`)
   - `Factory`: `func(instanceID string, cfg map[string]any) (componentsdk.Component, error)`
2. Implement `Register(r componentsdk.Registrar)` on your component type using any of the 11 Lifecycle Hooks (`OnRequestHeaders` .. `OnRequestComplete`).
3. Inside Hook callbacks, use `*componentsdk.HookContext`:
   - **Read Projection**: `RequestHeaders()`, `LogicalRequest()`, `Target()`, `NativeRequest()`, `UpstreamHeaders()`, `AttemptOutcome()`, `ResponseStatus()`, `ResponseHeaders()`, `Identity()`.
   - **Typed Patch Mutations**: `SetRequestHeader`, `DelRequestHeader`, `SetLogicalRequest`, `ApproveContent`, `SetTarget`, `SetNativeBody`, `SetNativeHeader`, `SetResponseStatus`, `SetResponseHeader`.
   - **Local State**: `GetRequestState`/`SetRequestState`, `GetStreamState`/`SetStreamState`.
   - **Core Services**: `CallApprovedDetector(resourceID, body)`, `IncMetric(name, labels, value)`, `RecordAudit(eventType, outcome, meta)`.
4. Call `componentsdk.Run(spec)` in `main()`.

## 3. Package Layout (`manifest.yaml` & `config.schema.json`)

A valid `.zip` package contains:

- `manifest.yaml`:
  - `id`, `version`, `sdk_protocol: "1"`, `entrypoint` (relative regular executable, e.g. `bin/echo_guard`), `platform`, `hooks`, `services`, `schema`, `description`, `sha256` checksum manifest (`checksums.sha256` / entrypoint digest).
- `config.schema.json`:
  - Standard JSON Schema (`type: object`, `properties`, `required`, `minimum`/`maximum`, `enum`, nested `object`/`array`, `additionalProperties`).
  - Supported UI & validation extensions:
    - `"x-resource-type": "detector"`: renders Web dropdown bound to authorized resources in `ApprovedResource` catalog (`/api/v1/resources`).
    - `"x-secret-ref": true`: renders Web dropdown bound to `EncryptedCredentialStore` references (`/api/v1/credentials`).
    - `"x-visible-when"`: declarative conditional visibility in Web JSON Schema forms.
- Compiled binary at `manifest.entrypoint` (built cleanly with `CGO_ENABLED=0` or platform-native Go build).

## 4. Packaging & Verification CLI (`cmd/compctl`)

```bash
# Build compctl CLI
go build -o ./bin/compctl ./cmd/compctl

# Compile Worker binary and generate verifiable ZIP bundle
./bin/compctl pack -src ./examples/components/echo_guard -out ./echo_guard-1.0.0.zip

# Verify ZIP archive security gates, manifest, schema, and SHA-256 digests locally
./bin/compctl verify -zip ./echo_guard-1.0.0.zip
```

### ZIP Security Gates (`internal/bundle/store.go`)

- Rejects path traversal (`..`, non-canonical segments, backslashes, leading `/`).
- Rejects symlinks and non-regular files.
- Rejects zip bombs (enforces size limits).
- Rejects invalid `sdk_protocol != "1"`, invalid hook/service names, invalid JSON Schema, or mismatched SHA-256 checksums.
- Requires two-step governance (`UploadZIP` -> `Approve` by `platform_admin` -> `Install` with UDS Handshake verification).

## 5. Reference Examples (`examples/components/`)

1. `examples/components/echo_guard`: Multi-hook (`H01`, `H02`, `H08`, `H09`, `H10`) reference Worker showcasing full `config.schema.json` UI rendering, `x-resource-type` & `x-secret-ref`, blocking tags, and SSE chunk filtering.
2. `examples/components/secret_guard_worker`: Standalone Worker implementation of SecretGuard running over UDS IPC (`sdk_protocol: "1"`).
3. `examples/components/sse_buf_worker`: SSE buffering/transforming Worker validating multi-stage `OnResponseData` / `OnResponseEnd` cascades.
4. `examples/components/noop_bench_worker`: Minimal 5-hook pass-through Worker used by `cmd/bench-v12` to isolate UDS IPC overhead.
