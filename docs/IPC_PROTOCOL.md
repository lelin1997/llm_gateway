# LLM Gateway v1.3 UDS IPC Protocol (`sdk_protocol: "1"` & `"2"`)

## 1. Design Scope & Transport Model

- **Process Topology**: Master Kernel process + shared per-`(package_id, version, digest, generation)` local Worker OS processes managed by `internal/worker.Supervisor`. Unchanged pipeline reloads reuse running Workers via atomic refcounts (`mountedInstance.refs`) with 0 restarts.
- **IPC Channel**: Persistent multiplexed Unix Domain Socket (`net.Listen("unix", sockPath)`), socket file permissions hardened to `0600`.
- **macOS `sun_path` Constraint**: `Supervisor` resolves its bundle/work root via `filepath.Abs` and maps sockets to compact `/tmp/lgw-<pid>-<hash>` paths when the parent socket path length exceeds `60` bytes to satisfy macOS `104`-byte `sun_path` limits.
- **No Shared Memory / No Independent Microservices**: All data payloads, configuration, state patches, SSE stream events, and reverse service calls travel exclusively over the persistent multiplexed UDS link.

## 2. Wire Framing Codec (`pkg/componentsdk/protocol.go`)

Both protocol `"1"` and `"2"` share the 16-byte fixed frame header written via `WriteFrame` (using `sync.Pool` frame buffers up to `256 KiB`):

| Offset | Size (Bytes) | Field | Value / Notes |
| --- | --- | --- | --- |
| `0` | `2` | Magic | `'L'`, `'G'` (`0x4c 0x47`) |
| `2` | `1` | Wire Version | `1` (`WireVersion1`, v1 JSON+Base64) or `2` (`WireVersion2`, hybrid JSON+raw binary) |
| `3` | `1` | Frame Type | `FrameType` (`1..15`) |
| `4` | `8` | Call ID | Big-endian `uint64` request correlation ID (`MuxConn` inflight map) |
| `12` | `4` | Payload Length | Big-endian `uint32`, strictly bounded by `MaxFramePayloadBytes = 4 MiB` |
| `16` | `N` | Payload | Wire v1: JSON payload · Wire v2: `[4B metadataLen][JSON metadata][raw binary segments]` |

### Protocol v2 Hybrid Binary Payload Layout (`D71`)

For `WireVersion2` frames carrying large or binary payloads (`FrameHookReq`, `FrameHookResp`, `FrameServiceReq`, `FrameServiceResp`):

1. **4-Byte Big-Endian `metadataLen`**: strictly validated (`1 <= metadataLen`, `4 + metadataLen <= len(Payload)`).
2. **UTF-8 JSON Metadata**: lightweight envelope excluding bulk bytes (`LogicalRequest`, `NativeRequest.Body`, `StreamEvent.RawData`, `HookPatch.LogicalRequest`, `HookPatch.NativeBody`, `ServiceCall*.Body`) plus an ordered descriptor list `Segments []BinarySegmentDesc` (`{"kind": "...", "length": N}`).
3. **Raw Binary Segments** (zero Base64 inflation):
   - `logical_body` — serialized `sdk.LogicalRequest` (supplied directly via per-request `EncodeCache` `PreEncodedLogical` when multiple body-reading Workers run on the same content revision)
   - `native_body` — raw upstream request bytes (`H11OnUpstreamRequestReady`)
   - `stream_raw` — raw SSE chunk bytes (`H05OnUpstreamData`, `H08OnResponseData`)
   - `patch_logical_body` / `patch_native_body` — typed mutations returned from Worker in `HookPatch`
   - `service_body` — Worker reverse RPC request/response bodies (`approved_detector_call`)
4. **Strict Decoding Guards (`DecodeV2Payload` / `SliceV2Segments`)**:
   - Rejects truncated `< 4B` headers, `metadataLen == 0`, `4 + metadataLen > payloadLen`, `payloadLen > 4 MiB`, unknown/duplicate segment `kind`, `uint64` offset overflow, segment overflow past tail, and any trailing garbage bytes (`sum != len(rawTail)`).

### Handshake Negotiation (`v1` / `v2` Compatibility)

- Control frames (`Handshake`, `Health`, `Configure`, `Release`, `Cancel`, `Shutdown`) remain clean JSON across versions.
- `HandshakeReq` advertises `ProtocolVersion` and `SupportedProtocols` (default `["2", "1"]`; pinned to `["1"]` when manifest `sdk_protocol: "1"`).
- `workerServer.negotiateProtocol` selects the highest mutually supported protocol (`"2"` over `"1"`), pins `wireVer` per Worker generation, and returns it in `HandshakeResp.ProtocolVersion`. Master and Worker can run mixed `"1"` + `"2"` Workers simultaneously and reload `"1" <-> "2"` smoothly.

## 3. Handler Field Projection, Patches & Security Invariants

1. **Handshake & Handler Field Mask Compilation (`D70`)**: Workers declare required/optional fields via `WithFields` / `WithOptionalFields`. On install and startup, Master compiles `EffectiveMask = Declared ∩ ManifestAllowed ∩ HookLegalMask` (`uint32` O(1) bitset). Missing required fields or wrong-Hook fields fail closed; unannotated legacy handlers fall back to `LegacyHookMask` and expose `legacy_projection: true` in Worker status.
2. **Runtime Projection & Request-Scoped Encoding Reuse**: Metadata-only handlers (`FieldLogicalModel` / `FieldLogicalMetadata`) use `RequestContext.LogicalModel()` / `LogicalMetadata()` without cloning or transmitting `Messages`; body-reading v2 handlers share immutable encoded `logical_body` slices via bounded `RequestContext.EncodeCache` (16 entries / 8 MiB max, keyed by `(Kind, Mask, ContentRevision, WireVer)`, cleared on `H10` / `Cancel`).
3. **Zero-Partial Hook Patch Matrix & Reverse Services**: All `HookPatch` rules, `Request/Stream` state cleanup (`H09`/`H10`), reverse core services (`approved_detector_call`, `inc_metric`, `record_audit`), SSE cascading EOF, and fail-closed mandatory guards remain strictly enforced.

## 4. v1.4 / v1.5 Observability, Capabilities & ScopedState IPC Extensions (`D73`–`D83`)

1. **Priority-Tiered MuxConn Write Queue**:
   - `MuxConn` uses a single `writeLoop` with strict priority: high-priority control/Hook frames (`highWriteCh`, `FrameType 1..15` & `17..18`) ALWAYS drain before low-priority async telemetry batches (`lowWriteCh`, `FrameTelemetryBatch = 16`, non-blocking `NotifyLowPriority`). Full telemetry buffers drop non-blockingly and NEVER stall business Hook calls.
2. **New Frames (`pkg/componentsdk/protocol.go`)**:
   - `FrameTelemetryBatch (16)`: `TelemetryBatchMsg` (`MaxTelemetryFrameBytes = 128 KiB`, chunked when exceeding limit). Master rejects/truncates forged component attribution and binds `component_id`, `component_version`, `package_digest`, `worker_generation`, `replica_id`, and `tenant_scope` exclusively from Supervisor metadata and bounded TTL Invocation Registry (`32768` cap, `60s` TTL).
   - `FrameStateReq (17)` / `FrameStateResp (18)`: `StateOpReq` (`op: get | cas`, `state_key`, `expected_rev`, `release_id`, `schema_version`, `payload`) & `StateOpResp` (`found`, `revision`, `conflict`, `payload`). Enforces `scoped_state@1` capability, declared `state_views`, active scope check, and cross-tenant isolation.
3. **Handshake Capability Negotiation & Identity/Patch Extensions**:
   - `HandshakeReq.HostCapabilities` advertises Master capabilities (`telemetry_batch@1`, `scoped_state@1`, `approved_detector_call`, `inc_metric`, `record_audit`).
   - `HandshakeResp.RequiredCapabilities` fails closed at startup/install if any required capability is unsupported.
   - `Identity.GroupIDs` forwards verified caller group memberships; `InvokeHookReq` supplies Master-generated `TraceID`, `InvocationID`, `AttemptID`, `ParentSpanID`, and `Candidate` flags.
   - `HookPatch.SetLogicalModel` enables `H02OnRequestReady` zero-body model rewrites; `H03BeforeUpstreamAttempt` channel switching via `HookPatch.Target` resolves strictly from Master's `AttemptContext.ModelCatalog()` after enforcing `id.AllowsModel` / `id.AllowsChannel` and calling `MarkTargetAuthorized()`.
