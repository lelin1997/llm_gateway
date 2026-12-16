# LLM Gateway v1.2 UDS IPC Protocol (`sdk_protocol: "1"`)

## 1. Design Scope & Transport Model

- **Process Topology**: Master Kernel process + per-(package_id, version, digest, generation) local Worker OS processes managed by `internal/worker.Supervisor`.
- **IPC Channel**: Persistent multiplexed Unix Domain Socket (`net.Listen("unix", sockPath)`), socket file permissions hardened to `0600`.
- **macOS `sun_path` Constraint**: `Supervisor` resolves its bundle/work root via `filepath.Abs` and maps sockets to compact `/tmp/lgw-<pid>-<hash>` paths when the parent socket path length exceeds `60` bytes to satisfy macOS `104`-byte `sun_path` limits.
- **No Shared Memory / No Independent Microservices**: All data payloads, configuration, state patches, SSE stream events, and reverse service calls travel exclusively over the persistent multiplexed UDS link.

## 2. Wire Framing Codec (`pkg/componentsdk/protocol.go`)

Each frame is written atomically via `WriteFrame` in a single coalesced `Write()` syscall of `16 + len(Payload)` bytes:

| Offset | Size (Bytes) | Field | Value / Notes |
| --- | --- | --- | --- |
| `0` | `2` | Magic | `'L'`, `'G'` (`0x4c 0x47`) |
| `2` | `1` | Wire Version | `1` (`wireVersion1`) |
| `3` | `1` | Frame Type | `FrameType` (`1..15`) |
| `4` | `8` | Call ID | Big-endian `uint64` request correlation ID (`MuxConn` inflight map) |
| `12` | `4` | Payload Length | Big-endian `uint32`, strictly bounded by `MaxFramePayloadBytes = 4 MiB` |
| `16` | `N` | Payload | JSON-encoded control/hook/service message |

### Frame Types

- `1 / 2` (`FrameHandshakeReq` / `FrameHandshakeResp`): Verifies `protocol_version == "1"`, component ID/version, declared Hooks, Services, and Schema probe.
- `3 / 4` (`FrameHealthReq` / `FrameHealthResp`): Worker liveness probe.
- `5 / 6` (`FrameConfigureReq` / `FrameConfigureResp`): Creates/updates Worker component instance configuration and schema defaults.
- `7 / 8` (`FrameReleaseReq` / `FrameReleaseResp`): Releases old-generation instances during Worker drain/shutdown.
- `9 / 10` (`FrameHookReq` / `FrameHookResp`): Dispatches any of the 11 Gateway Hooks (`H01`..`H11`) with Hook-scoped read projection and returns Action + `HookPatch` + SSE output events.
- `11` (`FrameCancel`): Propagates request/context cancellation (`CallID`) to cancel active Worker handler `ctx.Done()`.
- `12 / 13` (`FrameServiceReq` / `FrameServiceResp`): Worker-to-Master reverse RPC over the same multiplexed connection.
- `14 / 15` (`FrameShutdownReq` / `FrameShutdownResp`): Graceful Worker drain and process exit.

## 3. Lifecycle, Hooks, Patches & Security Invariants

1. **Handshake Verification Gate**: On `Install` and on every Worker startup, `Supervisor` probes the Worker via `FrameHandshakeReq`. Mismatches on `protocol_version`, component `id`, `version`, or declared `hooks` vs manifest fail closed and reject installation/startup.
2. **Zero-Partial Hook Patch Matrix**: Master (`internal/worker.Adapter` & `internal/kernel`) validates every `HookPatch` returned in `FrameHookResp` against the Hook's write permission matrix before mutating any state. An illegal field mutation (for example modifying `LogicalRequest` during a forbidden Hook) rejects the entire patch cleanly with zero partial mutation.
3. **Request / Stream Isolation & Bounded Local State**: Each `(instance, request)` and `(instance, stream)` maintains isolated local state buckets in `pkg/componentsdk.HookContext`, cleaned up cleanly on cancel or `OnRequestComplete` (`H10`).
4. **Reverse Core Services (Capability-Gated & Bounded)**:
   - `approved_detector_call`: Invokes a tenant-authorized external detector resource from `internal/resources.Registry` via Master's SSRF-protected `transport.SafeTransport`, enforcing tenant ownership checks, `DeadlineUnixMilli` propagation, and `RecursionDepth` guard.
   - `inc_metric`: Reports component-scoped counters to Master's `core.Metrics`.
   - `record_audit`: Emits structured events into Master's `core.AuditLogger`.
5. **Streaming SSE Buffering & Cascading EOF**: `OnResponseData` (`H08`) and `OnResponseEnd` (`H09`) support multi-component buffering/rewriting over UDS IPC without holding locks across I/O; client cancel discards buffered chunks and skips `H09` EOF flushing cleanly.
6. **Crash Isolation & Fail-Closed / Fail-Open Execution**: Worker process exit or UDS pipe closure immediately fails all pending inflight calls; `Supervisor` recovers the Worker asynchronously with backoff while non-mandatory components obey policy fail-open/fail-closed rules and mandatory components fail closed.
