# LLM Gateway v1.2 Performance Benchmark Report (A12-08)

## 1. Benchmark Environment & Methodology

- **Benchmark Tool**: `go run ./cmd/bench-v12 -json-reqs 1000 -json-conc 32 -sse-streams 200 -sse-events 30`
- **Raw Output**: [v12-bench-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v12-bench-raw.txt)
- **Host / Runtime**: `go1.24.3`, `darwin/arm64`, `cpus=14`, `GOMAXPROCS=14`
- **Test Workload**:
  - **Part A (1 KiB JSON Scaling)**: `1000` requests at concurrency `32` against local mock upstream across `0`, `5`, `10`, and `20` Worker components (`noop_bench_worker`, invoking `5` Hooks per request over persistent multiplexed UDS IPC).
  - **Part B (Concurrent SSE Streaming)**: `200` concurrent SSE streams × `30` events at `10 ev/s` (`with_workers=false` vs `with_workers=true` with buffering Worker `sse_buf_worker`).
  - **Part C (Single-Hop UDS IPC Payload Sweep)**: Isolated single-hop IPC latency & heap allocations across `metadata_0B`, `1KiB`, `10KiB`, `100KiB`, and `1MiB`.
  - **Part D (Dual-Generation Reload Overhead)**: `5` live `v1 <-> v2` hot reloads while continuously serving concurrent HTTP requests.

## 2. Measured Results (Verbatim from `v12-bench-raw.txt`)

### Part A: 1 KiB JSON Request Scaling

| Worker Components | IPC Hops / Req | Throughput (RPS) | p50 | p95 | p99 | Extra p99 vs Baseline | Errors | Alloc / Req | GC Cycles | Go Sys Mem |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `0` (in-process) | `0` | `15557.9` | `1.637ms` | `5.008ms` | `6.348ms` | `0ms` | `0` | `91.2 KiB` | `48` | `25.8 MiB` |
| `5` Workers | `25` | `3965.1` | `7.987ms` | `9.624ms` | `10.098ms` | `+3.750ms` | `0` | `215.9 KiB` | `101` | `41.8 MiB` |
| `10` Workers | `50` | `2259.2` | `14.130ms` | `15.635ms` | `16.366ms` | `+10.019ms` | `0` | `327.7 KiB` | `86` | `41.8 MiB` |
| `20` Workers | `100` | `1154.5` | `27.631ms` | `29.987ms` | `31.648ms` | `+25.300ms` | `0` | `566.3 KiB` | `105` | `49.8 MiB` |

### Part B: Concurrent SSE Streaming (200 Streams × 30 Events @ 10 ev/s)

| Mode | Elapsed | p50 Stream Duration | p99 Stream Duration | Errors | Goroutines | Go Sys Mem |
| --- | --- | --- | --- | --- | --- | --- |
| `with_workers=false` | `3.064s` | `3.041s` | `3.061s` | `0` | `609` | `82.8 MiB` |
| `with_workers=true` | `3.050s` | `3.029s` | `3.048s` | `0` | `617` | `99.3 MiB` |

### Part C: Single-Hop UDS IPC Payload Sweep

| Payload Size | Iterations | p50 Latency | p99 Latency | Alloc / Hop |
| --- | --- | --- | --- | --- |
| `metadata_0B` | `100` | `383.5µs` | `624.7µs` | `68.1 KiB` |
| `1KiB` | `100` | `431.6µs` | `784.7µs` | `97.6 KiB` |
| `10KiB` | `100` | `765.0µs` | `1.537ms` | `421.4 KiB` |
| `100KiB` | `30` | `4.040ms` | `4.493ms` | `3894.2 KiB` |
| `1MiB` | `30` | `34.221ms` | `36.034ms` | `38670.0 KiB` |

### Part D: Dual-Generation Reload Under Concurrent Traffic

- **Reloads Executed**: `5` (`v1 <-> v2` live swaps)
- **Reload Control-Plane Durations**: `[248.973ms, 12.687ms, 11.189ms, 16.692ms, 12.552ms]` (first reload cold-starts target version; subsequent warm swaps complete in `11.2ms–16.7ms`)
- **Concurrent Data-Plane Requests Served**: `8409`
- **Data-Plane Errors**: `0`

## 3. Honest Analysis & External Verification Boundary

1. **A12-08 Local vs Pod Scope**:
   - `5` Worker components (`25` sequential UDS IPC hops/request) adds `+3.75ms` p99 latency (well within `10ms`).
   - `10` Worker components (`50` sequential UDS IPC hops/request) sits at `+10.02ms` extra p99 (~`0.20ms` average p99 cost per sequential IPC hop).
   - `20` Worker components (`100` sequential UDS IPC hops/request) adds `+25.30ms` extra p99 under `JSON` serialization over UDS.
   - `200` concurrent SSE streams with active Worker buffering show effectively `0ms` extra p99 degradation (`3.048s` vs `3.061s` baseline) and `+8` goroutines.
   - `8409` concurrent requests across `5` live dual-generation reloads incurred `0` errors.
2. **External Boundary**: The full A12-08 15-minute `4 vCPU / 8 GiB` container/Pod endurance soak was **not** executed locally due to the absence of Kubernetes/container pod runtime in this environment (`kubectl not found`). Local evidence covers the short burst `cmd/bench-v12` run above cleanly without error.
