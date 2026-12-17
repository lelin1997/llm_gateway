# LLM Gateway v1.4 + v1.5 性能评测报告

- **测试机器**: `darwin/arm64`，`14 CPU`，`Go go1.24.3`
- **基准工具**: [cmd/bench-v14/main.go](file:///Users/lelin/antigravity/llm-gateway/cmd/bench-v14/main.go)
- **原始日志**: [docs/evidence/v14-v15-bench-raw.txt](file:///Users/lelin/antigravity/llm-gateway/docs/evidence/v14-v15-bench-raw.txt)

## 1. HTTP 多 Worker 扩展性与遥测开关对比（1 KiB Payload，`conc=16`，`reqs=300`）

| 场景 | Workers | 遥测状态 | 吞吐 (RPS) | P50 | P95 | P99 | Alloc/op | 入库刷盘 / 丢弃 / 错误 |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| 基线无外部 Worker | `00` | `telemetry_off` | `10,896.3` | `1.383ms` | `2.647ms` | `3.612ms` | `104.7 KiB` | `off` |
| 基线无外部 Worker | `00` | `telemetry_on` | `18,766.1` | `648µs` | `2.059ms` | `2.841ms` | `88.7 KiB` | `flushed=0 drops=0/0/0 err=0` |
| `noop_bench_worker` x5 | `05` | `telemetry_off` | `3,109.8` | `5.017ms` | `6.376ms` | `6.876ms` | `175.9 KiB` | `off` |
| `noop_bench_worker` x5 | `05` | `telemetry_on` | `3,101.2` | `5.121ms` | `6.150ms` | `6.389ms` | `176.8 KiB` | `flushed=1 drops=0/0/0 err=0` |
| `noop_bench_worker` x10 | `10` | `telemetry_off` | `1,765.0` | `9.043ms` | `10.133ms` | `10.511ms` | `238.5 KiB` | `off` |
| `noop_bench_worker` x10 | `10` | `telemetry_on` | `1,825.9` | `8.771ms` | `9.890ms` | `10.165ms` | `250.4 KiB` | `flushed=1 drops=0/0/0 err=0` |
| `noop_bench_worker` x20 | `20` | `telemetry_off` | `848.0` | `18.023ms` | `25.998ms` | `28.431ms` | `378.8 KiB` | `off` |
| `noop_bench_worker` x20 | `20` | `telemetry_on` | `903.5` | `17.139ms` | `19.423ms` | `25.684ms` | `393.4 KiB` | `flushed=1 drops=0/0/0 err=0` |

## 2. `canary_router_worker` 高频遥测（Log+Trace+Metrics+CAS）与并发控制台轮询

| 模式 | 吞吐 (RPS) | P50 | P95 | P99 | Alloc/op | 入库刷盘 / 丢弃 / 错误 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `canary_tel_off` (仅网关遥测关闭) | `6,953.8` | `1.390ms` | `11.117ms` | `11.564ms` | `92.0 KiB` | `off` |
| `canary_tel_on` (全量 SDK+网关遥测开启) | `8,477.7` | `1.845ms` | `2.767ms` | `3.079ms` | `124.1 KiB` | `flushed=19 drops=0/0/0 err=0` |
| `canary_tel_ui_poll` (含每 15ms 并发轮询 Dashboard+Traces) | `8,157.0` | `1.903ms` | `2.908ms` | `3.437ms` | `126.7 KiB` | `flushed=22 drops=0/0/0 err=0` |

## 3. SSE 流式遥测开关对比（`sse_buf_worker`，`80` 并发流 × `20` 事件）

| 模式 | 完成 / 错误 | TTFT P50 | TTFT P99 | Total P99 | Heap | 结束 Goroutines |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `telemetry=false` | `80 / 0` | `12.864ms` | `17.817ms` | `29.146ms` | `21.4 MB` | `25` |
| `telemetry=true` | `80 / 0` | `11.225ms` | `13.310ms` | `25.892ms` | `14.5 MB` | `24` |

## 4. 关键性能结论

- `MuxConn` 双优先级发送队列与有界异步批聚合将网关热路径遥测开销控制在误差范围内（`05/10/20` Worker 下 P99 未出现显著退化，SSE 流完成 0 错误且 Goroutines 稳定无泄漏）。
- 即便并发执行高频率 Dashboard 与 Trace 轮询，业务吞吐仅变化 `-3.8%`（`8477.7 -> 8157.0 RPS`），P99 维持在 `3.437ms`，`drops=0/0/0` 且 `err=0`。
