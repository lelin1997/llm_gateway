package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/metering"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/quota"
	"github.com/lelin1997/llm_gateway/internal/transport"
)

type noopComp struct {
	id string
}

func (n *noopComp) Descriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{Type: "noop_light", Version: "1.0.0"}
}

func (n *noopComp) Register(r kernel.Registrar) {
	r.OnRequestHeaders(func(_ *kernel.RequestContext) kernel.Action { return kernel.Continue() })
	r.OnRequestReady(func(_ *kernel.RequestContext) kernel.Action { return kernel.Continue() })
	r.BeforeUpstreamAttempt(func(_ *kernel.AttemptContext) kernel.Action { return kernel.Continue() })
	r.OnResponseHeaders(func(_ *kernel.StreamContext) kernel.Action { return kernel.Continue() })
	r.OnRequestComplete(func(_ *kernel.RequestContext) kernel.Action { return kernel.Continue() })
}

func main() {
	pgDSN := flag.String("pg-dsn", os.Getenv("TEST_PG_DSN"), "Optional PG DSN for isolated ledger bench")
	redisAddr := flag.String("redis-addr", os.Getenv("TEST_REDIS_ADDR"), "Optional Redis addr for isolated quota bench")
	jsonReqs := flag.Int("json-reqs", 2000, "Total JSON requests per benchmark tier")
	jsonConc := flag.Int("json-conc", 32, "Concurrency for JSON benchmark")
	sseStreams := flag.Int("sse-streams", 200, "Concurrent SSE streams")
	sseDurationSec := flag.Int("sse-sec", 10, "Duration in seconds per SSE stream (10 events/sec)")
	flag.Parse()

	// 1 KiB payload & 1 KiB mock response
	prompt1K := strings.Repeat("A", 920)
	reply1K := strings.Repeat("B", 920)
	jsonBody := []byte(fmt.Sprintf(`{"model":"gpt-mock","messages":[{"role":"user","content":"%s"}]}`, prompt1K))
	sseBody := []byte(fmt.Sprintf(`{"model":"gpt-mock","stream":true,"messages":[{"role":"user","content":"%s"}]}`, prompt1K))

	upSrv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, body []byte, w http.ResponseWriter) {
		if bytes.Contains(body, []byte(`"stream":true`)) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher := w.(http.Flusher)
			totalEvents := *sseDurationSec * 10
			for i := 0; i < totalEvents; i++ {
				if i > 0 {
					time.Sleep(100 * time.Millisecond) // 10 events/sec
				}
				_, _ = fmt.Fprintf(w, "data: {\"id\":\"%d\",\"model\":\"gpt-mock\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ev-%d\"}}]}\n\n", i, i)
				flusher.Flush()
			}
			_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
			flusher.Flush()
			return
		}
		provider.WriteMockJSONResponse(w, "gpt-mock", reply1K, core.Usage{PromptTokens: 250, CompletionTokens: 250, TotalTokens: 500})
	})
	defer upSrv.Close()

	fmt.Printf("=== LLM Gateway v1.1 Performance Benchmark ===\n")
	fmt.Printf("GOMAXPROCS=%d CPU=%d OS=%s/%s\n\n", runtime.GOMAXPROCS(0), runtime.NumCPU(), runtime.GOOS, runtime.GOARCH)

	// 1. Direct Upstream Baseline
	directStats := runHTTPBench(upSrv.URL+"/v1/chat/completions", "", jsonBody, *jsonReqs, *jsonConc)
	printBenchStats("Direct Upstream (Baseline 1KiB JSON)", directStats, 0)

	// 2. Gateway with 0, 5, 10, 20 lightweight components
	for _, compCount := range []int{0, 5, 10, 20} {
		gwURL, cleanup := startBenchGateway(upSrv.URL+"/v1/chat/completions", compCount)
		stats := runHTTPBench(gwURL+"/v1/chat/completions", "bench-key", jsonBody, *jsonReqs, *jsonConc)
		printBenchStats(fmt.Sprintf("Gateway (%d lightweight components, 1KiB JSON)", compCount), stats, directStats.p99Ms)
		cleanup()
	}

	// 3. SSE 200 concurrent streams, 10 events/sec
	gwSSEURL, cleanupSSE := startBenchGateway(upSrv.URL+"/v1/chat/completions", 5)
	sseStats := runSSEBench(gwSSEURL+"/v1/chat/completions", "bench-key", sseBody, *sseStreams, *sseDurationSec)
	cleanupSSE()
	fmt.Printf("\n[SSE Concurrency: %d streams x %ds @ 10 ev/s]\n", *sseStreams, *sseDurationSec)
	fmt.Printf("  completed=%d errors=%d total_events=%d\n", sseStats.completed, sseStats.errors, sseStats.totalEvents)
	fmt.Printf("  TTFT: P50=%.2fms P95=%.2fms P99=%.2fms\n", sseStats.ttftP50, sseStats.ttftP95, sseStats.ttftP99)
	fmt.Printf("  Inter-event jitter/latency: P50=%.2fms P95=%.2fms P99=%.2fms\n", sseStats.evP50, sseStats.evP95, sseStats.evP99)
	fmt.Printf("  Peak HeapAlloc=%.2fMB PeakGoroutines=%d\n", sseStats.peakHeapMB, sseStats.peakGoroutines)

	// 4. Isolated Redis / PG / SecretGuard micro-overheads
	if *redisAddr != "" {
		rq, err := quota.NewRedisQuotaEngine(*redisAddr, "bench")
		if err == nil {
			defer rq.Close()
			var lats []float64
			for i := 0; i < 300; i++ {
				t0 := time.Now()
				lid := fmt.Sprintf("b-%d", i)
				_ = rq.Reserve(context.Background(), core.QuotaReserveRequest{
					LeaseID: lid, TenantID: "tb", Model: "m", Channel: "c",
					EstimatedTokens: 100, RPMLimit: 100000, TPMLimit: 10000000, ConcurrencyLimit: 1000, LeaseTTL: 5 * time.Second,
				})
				_ = rq.Settle(context.Background(), core.QuotaSettleRequest{
					LeaseID: lid, TenantID: "tb", Model: "m", Channel: "c", ReservedTokens: 100, ActualTokens: 80, ReservedAt: t0,
				})
				lats = append(lats, float64(time.Since(t0).Microseconds())/1000.0)
			}
			p50, p95, p99 := percentiles(lats)
			fmt.Printf("\n[Isolated Redis Reserve+Settle (n=300)]: P50=%.2fms P95=%.2fms P99=%.2fms\n", p50, p95, p99)
		}
	}
	if *pgDSN != "" {
		pg, err := metering.NewPGLedger(context.Background(), *pgDSN)
		if err == nil {
			defer pg.Close()
			_ = pg.EnsureSchema(context.Background())
			var lats []float64
			for i := 0; i < 200; i++ {
				t0 := time.Now()
				aid := fmt.Sprintf("bench-%d-%d:1", time.Now().UnixNano(), i)
				_ = pg.RecordIntent(context.Background(), core.AttemptIntent{
					AttemptID: aid, RequestID: aid, AttemptIndex: 1, TenantID: "tb", APIKeyID: "kb", LogicalModel: "m", Model: "m", Channel: "c", Provider: "openai",
				})
				_ = pg.SettleAttempt(context.Background(), core.AttemptSettlement{
					AttemptID: aid, Outcome: core.AttemptSuccess, Usage: core.Usage{TotalTokens: 50},
				})
				lats = append(lats, float64(time.Since(t0).Microseconds())/1000.0)
			}
			p50, p95, p99 := percentiles(lats)
			fmt.Printf("[Isolated PostgreSQL RecordIntent+Settle (n=200)]: P50=%.2fms P95=%.2fms P99=%.2fms\n", p50, p95, p99)
		}
	}

	// SecretGuard local HTTP inspection overhead
	sgSrv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, _ []byte, w http.ResponseWriter) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"action":"allow"}`))
	})
	defer sgSrv.Close()
	tr := transport.NewSafeTransport(core.NewInMemoryCredentialStore(nil), transport.Config{})
	defer tr.CloseIdleConnections()
	var sgLats []float64
	for i := 0; i < 300; i++ {
		t0 := time.Now()
		_, _, _ = tr.Do(context.Background(), core.AuxiliaryHTTPRequest{
			Method: http.MethodPost, URL: sgSrv.URL + "/inspect", Body: []byte(`{"policy_version":"v1","content":"hello"}`), AllowPrivateAuthorized: true,
		})
		sgLats = append(sgLats, float64(time.Since(t0).Microseconds())/1000.0)
	}
	p50, p95, p99 := percentiles(sgLats)
	fmt.Printf("[Isolated SecretGuard Local HTTP (n=300)]: P50=%.2fms P95=%.2fms P99=%.2fms\n", p50, p95, p99)
}

func startBenchGateway(upstreamURL string, extraLightCount int) (string, func()) {
	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	_ = reg.Register("noop_light", func(id string, _ map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
		return &noopComp{id: id}, nil
	}, core.ComponentDescriptor{Type: "noop_light", Version: "1.0.0"})

	comps := []kernel.ComponentInstanceConfig{
		{ID: "guard-1", Type: components.MandatoryGuardType},
		{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{
			"model": "gpt-mock", "channel": "ch1", "provider": "openai", "endpoint_url": upstreamURL, "credential_ref": "mk", "allow_private": true,
		}},
		{ID: "rl-1", Type: components.ModelRateLimitType, Config: map[string]any{"max_requests": 1000000}},
	}
	for i := 0; i < extraLightCount; i++ {
		comps = append(comps, kernel.ComponentInstanceConfig{ID: fmt.Sprintf("noop-%d", i), Type: "noop_light"})
	}

	cfg := kernel.GatewayConfig{
		Version:             "bench-v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants:             []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
		APIKeys:             []kernel.APIKeyConfig{{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("bench-key")}},
		Pipelines:           []kernel.PipelineConfig{{ID: "p1", Components: comps}},
	}
	deps := kernel.ComponentDeps{Metrics: core.NewInMemoryMetrics(), Audit: core.NewInMemoryAudit()}
	mgr, err := kernel.NewSnapshotManager(cfg, reg, deps)
	if err != nil {
		panic(err)
	}
	tr := transport.NewSafeTransport(core.NewInMemoryCredentialStore(map[string]string{"mk": "sk"}), transport.Config{})
	eng := kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, deps.Metrics, deps.Audit)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	srv := &http.Server{Handler: kernel.NewHTTPHandler(eng, nil)}
	go func() { _ = srv.Serve(ln) }()

	return "http://" + ln.Addr().String(), func() {
		_ = srv.Close()
		_ = eng.Close(context.Background())
	}
}

type httpBenchStats struct {
	rps        float64
	p50Ms      float64
	p95Ms      float64
	p99Ms      float64
	errors     int64
	allocsPer  float64
	heapMB     float64
	goroutines int
}

func runHTTPBench(targetURL, apiKey string, body []byte, totalReqs, conc int) httpBenchStats {
	runtime.GC()
	var mStart, mEnd runtime.MemStats
	runtime.ReadMemStats(&mStart)

	client := &http.Client{
		Transport: &http.Transport{MaxIdleConns: conc * 2, MaxIdleConnsPerHost: conc * 2},
		Timeout:   10 * time.Second,
	}
	defer client.CloseIdleConnections()

	var idx atomic.Int64
	var errCnt atomic.Int64
	lats := make([]float64, totalReqs)

	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(idx.Add(1) - 1)
				if i >= totalReqs {
					return
				}
				t0 := time.Now()
				req, _ := http.NewRequest(http.MethodPost, targetURL, bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				if apiKey != "" {
					req.Header.Set("Authorization", "Bearer "+apiKey)
				}
				resp, err := client.Do(req)
				if err != nil {
					errCnt.Add(1)
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					errCnt.Add(1)
				}
				lats[i] = float64(time.Since(t0).Microseconds()) / 1000.0
			}
		}()
	}
	wg.Wait()
	dur := time.Since(start)
	runtime.ReadMemStats(&mEnd)

	p50, p95, p99 := percentiles(lats)
	return httpBenchStats{
		rps:        float64(totalReqs) / dur.Seconds(),
		p50Ms:      p50,
		p95Ms:      p95,
		p99Ms:      p99,
		errors:     errCnt.Load(),
		allocsPer:  float64(mEnd.Mallocs-mStart.Mallocs) / float64(totalReqs),
		heapMB:     float64(mEnd.HeapAlloc) / (1024 * 1024),
		goroutines: runtime.NumGoroutine(),
	}
}

func printBenchStats(label string, s httpBenchStats, baselineP99 float64) {
	overhead := ""
	if baselineP99 > 0 {
		overhead = fmt.Sprintf(" (P99 overhead=+%.2fms)", s.p99Ms-baselineP99)
	}
	fmt.Printf("[%s]\n  RPS=%.1f errors=%d P50=%.2fms P95=%.2fms P99=%.2fms%s Heap=%.2fMB Allocs/req=%.0f Goroutines=%d\n",
		label, s.rps, s.errors, s.p50Ms, s.p95Ms, s.p99Ms, overhead, s.heapMB, s.allocsPer, s.goroutines)
}

type sseBenchStats struct {
	completed      int64
	errors         int64
	totalEvents    int64
	ttftP50        float64
	ttftP95        float64
	ttftP99        float64
	evP50          float64
	evP95          float64
	evP99          float64
	peakHeapMB     float64
	peakGoroutines int
}

func runSSEBench(targetURL, apiKey string, body []byte, streams, durSec int) sseBenchStats {
	client := &http.Client{
		Transport: &http.Transport{MaxIdleConns: streams * 2, MaxIdleConnsPerHost: streams * 2},
	}
	defer client.CloseIdleConnections()

	var completed, errCnt, evTotal atomic.Int64
	var mu sync.Mutex
	var ttfts []float64
	var evIntervals []float64

	var peakHeap float64
	var peakG int
	stopMon := make(chan struct{})
	go func() {
		tk := time.NewTicker(200 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-stopMon:
				return
			case <-tk.C:
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)
				hb := float64(ms.HeapAlloc) / (1024 * 1024)
				g := runtime.NumGoroutine()
				mu.Lock()
				if hb > peakHeap {
					peakHeap = hb
				}
				if g > peakG {
					peakG = g
				}
				mu.Unlock()
			}
		}
	}()

	var wg sync.WaitGroup
	for s := 0; s < streams; s++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t0 := time.Now()
			req, _ := http.NewRequest(http.MethodPost, targetURL, bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+apiKey)
			resp, err := client.Do(req)
			if err != nil {
				errCnt.Add(1)
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				errCnt.Add(1)
				return
			}

			buf := make([]byte, 4096)
			first := true
			var lastEv time.Time
			var localIntervals []float64
			var sawDone bool
			var carry strings.Builder

			for {
				n, rerr := resp.Body.Read(buf)
				if n > 0 {
					now := time.Now()
					carry.Write(buf[:n])
					text := carry.String()
					for {
						idx := strings.Index(text, "\n\n")
						if idx < 0 {
							break
						}
						frame := text[:idx]
						text = text[idx+2:]
						if strings.Contains(frame, "data: [DONE]") {
							sawDone = true
						} else if strings.HasPrefix(frame, "data:") {
							evTotal.Add(1)
							if first {
								first = false
								mu.Lock()
								ttfts = append(ttfts, float64(now.Sub(t0).Microseconds())/1000.0)
								mu.Unlock()
							} else {
								// Subtract expected 100ms upstream cadence to isolate event forwarding jitter/overhead.
								delta := float64(now.Sub(lastEv).Microseconds())/1000.0 - 100.0
								if delta < 0 {
									delta = 0
								}
								localIntervals = append(localIntervals, delta)
							}
							lastEv = now
						}
					}
					carry.Reset()
					carry.WriteString(text)
				}
				if rerr == io.EOF {
					break
				}
				if rerr != nil {
					errCnt.Add(1)
					return
				}
			}
			if !sawDone {
				errCnt.Add(1)
				return
			}
			completed.Add(1)
			mu.Lock()
			evIntervals = append(evIntervals, localIntervals...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	close(stopMon)

	tp50, tp95, tp99 := percentiles(ttfts)
	ep50, ep95, ep99 := percentiles(evIntervals)
	_ = durSec
	return sseBenchStats{
		completed:      completed.Load(),
		errors:         errCnt.Load(),
		totalEvents:    evTotal.Load(),
		ttftP50:        tp50,
		ttftP95:        tp95,
		ttftP99:        tp99,
		evP50:          ep50,
		evP95:          ep95,
		evP99:          ep99,
		peakHeapMB:     peakHeap,
		peakGoroutines: peakG,
	}
}

func percentiles(vals []float64) (p50, p95, p99 float64) {
	if len(vals) == 0 {
		return 0, 0, 0
	}
	cp := append([]float64(nil), vals...)
	sort.Float64s(cp)
	idx := func(p float64) float64 {
		i := int(float64(len(cp)-1) * p)
		return cp[i]
	}
	return idx(0.50), idx(0.95), idx(0.99)
}

var _ = json.Marshal
