package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/transport"
	"github.com/lelin1997/llm_gateway/internal/worker"
)

func mustBuildBin(outPath, pkgRel, ldflags string) string {
	args := []string{"build"}
	if ldflags != "" {
		args = append(args, "-ldflags", ldflags)
	}
	args = append(args, "-o", outPath, pkgRel)
	cmd := exec.Command("go", args...)
	if msg, err := cmd.CombinedOutput(); err != nil {
		panic(fmt.Sprintf("build %s failed: %v\n%s", pkgRel, err, string(msg)))
	}
	sha, err := worker.FileSHA256(outPath)
	if err != nil {
		panic(err)
	}
	return sha
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}

func readRSSMB() float64 {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return float64(ms.Sys) / (1024 * 1024)
}

func main() {
	jsonReqs := flag.Int("json-reqs", 1000, "Requests per JSON tier")
	jsonConc := flag.Int("json-conc", 32, "Concurrency for JSON benchmark")
	sseStreams := flag.Int("sse-streams", 200, "Concurrent SSE streams")
	sseEvents := flag.Int("sse-events", 30, "Events per SSE stream (at 10 events/sec => 3s)")
	flag.Parse()

	tmpDir, _ := os.MkdirTemp("", "bench-v12-*")
	defer os.RemoveAll(tmpDir)

	noopBin := filepath.Join(tmpDir, "noop_bench_worker")
	noopSha := mustBuildBin(noopBin, "./examples/components/noop_bench_worker", "")
	echoV1Bin := filepath.Join(tmpDir, "echo_v1")
	echoV1Sha := mustBuildBin(echoV1Bin, "./examples/components/echo_guard", "-X main.componentVersion=1.0.0")
	echoV2Bin := filepath.Join(tmpDir, "echo_v2")
	echoV2Sha := mustBuildBin(echoV2Bin, "./examples/components/echo_guard", "-X main.componentVersion=2.0.0")
	sseBufBin := filepath.Join(tmpDir, "sse_buf_worker")
	sseBufSha := mustBuildBin(sseBufBin, "./examples/components/sse_buf_worker", "")

	reply1K := strings.Repeat("B", 920)
	upSrv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, body []byte, w http.ResponseWriter) {
		if strings.Contains(string(body), `"stream":true`) {
			chunks := make([]string, *sseEvents)
			for i := range chunks {
				chunks[i] = "ev-"
			}
			provider.WriteMockSSEResponse(w, "gpt-mock", chunks, &core.Usage{PromptTokens: 20, CompletionTokens: len(chunks), TotalTokens: 20 + len(chunks)}, 100*time.Millisecond)
			return
		}
		provider.WriteMockJSONResponse(w, "gpt-mock", reply1K, core.Usage{PromptTokens: 256, CompletionTokens: 256, TotalTokens: 512})
	})
	defer upSrv.Close()

	fmt.Printf("ENV: go=%s os=%s/%s cpus=%d GOMAXPROCS=%d\n", runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.GOMAXPROCS(0))

	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	providers := map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}

	// Part A: Component scaling 0 / 5 / 10 / 20 Worker instances (5 Hooks each via UDS IPC)
	fmt.Println("\n=== PART A: 1KiB JSON Scaling Across Worker Component Counts ===")
	payload1K := []byte(fmt.Sprintf(`{"model":"gpt-mock","messages":[{"role":"user","content":"%s"}]}`, strings.Repeat("A", 920)))
	var baseP99 time.Duration

	for _, count := range []int{0, 5, 10, 20} {
		sup, _ := worker.NewSupervisor(filepath.Join(tmpDir, fmt.Sprintf("sock-%d", count)), worker.ServiceDeps{})
		reg := kernel.NewRegistry()
		_ = components.RegisterAll(reg)
		noopSpec := worker.WorkerSpec{
			ComponentID: "noop_bench_worker", Version: "1.0.0", Digest: noopSha, BinaryPath: noopBin,
			DeclaredHooks: []core.HookID{core.H01OnRequestHeaders, core.H02OnRequestReady, core.H03BeforeUpstreamAttempt, core.H07OnResponseHeaders, core.H10OnRequestComplete},
		}
		_ = reg.RegisterVersioned("noop_bench_worker", "1.0.0", func(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
			d, _ := reg.Descriptor("noop_bench_worker")
			return worker.NewWorkerComponent(id, noopSpec, cfg, d, sup), nil
		}, core.ComponentDescriptor{Type: "noop_bench_worker", Version: "1.0.0", MountedHooks: noopSpec.DeclaredHooks, Source: "worker_zip"})

		comps := []kernel.ComponentInstanceConfig{{ID: "guard-1", Type: components.MandatoryGuardType}}
		for i := 0; i < count; i++ {
			comps = append(comps, kernel.ComponentInstanceConfig{
				ID: fmt.Sprintf("nw-%d", i), Type: "noop_bench_worker", Version: "1.0.0",
			})
		}
		comps = append(comps,
			kernel.ComponentInstanceConfig{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{
				"model": "gpt-mock", "channel": "ch1", "provider": "openai", "endpoint_url": upSrv.URL, "credential_ref": "mk", "allow_private": true,
			}},
			kernel.ComponentInstanceConfig{ID: "rl-1", Type: components.ModelRateLimitType, Config: map[string]any{"max_requests": 1000000}},
		)
		cfg := kernel.GatewayConfig{
			Version: fmt.Sprintf("b-%d", count), MandatoryComponents: []string{components.MandatoryGuardType},
			Tenants:   []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
			APIKeys:   []kernel.APIKeyConfig{{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k1")}},
			Pipelines: []kernel.PipelineConfig{{ID: "p1", Components: comps}},
		}
		metrics := core.NewInMemoryMetrics()
		audit := core.NewInMemoryAudit()
		mgr, err := kernel.NewSnapshotManager(cfg, reg, kernel.ComponentDeps{Metrics: metrics, Audit: audit, AuxClient: tr})
		if err != nil {
			panic(err)
		}
		eng := kernel.NewEngine(mgr, providers, tr, metrics, audit)
		h := kernel.NewHTTPHandler(eng, nil)

		runtime.GC()
		var msBefore, msAfter runtime.MemStats
		runtime.ReadMemStats(&msBefore)

		latencies := make([]time.Duration, *jsonReqs)
		var errs atomic.Int64
		var idx atomic.Int64
		start := time.Now()
		var wg sync.WaitGroup
		for c := 0; c < *jsonConc; c++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					n := int(idx.Add(1) - 1)
					if n >= *jsonReqs {
						return
					}
					req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(payload1K)))
					req.Header.Set("Authorization", "Bearer k1")
					w := httptest.NewRecorder()
					t0 := time.Now()
					h.ServeHTTP(w, req)
					latencies[n] = time.Since(t0)
					if w.Code != http.StatusOK {
						errs.Add(1)
					}
				}
			}()
		}
		wg.Wait()
		elapsed := time.Since(start)
		runtime.ReadMemStats(&msAfter)

		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		p50 := percentile(latencies, 0.50)
		p95 := percentile(latencies, 0.95)
		p99 := percentile(latencies, 0.99)
		if count == 0 {
			baseP99 = p99
		}
		extraP99 := p99 - baseP99
		rps := float64(*jsonReqs) / elapsed.Seconds()
		allocPerReqKB := float64(msAfter.TotalAlloc-msBefore.TotalAlloc) / float64(*jsonReqs) / 1024.0
		fmt.Printf("workers=%02d reqs=%d conc=%d rps=%.1f p50=%v p95=%v p99=%v extra_p99=%v errs=%d alloc_per_req=%.1fKiB gc=%d go_sys=%.1fMiB\n",
			count, *jsonReqs, *jsonConc, rps, p50, p95, p99, extraP99, errs.Load(), allocPerReqKB, msAfter.NumGC-msBefore.NumGC, readRSSMB())

		_ = mgr.Shutdown(context.Background())
		sup.Shutdown()
	}

	// Part B: 200 Concurrent SSE Streams x 10 events/sec across Workers
	fmt.Println("\n=== PART B: Concurrent SSE Streaming (200 Streams x 10 ev/s) ===")
	for _, withWorkers := range []bool{false, true} {
		sup, _ := worker.NewSupervisor(filepath.Join(tmpDir, fmt.Sprintf("sock-sse-%v", withWorkers)), worker.ServiceDeps{})
		reg := kernel.NewRegistry()
		_ = components.RegisterAll(reg)
		comps := []kernel.ComponentInstanceConfig{{ID: "guard-1", Type: components.MandatoryGuardType}}
		if withWorkers {
			noopSpec := worker.WorkerSpec{
				ComponentID: "noop_bench_worker", Version: "1.0.0", Digest: noopSha, BinaryPath: noopBin,
				DeclaredHooks: []core.HookID{core.H01OnRequestHeaders, core.H02OnRequestReady, core.H03BeforeUpstreamAttempt, core.H07OnResponseHeaders, core.H10OnRequestComplete},
			}
			_ = reg.RegisterVersioned("noop_bench_worker", "1.0.0", func(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
				d, _ := reg.Descriptor("noop_bench_worker")
				return worker.NewWorkerComponent(id, noopSpec, cfg, d, sup), nil
			}, core.ComponentDescriptor{Type: "noop_bench_worker", Version: "1.0.0", MountedHooks: noopSpec.DeclaredHooks, Source: "worker_zip"})
			bufSpec := worker.WorkerSpec{
				ComponentID: "sse_buf_worker", Version: "1.0.0", Digest: sseBufSha, BinaryPath: sseBufBin,
				DeclaredHooks: []core.HookID{core.H08OnResponseData, core.H09OnResponseEnd},
			}
			_ = reg.RegisterVersioned("sse_buf_worker", "1.0.0", func(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
				d, _ := reg.Descriptor("sse_buf_worker")
				return worker.NewWorkerComponent(id, bufSpec, cfg, d, sup), nil
			}, core.ComponentDescriptor{Type: "sse_buf_worker", Version: "1.0.0", MountedHooks: bufSpec.DeclaredHooks, Schema: core.ConfigSchema{AllowUnknown: true}, Source: "worker_zip"})
			comps = append(comps,
				kernel.ComponentInstanceConfig{ID: "nw-1", Type: "noop_bench_worker", Version: "1.0.0"},
				kernel.ComponentInstanceConfig{ID: "buf-1", Type: "sse_buf_worker", Version: "1.0.0", Config: map[string]any{"buffer_chars": 1}},
			)
		}
		comps = append(comps,
			kernel.ComponentInstanceConfig{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{
				"model": "gpt-mock", "channel": "ch1", "provider": "openai", "endpoint_url": upSrv.URL, "credential_ref": "mk", "allow_private": true,
			}},
			kernel.ComponentInstanceConfig{ID: "rl-1", Type: components.ModelRateLimitType, Config: map[string]any{"max_requests": 1000000}},
		)
		cfg := kernel.GatewayConfig{
			Version: fmt.Sprintf("sse-%v", withWorkers), MandatoryComponents: []string{components.MandatoryGuardType},
			Tenants:   []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
			APIKeys:   []kernel.APIKeyConfig{{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k1")}},
			Pipelines: []kernel.PipelineConfig{{ID: "p1", Components: comps}},
		}
		metrics := core.NewInMemoryMetrics()
		audit := core.NewInMemoryAudit()
		mgr, err := kernel.NewSnapshotManager(cfg, reg, kernel.ComponentDeps{Metrics: metrics, Audit: audit, AuxClient: tr})
		if err != nil {
			panic(err)
		}
		eng := kernel.NewEngine(mgr, providers, tr, metrics, audit)
		srv := httptest.NewServer(kernel.NewHTTPHandler(eng, nil))
		client := &http.Client{
			Transport: &http.Transport{MaxIdleConns: 300, MaxIdleConnsPerHost: 300},
		}

		ssePayload := []byte(`{"model":"gpt-mock","stream":true,"messages":[{"role":"user","content":"bench sse"}]}`)
		latencies := make([]time.Duration, *sseStreams)
		var errs atomic.Int64
		var wg sync.WaitGroup
		tStart := time.Now()
		for i := 0; i < *sseStreams; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				// Small 50us/conn ramp (<10ms total) stays within macOS loopback listen backlog of 128.
				time.Sleep(time.Duration(idx%64) * 500 * time.Microsecond)
				t0 := time.Now()
				req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(string(ssePayload)))
				req.Header.Set("Authorization", "Bearer k1")
				req.Header.Set("Content-Type", "application/json")
				resp, err := client.Do(req)
				if err != nil {
					errs.Add(1)
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				latencies[idx] = time.Since(t0)
				if resp.StatusCode != http.StatusOK {
					errs.Add(1)
				}
			}(i)
		}
		wg.Wait()
		elapsed := time.Since(tStart)
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		fmt.Printf("with_workers=%v streams=%d events_per_stream=%d elapsed=%v p50=%v p99=%v errs=%d goroutines=%d go_sys=%.1fMiB\n",
			withWorkers, *sseStreams, *sseEvents, elapsed, percentile(latencies, 0.50), percentile(latencies, 0.99), errs.Load(), runtime.NumGoroutine(), readRSSMB())
		srv.Close()
		_ = mgr.Shutdown(context.Background())
		sup.Shutdown()
	}

	// Part C: Payload Sweep (Metadata / 1KiB / 10KiB / 100KiB / 1MiB single-hop IPC RTT)
	fmt.Println("\n=== PART C: Single-Hop UDS IPC Payload Sweep ===")
	supSweep, _ := worker.NewSupervisor(filepath.Join(tmpDir, "sock-sweep"), worker.ServiceDeps{})
	echoSpec := worker.WorkerSpec{
		ComponentID: "echo_guard", Version: "1.0.0", Digest: echoV1Sha, BinaryPath: echoV1Bin,
		DeclaredHooks:    []core.HookID{core.H01OnRequestHeaders, core.H02OnRequestReady, core.H08OnResponseData, core.H09OnResponseEnd, core.H10OnRequestComplete},
		DeclaredServices: []string{"approved_detector_call", "inc_metric", "record_audit"},
	}
	regSweep := kernel.NewRegistry()
	_ = components.RegisterAll(regSweep)
	_ = regSweep.RegisterVersioned("echo_guard", "1.0.0", func(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
		d, _ := regSweep.Descriptor("echo_guard")
		return worker.NewWorkerComponent(id, echoSpec, cfg, d, supSweep), nil
	}, core.ComponentDescriptor{Type: "echo_guard", Version: "1.0.0", MountedHooks: echoSpec.DeclaredHooks, Schema: core.ConfigSchema{AllowUnknown: true}, Source: "worker_zip"})

	cfgSweep := kernel.GatewayConfig{
		Version: "sweep", MaxBodyBytes: 4 << 20, MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants: []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
		APIKeys: []kernel.APIKeyConfig{{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k1")}},
		Pipelines: []kernel.PipelineConfig{{ID: "p1", Components: []kernel.ComponentInstanceConfig{
			{ID: "guard-1", Type: components.MandatoryGuardType},
			{ID: "echo-1", Type: "echo_guard", Version: "1.0.0"},
			{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{"model": "gpt-mock", "channel": "ch1", "provider": "openai", "endpoint_url": upSrv.URL, "credential_ref": "mk", "allow_private": true}},
			{ID: "rl-1", Type: components.ModelRateLimitType, Config: map[string]any{"max_requests": 1000000}},
		}}},
	}
	mgrSweep, err := kernel.NewSnapshotManager(cfgSweep, regSweep, kernel.ComponentDeps{Metrics: core.NewInMemoryMetrics(), Audit: core.NewInMemoryAudit(), AuxClient: tr})
	if err != nil {
		panic(err)
	}
	engSweep := kernel.NewEngine(mgrSweep, providers, tr, core.NewInMemoryMetrics(), core.NewInMemoryAudit())
	hSweep := kernel.NewHTTPHandler(engSweep, nil)

	for _, sz := range []struct {
		label string
		bytes int
	}{
		{"metadata_0B", 8},
		{"1KiB", 1024},
		{"10KiB", 10 * 1024},
		{"100KiB", 100 * 1024},
		{"1MiB", 1024 * 1024},
	} {
		msg := strings.Repeat("Z", sz.bytes)
		reqBody := fmt.Sprintf(`{"model":"gpt-mock","messages":[{"role":"user","content":"%s"}]}`, msg)
		iters := 100
		if sz.bytes >= 100*1024 {
			iters = 30
		}
		lats := make([]time.Duration, iters)
		var ms0, ms1 runtime.MemStats
		runtime.ReadMemStats(&ms0)
		for i := 0; i < iters; i++ {
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(reqBody))
			req.Header.Set("Authorization", "Bearer k1")
			w := httptest.NewRecorder()
			t0 := time.Now()
			hSweep.ServeHTTP(w, req)
			lats[i] = time.Since(t0)
			if w.Code != http.StatusOK {
				panic(fmt.Sprintf("payload %s failed: %d %s", sz.label, w.Code, w.Body.String()))
			}
		}
		runtime.ReadMemStats(&ms1)
		sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
		fmt.Printf("payload=%s iters=%d p50=%v p99=%v alloc_per_req=%.1fKiB\n",
			sz.label, iters, percentile(lats, 0.50), percentile(lats, 0.99), float64(ms1.TotalAlloc-ms0.TotalAlloc)/float64(iters)/1024.0)
	}

	// Part D: Dual-Generation Live Reload Overhead
	fmt.Println("\n=== PART D: Dual-Generation Reload Overhead (v1 <-> v2 under load) ===")
	echoSpecV2 := worker.WorkerSpec{
		ComponentID: "echo_guard", Version: "2.0.0", Digest: echoV2Sha, BinaryPath: echoV2Bin,
		DeclaredHooks: echoSpec.DeclaredHooks, DeclaredServices: echoSpec.DeclaredServices,
	}
	_ = regSweep.RegisterVersioned("echo_guard", "2.0.0", func(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
		d, _ := regSweep.DescriptorVersion("echo_guard", "2.0.0")
		return worker.NewWorkerComponent(id, echoSpecV2, cfg, d, supSweep), nil
	}, core.ComponentDescriptor{Type: "echo_guard", Version: "2.0.0", MountedHooks: echoSpecV2.DeclaredHooks, Schema: core.ConfigSchema{AllowUnknown: true}, Source: "worker_zip"})

	stopLoad := make(chan struct{})
	var loadReqs, loadErrs atomic.Int64
	var loadWG sync.WaitGroup
	for g := 0; g < 8; g++ {
		loadWG.Add(1)
		go func() {
			defer loadWG.Done()
			for {
				select {
				case <-stopLoad:
					return
				default:
					req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"reload test"}]}`))
					req.Header.Set("Authorization", "Bearer k1")
					w := httptest.NewRecorder()
					hSweep.ServeHTTP(w, req)
					loadReqs.Add(1)
					if w.Code != http.StatusOK {
						loadErrs.Add(1)
					}
				}
			}
		}()
	}

	var reloadDurs []time.Duration
	for r := 0; r < 5; r++ {
		ver := "1.0.0"
		if r%2 == 0 {
			ver = "2.0.0"
		}
		cfgNext := cfgSweep
		cfgNext.Version = fmt.Sprintf("reload-%d", r)
		cfgNext.Pipelines = []kernel.PipelineConfig{{ID: "p1", Components: []kernel.ComponentInstanceConfig{
			cfgSweep.Pipelines[0].Components[0],
			{ID: "echo-1", Type: "echo_guard", Version: ver},
			cfgSweep.Pipelines[0].Components[2],
			cfgSweep.Pipelines[0].Components[3],
		}}}
		t0 := time.Now()
		if err := mgrSweep.Reload(context.Background(), cfgNext, 500*time.Millisecond); err != nil {
			panic(err)
		}
		reloadDurs = append(reloadDurs, time.Since(t0))
		time.Sleep(100 * time.Millisecond)
	}
	close(stopLoad)
	loadWG.Wait()
	fmt.Printf("reloads=5 durations=%v concurrent_reqs=%d errs=%d\n", reloadDurs, loadReqs.Load(), loadErrs.Load())

	_ = mgrSweep.Shutdown(context.Background())
	supSweep.Shutdown()
}
