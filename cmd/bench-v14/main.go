package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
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

	"github.com/lelin1997/llm_gateway/internal/admin"
	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/telemetry"
	"github.com/lelin1997/llm_gateway/internal/transport"
	"github.com/lelin1997/llm_gateway/internal/worker"
	sdk "github.com/lelin1997/llm_gateway/pkg/componentsdk"
)

func mustBuild(outPath, pkgRel string) string {
	cmd := exec.Command("go", "build", "-o", outPath, pkgRel)
	if msg, err := cmd.CombinedOutput(); err != nil {
		panic(fmt.Sprintf("build %s: %v\n%s", pkgRel, err, string(msg)))
	}
	sha, err := worker.FileSHA256(outPath)
	if err != nil {
		panic(err)
	}
	return sha
}

func pct(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[int(float64(len(sorted)-1)*p)]
}

func main() {
	reqs := flag.Int("reqs", 300, "Requests per HTTP cell")
	conc := flag.Int("conc", 16, "HTTP concurrency")
	sseStreams := flag.Int("sse-streams", 80, "SSE concurrent streams")
	sseEvents := flag.Int("sse-events", 20, "Events per SSE stream")
	flag.Parse()

	tmpDir, _ := os.MkdirTemp("/tmp", "bv14-*")
	defer os.RemoveAll(tmpDir)

	noopBin := filepath.Join(tmpDir, "noop")
	noopSha := mustBuild(noopBin, "./examples/components/noop_bench_worker")
	canaryBin := filepath.Join(tmpDir, "canary")
	canarySha := mustBuild(canaryBin, "./examples/components/canary_router_worker")
	var canaryJSONSchema map[string]any
	if sb, err := os.ReadFile("./examples/components/canary_router_worker/config.schema.json"); err == nil {
		_ = json.Unmarshal(sb, &canaryJSONSchema)
	}
	sseBin := filepath.Join(tmpDir, "ssebuf")
	sseSha := mustBuild(sseBin, "./examples/components/sse_buf_worker")

	reply1K := strings.Repeat("C", 920)
	upSrv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, body []byte, w http.ResponseWriter) {
		if strings.Contains(string(body), `"stream":true`) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)
			for i := 0; i < *sseEvents; i++ {
				_, _ = w.Write([]byte(fmt.Sprintf("data: {\"id\":\"%d\",\"model\":\"gpt-mock\",\"choices\":[{\"delta\":{\"content\":\"tok\"}}]}\n\n", i)))
				if fl != nil {
					fl.Flush()
				}
			}
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
			if fl != nil {
				fl.Flush()
			}
			return
		}
		provider.WriteMockJSONResponse(w, "gpt-mock", reply1K, core.Usage{PromptTokens: 20, CompletionTokens: 30, TotalTokens: 50})
	})
	defer upSrv.Close()

	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk-bench"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	providers := map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}
	payload1K := []byte(fmt.Sprintf(`{"model":"gpt-mock","messages":[{"role":"user","content":"%s"}]}`, strings.Repeat("X", 920)))

	fmt.Printf("ENV os=%s/%s cpus=%d go=%s\n\n", runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version())
	fmt.Println("=== PART 1: HTTP Pipeline Scaling (telemetry_off vs telemetry_on vs telemetry_on+ui_poll) ===")

	runHTTPCell := func(mode string, workers int, useCanary, uiPoll bool) {
		sockDir := filepath.Join(tmpDir, fmt.Sprintf("s-%s-%d-%v", mode, workers, useCanary))
		var tStore telemetry.Store
		var ing *telemetry.Ingester
		memM := core.NewInMemoryMetrics()
		memA := core.NewInMemoryAudit()
		deps := worker.ServiceDeps{Metrics: memM, Audit: memA, AuxClient: tr}
		if !strings.HasSuffix(mode, "_off") {
			tStore = telemetry.NewMemoryStore()
			ing = telemetry.NewIngester(tStore, 256, 50*time.Millisecond)
			defer func() { _ = ing.Close(context.Background()) }()
			deps.Telemetry = ing
			deps.TelemetryStore = tStore
			deps.ReplicaID = "bench-rep-1"
		}
		sup, err := worker.NewSupervisor(sockDir, deps)
		if err != nil {
			panic(err)
		}
		defer sup.Shutdown()

		reg := kernel.NewRegistry()
		_ = components.RegisterAll(reg)
		noopSpec := worker.WorkerSpec{
			ComponentID: "noop_bench_worker", Version: "1.0.0", Digest: noopSha, BinaryPath: noopBin,
			PreferredProtocol: sdk.SDKProtocolVersion,
			DeclaredHooks:     []core.HookID{core.H01OnRequestHeaders, core.H02OnRequestReady, core.H03BeforeUpstreamAttempt, core.H07OnResponseHeaders, core.H10OnRequestComplete},
		}
		_ = reg.RegisterVersioned("noop_bench_worker", "1.0.0", func(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
			d, _ := reg.Descriptor("noop_bench_worker")
			return worker.NewWorkerComponent(id, noopSpec, cfg, d, sup), nil
		}, core.ComponentDescriptor{Type: "noop_bench_worker", Version: "1.0.0", MountedHooks: noopSpec.DeclaredHooks, Source: "worker_zip"})

		canarySpec := worker.WorkerSpec{
			ComponentID: "canary_router_worker", Version: "1.0.0", Digest: canarySha, BinaryPath: canaryBin,
			PreferredProtocol: sdk.SDKProtocolVersion,
			DeclaredHooks:     []core.HookID{core.H02OnRequestReady, core.H03BeforeUpstreamAttempt},
			DeclaredServices:  []string{"inc_metric", "telemetry_batch", "scoped_state"},
			Capabilities: []core.CapabilityDecl{
				{Name: "telemetry_batch", Version: "1", Required: true},
				{Name: "scoped_state", Version: "1", Required: true},
			},
			StateViews: []core.StateViewSpec{{Name: "release_view", Fields: []core.StateFieldSpec{{Name: "status", Type: "status"}}}},
			Schema:     canaryJSONSchema,
		}
		_ = reg.RegisterVersioned("canary_router_worker", "1.0.0", func(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
			d, _ := reg.Descriptor("canary_router_worker")
			return worker.NewWorkerComponent(id, canarySpec, cfg, d, sup), nil
		}, core.ComponentDescriptor{Type: "canary_router_worker", Version: "1.0.0", MountedHooks: canarySpec.DeclaredHooks, JSONSchema: canaryJSONSchema, Source: "worker_zip"})

		comps := []kernel.ComponentInstanceConfig{{ID: "guard-1", Type: components.MandatoryGuardType}}
		if useCanary {
			comps = append(comps, kernel.ComponentInstanceConfig{
				ID: "canary-b", Type: "canary_router_worker", Version: "1.0.0",
				Config: map[string]any{"mode": "model", "baseline_target": "gpt-mock", "canary_target": "gpt-mock", "canary_percent": 30, "required_requests": 1000},
			})
		}
		for i := 0; i < workers; i++ {
			comps = append(comps, kernel.ComponentInstanceConfig{ID: fmt.Sprintf("nw-%d", i), Type: "noop_bench_worker", Version: "1.0.0"})
		}
		comps = append(comps,
			kernel.ComponentInstanceConfig{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{"model": "gpt-mock", "channel": "ch1", "provider": "openai", "endpoint_url": upSrv.URL, "credential_ref": "mk", "allow_private": true}},
			kernel.ComponentInstanceConfig{ID: "rl-1", Type: components.ModelRateLimitType},
		)
		cfg := kernel.GatewayConfig{
			Version: fmt.Sprintf("bv14-%s-%d", mode, workers), MandatoryComponents: []string{components.MandatoryGuardType},
			Tenants:   []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
			APIKeys:   []kernel.APIKeyConfig{{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RolePlatformAdmin, KeySHA256: kernel.HashAPIKey("k1")}},
			Pipelines: []kernel.PipelineConfig{{ID: "p1", Components: comps}},
		}
		mgr, err := kernel.NewSnapshotManager(cfg, reg, kernel.ComponentDeps{})
		if err != nil {
			panic(err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()
		eng := kernel.NewEngine(mgr, providers, tr, deps.Metrics, deps.Audit)
		if tStore != nil {
			eng.SetTraceStore(tStore)
		}
		h := kernel.NewHTTPHandler(eng, nil)

		stopPoll := make(chan struct{})
		if uiPoll && tStore != nil {
			adm := admin.NewHandler(mgr, reg, kernel.ComponentDeps{}, memM, memA, nil, cfg)
			adm.SetObservability(tStore, ing)
			go func() {
				tk := time.NewTicker(15 * time.Millisecond)
				defer tk.Stop()
				for {
					select {
					case <-stopPoll:
						return
					case <-tk.C:
						r1 := httptest.NewRequest(http.MethodGet, "/api/v1/components/dashboard?pipeline_id=p1&instance_id=canary-b&component_id=canary_router_worker", nil)
						r1.Header.Set("Authorization", "Bearer k1")
						adm.ServeHTTP(httptest.NewRecorder(), r1)
						r2 := httptest.NewRequest(http.MethodGet, "/api/v1/traces?limit=20", nil)
						r2.Header.Set("Authorization", "Bearer k1")
						adm.ServeHTTP(httptest.NewRecorder(), r2)
					}
				}
			}()
		}

		for i := 0; i < 16; i++ {
			r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(payload1K))
			r.Header.Set("Authorization", "Bearer k1")
			h.ServeHTTP(httptest.NewRecorder(), r)
		}

		runtime.GC()
		var mb, ma runtime.MemStats
		runtime.ReadMemStats(&mb)
		lat := make([]time.Duration, *reqs)
		var next, errs atomic.Int64
		start := time.Now()
		var wg sync.WaitGroup
		for c := 0; c < *conc; c++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					i := int(next.Add(1) - 1)
					if i >= *reqs {
						return
					}
					st := time.Now()
					r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(payload1K))
					r.Header.Set("Authorization", "Bearer k1")
					w := httptest.NewRecorder()
					h.ServeHTTP(w, r)
					lat[i] = time.Since(st)
					if w.Code != http.StatusOK {
						errs.Add(1)
					}
				}
			}()
		}
		wg.Wait()
		dur := time.Since(start)
		close(stopPoll)
		runtime.ReadMemStats(&ma)
		if errs.Load() > 0 {
			panic(fmt.Sprintf("%s workers=%d failed %d", mode, workers, errs.Load()))
		}
		sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
		rps := float64(*reqs) / dur.Seconds()
		alcKB := float64(ma.TotalAlloc-mb.TotalAlloc) / float64(*reqs) / 1024.0
		diagStr := "off"
		if ing != nil {
			_ = ing.FlushNow(context.Background())
			d := ing.Diagnostics()
			diagStr = fmt.Sprintf("flushed=%d drops=%d/%d/%d err=%d", d.BatchesFlushed, d.DroppedLogs, d.DroppedSpans, d.DroppedMetrics, d.FlushErrors)
		}
		fmt.Printf("mode=%-19s workers=%02d canary=%-5v rps=%-8.1f p50=%-9s p95=%-9s p99=%-9s alloc=%.1fKiB/op gcs=%d telemetry=[%s]\n",
			mode, workers, useCanary, rps, pct(lat, 0.50).Round(time.Microsecond), pct(lat, 0.95).Round(time.Microsecond), pct(lat, 0.99).Round(time.Microsecond),
			alcKB, ma.NumGC-mb.NumGC, diagStr)
	}

	for _, wc := range []int{0, 5, 10, 20} {
		runHTTPCell("telemetry_off", wc, false, false)
		runHTTPCell("telemetry_on", wc, false, false)
	}
	runHTTPCell("canary_tel_off", 0, true, false)
	runHTTPCell("canary_tel_on", 0, true, false)
	runHTTPCell("canary_tel_ui_poll", 0, true, true)

	fmt.Println("\n=== PART 2: SSE Streaming Telemetry Overhead (sse_buf_worker, telemetry_off vs telemetry_on) ===")
	runSSECell := func(withTel bool) {
		sockDir := filepath.Join(tmpDir, fmt.Sprintf("sse-%v", withTel))
		var tStore telemetry.Store
		var ing *telemetry.Ingester
		memM := core.NewInMemoryMetrics()
		memA := core.NewInMemoryAudit()
		deps := worker.ServiceDeps{Metrics: memM, Audit: memA, AuxClient: tr}
		if withTel {
			tStore = telemetry.NewMemoryStore()
			ing = telemetry.NewIngester(tStore, 256, 50*time.Millisecond)
			defer func() { _ = ing.Close(context.Background()) }()
			deps.Telemetry = ing
			deps.TelemetryStore = tStore
			deps.ReplicaID = "bench-sse"
		}
		sup, _ := worker.NewSupervisor(sockDir, deps)
		defer sup.Shutdown()

		reg := kernel.NewRegistry()
		_ = components.RegisterAll(reg)
		sseSchema := map[string]any{
			"type": "object",
			"properties": map[string]any{
				"buffer_chars": map[string]any{"type": "integer"},
			},
		}
		sseSpec := worker.WorkerSpec{
			ComponentID: "sse_buf_worker", Version: "1.0.0", Digest: sseSha, BinaryPath: sseBin,
			PreferredProtocol: sdk.SDKProtocolVersion,
			DeclaredHooks:     []core.HookID{core.H08OnResponseData, core.H09OnResponseEnd},
			Schema:            sseSchema,
		}
		_ = reg.RegisterVersioned("sse_buf_worker", "1.0.0", func(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
			d, _ := reg.Descriptor("sse_buf_worker")
			return worker.NewWorkerComponent(id, sseSpec, cfg, d, sup), nil
		}, core.ComponentDescriptor{Type: "sse_buf_worker", Version: "1.0.0", MountedHooks: sseSpec.DeclaredHooks, JSONSchema: sseSchema, Source: "worker_zip"})

		cfg := kernel.GatewayConfig{
			Version: fmt.Sprintf("sse-%v", withTel), MandatoryComponents: []string{components.MandatoryGuardType},
			Tenants: []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
			APIKeys: []kernel.APIKeyConfig{{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k1")}},
			Pipelines: []kernel.PipelineConfig{{ID: "p1", Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "buf-1", Type: "sse_buf_worker", Version: "1.0.0", Config: map[string]any{"buffer_chars": 2}},
				{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{"model": "gpt-mock", "channel": "ch1", "provider": "openai", "endpoint_url": upSrv.URL, "credential_ref": "mk", "allow_private": true}},
				{ID: "rl-1", Type: components.ModelRateLimitType},
			}}},
		}
		mgr, err := kernel.NewSnapshotManager(cfg, reg, kernel.ComponentDeps{})
		if err != nil {
			panic(err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()
		eng := kernel.NewEngine(mgr, providers, tr, deps.Metrics, deps.Audit)
		if tStore != nil {
			eng.SetTraceStore(tStore)
		}
		srv := httptest.NewServer(kernel.NewHTTPHandler(eng, nil))
		defer srv.Close()

		sseReq := []byte(`{"model":"gpt-mock","stream":true,"messages":[{"role":"user","content":"sse bench"}]}`)
		ttfts := make([]time.Duration, *sseStreams)
		totals := make([]time.Duration, *sseStreams)
		var errs atomic.Int64
		var wg sync.WaitGroup
		client := &http.Client{Timeout: 15 * time.Second}
		for i := 0; i < *sseStreams; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				st := time.Now()
				req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", bytes.NewReader(sseReq))
				req.Header.Set("Authorization", "Bearer k1")
				req.Header.Set("Content-Type", "application/json")
				resp, err := client.Do(req)
				if err != nil {
					errs.Add(1)
					return
				}
				defer resp.Body.Close()
				br := bufio.NewReader(resp.Body)
				gotFirst := false
				for {
					line, rerr := br.ReadString('\n')
					if !gotFirst && strings.HasPrefix(line, "data:") {
						ttfts[idx] = time.Since(st)
						gotFirst = true
					}
					if rerr == io.EOF {
						break
					}
					if rerr != nil {
						errs.Add(1)
						return
					}
				}
				totals[idx] = time.Since(st)
			}(i)
		}
		wg.Wait()
		sort.Slice(ttfts, func(i, j int) bool { return ttfts[i] < ttfts[j] })
		sort.Slice(totals, func(i, j int) bool { return totals[i] < totals[j] })
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		fmt.Printf("sse telemetry=%-5v streams=%d events=%d errors=%d ttft_p50=%-9s ttft_p99=%-9s total_p99=%-9s heap=%.1fMB goroutines=%d\n",
			withTel, *sseStreams, *sseEvents, errs.Load(),
			pct(ttfts, 0.50).Round(time.Microsecond), pct(ttfts, 0.99).Round(time.Microsecond),
			pct(totals, 0.99).Round(time.Microsecond), float64(ms.HeapAlloc)/(1024*1024), runtime.NumGoroutine())
	}
	runSSECell(false)
	runSSECell(true)
}
