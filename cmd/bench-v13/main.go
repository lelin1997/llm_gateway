package main

import (
	"bytes"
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
	"runtime/debug"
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
	sdk "github.com/lelin1997/llm_gateway/pkg/componentsdk"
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

func readMemMB() (heapMB, sysMB float64, numGC uint32) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return float64(ms.HeapAlloc) / (1024 * 1024), float64(ms.Sys) / (1024 * 1024), ms.NumGC
}

func main() {
	ablationReqs := flag.Int("ablation-reqs", 250, "Requests per payload/ablation cell")
	scaleReqs := flag.Int("scale-reqs", 400, "Requests per multi-worker count cell")
	conc := flag.Int("conc", 16, "Concurrency for HTTP pipeline benchmarks")
	sseStreams := flag.Int("sse-streams", 100, "Concurrent SSE streams")
	sseEvents := flag.Int("sse-events", 20, "Events per SSE stream")
	flag.Parse()

	tmpDir, _ := os.MkdirTemp("", "bench-v13-*")
	defer os.RemoveAll(tmpDir)

	noopLegacyBin := filepath.Join(tmpDir, "noop_legacy")
	noopLegacySha := mustBuildBin(noopLegacyBin, "./examples/components/noop_bench_worker", "-X main.noopFieldMode=legacy")
	noopMetaBin := filepath.Join(tmpDir, "noop_meta")
	noopMetaSha := mustBuildBin(noopMetaBin, "./examples/components/noop_bench_worker", "-X main.noopFieldMode=meta")
	noopBodyBin := filepath.Join(tmpDir, "noop_body")
	noopBodySha := mustBuildBin(noopBodyBin, "./examples/components/noop_bench_worker", "-X main.noopFieldMode=body")
	echoBin := filepath.Join(tmpDir, "echo_guard")
	echoSha := mustBuildBin(echoBin, "./examples/components/echo_guard", "-X main.componentVersion=1.0.0")
	sseBufBin := filepath.Join(tmpDir, "sse_buf_worker")
	sseBufSha := mustBuildBin(sseBufBin, "./examples/components/sse_buf_worker", "")

	reply1K := strings.Repeat("B", 920)
	upSrv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, body []byte, w http.ResponseWriter) {
		if strings.Contains(string(body), `"stream":true`) {
			chunks := make([]string, *sseEvents)
			for i := range chunks {
				chunks[i] = "ev-"
			}
			provider.WriteMockSSEResponse(w, "gpt-mock", chunks, &core.Usage{PromptTokens: 20, CompletionTokens: len(chunks), TotalTokens: 20 + len(chunks)}, 50*time.Millisecond)
			return
		}
		provider.WriteMockJSONResponse(w, "gpt-mock", reply1K, core.Usage{PromptTokens: 256, CompletionTokens: 256, TotalTokens: 512})
	})
	defer upSrv.Close()

	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	providers := map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}

	fmt.Printf("ENV: go=%s os=%s/%s cpus=%d GOMAXPROCS=%d\n", runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.GOMAXPROCS(0))

	// =========================================================================
	// PART A1: D71 Wire Framing & EncodeCache Ablation (Direct SDK/Worker Encode)
	// =========================================================================
	fmt.Println("\n=== PART A1: Serialization & Wire Framing Ablation (5 Body-Readers across Payload Tiers) ===")
	type tierSpec struct {
		name string
		size int
	}
	tiers := []tierSpec{
		{name: "metadata_0B", size: 0},
		{name: "1KiB", size: 1024},
		{name: "10KiB", size: 10 * 1024},
		{name: "100KiB", size: 100 * 1024},
		{name: "1MiB", size: 1024 * 1024},
	}

	for _, tspec := range tiers {
		var msgs []core.Message
		if tspec.size > 0 {
			msgs = []core.Message{{Role: "user", Content: strings.Repeat("X", tspec.size)}}
		}
		lr := &core.LogicalRequest{Model: "gpt-bench", Messages: msgs}
		nativeRaw := make([]byte, tspec.size)
		for i := range nativeRaw {
			nativeRaw[i] = byte(i % 256)
		}

		// 1. v1 JSON+Base64 baseline (5 workers without cache)
		runEncodeTier := func(mode string) (p50, p95 time.Duration, avgWireBytes int64, marshals, hits int64, allocPerOp float64, gcDelta uint32) {
			iters := 40
			if tspec.size <= 10*1024 {
				iters = 200
			}
			lat := make([]time.Duration, 0, iters)
			runtime.GC()
			var mBefore, mAfter runtime.MemStats
			runtime.ReadMemStats(&mBefore)
			for i := 0; i < iters; i++ {
				rctx := kernel.NewTestRequestContext(context.Background(), "req-b", "p1", core.Identity{TenantID: "t1"}, http.Header{}, lr)
				if mode == "v2_nocache" {
					rctx.SetEncodeCacheDisabled(true)
				}
				start := time.Now()
				var wireSum int64
				for w := 0; w < 5; w++ {
					switch mode {
					case "v1_baseline":
						cp := rctx.LogicalRequest()
						sdkLR := &sdk.LogicalRequest{Model: cp.Model}
						for _, m := range cp.Messages {
							sdkLR.Messages = append(sdkLR.Messages, sdk.Message{Role: m.Role, Content: m.Content})
						}
						req := sdk.InvokeHookReq{
							Hook: sdk.H02OnRequestReady, InstanceID: "w", RequestID: "req-b",
							LogicalModel: cp.Model, LogicalRequest: sdkLR,
							NativeRequest: &sdk.NativeRequestView{Method: "POST", URL: "https://x", Body: nativeRaw},
						}
						b, _ := sdk.EncodeInvokeHookReq(sdk.WireVersion1, req)
						_, _ = sdk.DecodeInvokeHookReq(sdk.WireVersion1, b)
						wireSum += int64(len(b))
						marshals += 2 // Clone + Encode
					case "v1_d70_meta":
						model := rctx.LogicalModel()
						req := sdk.InvokeHookReq{
							Hook: sdk.H02OnRequestReady, InstanceID: "w", RequestID: "req-b", LogicalModel: model,
						}
						b, _ := sdk.EncodeInvokeHookReq(sdk.WireVersion1, req)
						_, _ = sdk.DecodeInvokeHookReq(sdk.WireVersion1, b)
						wireSum += int64(len(b))
						marshals++
					case "v2_nocache", "v2_cached":
						bJSON, _, _ := rctx.GetOrEncode(kernel.EncodeCacheKey{Kind: "sdk_logical_body", Mask: 1, ContentRev: 1, WireVer: sdk.WireVersion2}, func() ([]byte, error) {
							var out []byte
							var err error
							rctx.ReadLogicalRequest(func(cur *core.LogicalRequest) {
								sdkLR := sdk.LogicalRequest{Model: cur.Model}
								for _, m := range cur.Messages {
									sdkLR.Messages = append(sdkLR.Messages, sdk.Message{Role: m.Role, Content: m.Content})
								}
								out, err = sdk.MarshalPayload(&sdkLR)
							})
							return out, err
						})
						req := sdk.InvokeHookReq{
							Hook: sdk.H02OnRequestReady, InstanceID: "w", RequestID: "req-b",
							LogicalModel: rctx.LogicalModel(), PreEncodedLogical: bJSON,
							NativeRequest: &sdk.NativeRequestView{Method: "POST", URL: "https://x", Body: nativeRaw},
						}
						b, _ := sdk.EncodeInvokeHookReq(sdk.WireVersion2, req)
						_, _ = sdk.DecodeInvokeHookReq(sdk.WireVersion2, b)
						wireSum += int64(len(b))
					}
				}
				lat = append(lat, time.Since(start))
				avgWireBytes += wireSum
				st := rctx.EncodeStats()
				if mode == "v2_nocache" || mode == "v2_cached" {
					marshals += st.MarshalCount
					hits += st.CacheHits
				}
				rctx.ClearEncodeCache()
			}
			runtime.ReadMemStats(&mAfter)
			sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
			return percentile(lat, 0.50), percentile(lat, 0.95), avgWireBytes / int64(iters), marshals, hits,
				float64(mAfter.TotalAlloc-mBefore.TotalAlloc) / float64(iters) / 1024.0, mAfter.NumGC - mBefore.NumGC
		}

		for _, mode := range []string{"v1_baseline", "v1_d70_meta", "v2_nocache", "v2_cached"} {
			p50, p95, wb, mar, hits, allocKB, gcs := runEncodeTier(mode)
			fmt.Printf("tier=%-11s mode=%-11s p50=%-9s p95=%-9s wire5W=%-9dKB marshals=%-5d cacheHits=%-5d alloc=%.1fKiB/op gcs=%d\n",
				tspec.name, mode, p50.Round(time.Microsecond), p95.Round(time.Microsecond), wb/1024, mar, hits, allocKB, gcs)
		}
	}

	// =========================================================================
	// PART A2 & B: End-to-End HTTP + UDS Worker Pipeline Ablation (0 / 1 / 5 / 10 / 20 Workers)
	// =========================================================================
	fmt.Println("\n=== PART B: End-to-End HTTP + UDS Worker Scaling (v1_legacy vs v13_meta_proj vs v13_body_cached) ===")
	runHTTPPipeline := func(modeLabel, binPath, binSha, prefProto string, workerCount int, payload []byte, reqs int) (rps float64, p50, p99 time.Duration, allocKB float64, gcDelta uint32, sysMB float64) {
		sockDir := filepath.Join(tmpDir, fmt.Sprintf("http-%s-%d-%d", modeLabel, workerCount, len(payload)))
		sup, err := worker.NewSupervisor(sockDir, worker.ServiceDeps{})
		if err != nil {
			panic(err)
		}
		defer sup.Shutdown()

		reg := kernel.NewRegistry()
		_ = components.RegisterAll(reg)
		spec := worker.WorkerSpec{
			ComponentID: "noop_bench_worker", Version: "1.0.0", Digest: binSha, BinaryPath: binPath,
			PreferredProtocol: prefProto,
			DeclaredHooks:     []core.HookID{core.H01OnRequestHeaders, core.H02OnRequestReady, core.H03BeforeUpstreamAttempt, core.H07OnResponseHeaders, core.H10OnRequestComplete},
		}
		_ = reg.RegisterVersioned("noop_bench_worker", "1.0.0", func(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
			d, _ := reg.Descriptor("noop_bench_worker")
			return worker.NewWorkerComponent(id, spec, cfg, d, sup), nil
		}, core.ComponentDescriptor{Type: "noop_bench_worker", Version: "1.0.0", MountedHooks: spec.DeclaredHooks, Source: "worker_zip"})

		comps := []kernel.ComponentInstanceConfig{{ID: "guard-1", Type: components.MandatoryGuardType}}
		for i := 0; i < workerCount; i++ {
			comps = append(comps, kernel.ComponentInstanceConfig{ID: fmt.Sprintf("nw-%d", i), Type: "noop_bench_worker", Version: "1.0.0"})
		}
		comps = append(comps,
			kernel.ComponentInstanceConfig{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{"model": "gpt-mock", "channel": "ch1", "provider": "openai", "endpoint_url": upSrv.URL, "credential_ref": "mk", "allow_private": true}},
			kernel.ComponentInstanceConfig{ID: "rl-1", Type: components.ModelRateLimitType},
		)
		cfg := kernel.GatewayConfig{
			Version: fmt.Sprintf("b-%s-%d", modeLabel, workerCount), MandatoryComponents: []string{components.MandatoryGuardType},
			Tenants:   []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
			APIKeys:   []kernel.APIKeyConfig{{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k1")}},
			Pipelines: []kernel.PipelineConfig{{ID: "p1", Components: comps}},
		}
		mgr, err := kernel.NewSnapshotManager(cfg, reg, kernel.ComponentDeps{AuxClient: tr})
		if err != nil {
			panic(err)
		}
		defer func() { _ = mgr.Shutdown(context.Background()) }()
		h := kernel.NewHTTPHandler(kernel.NewEngine(mgr, providers, tr, nil, nil), nil)

		// Warmup
		for i := 0; i < 16; i++ {
			r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(payload))
			r.Header.Set("Authorization", "Bearer k1")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
		}

		runtime.GC()
		var mBefore, mAfter runtime.MemStats
		runtime.ReadMemStats(&mBefore)
		lat := make([]time.Duration, reqs)
		var next atomic.Int64
		var errs atomic.Int64
		startAll := time.Now()
		var wg sync.WaitGroup
		for c := 0; c < *conc; c++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					idx := int(next.Add(1) - 1)
					if idx >= reqs {
						return
					}
					st := time.Now()
					r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(payload))
					r.Header.Set("Authorization", "Bearer k1")
					w := httptest.NewRecorder()
					h.ServeHTTP(w, r)
					lat[idx] = time.Since(st)
					if w.Code != http.StatusOK {
						errs.Add(1)
					}
				}
			}()
		}
		wg.Wait()
		totalDur := time.Since(startAll)
		runtime.ReadMemStats(&mAfter)
		if errs.Load() != 0 {
			panic(fmt.Sprintf("%s worker=%d failed %d reqs", modeLabel, workerCount, errs.Load()))
		}
		sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
		return float64(reqs) / totalDur.Seconds(), percentile(lat, 0.50), percentile(lat, 0.99),
			float64(mAfter.TotalAlloc-mBefore.TotalAlloc) / float64(reqs) / 1024.0,
			mAfter.NumGC - mBefore.NumGC, float64(mAfter.Sys) / (1024 * 1024)
	}

	payload1K := []byte(fmt.Sprintf(`{"model":"gpt-mock","messages":[{"role":"user","content":"%s"}]}`, strings.Repeat("A", 920)))
	payload100K := []byte(fmt.Sprintf(`{"model":"gpt-mock","messages":[{"role":"user","content":"%s"}]}`, strings.Repeat("B", 100*1024)))

	for _, count := range []int{0, 1, 5, 10, 20} {
		rps, p50, p99, alc, gcs, sysMB := runHTTPPipeline("v1_legacy_1K", noopLegacyBin, noopLegacySha, sdk.SDKProtocolVersion, count, payload1K, *scaleReqs)
		fmt.Printf("payload=1KiB   mode=v1_legacy       workers=%02d rps=%-8.1f p50=%-9s p99=%-9s alloc=%.1fKiB/op gcs=%d sys=%.1fMB\n",
			count, rps, p50.Round(time.Microsecond), p99.Round(time.Microsecond), alc, gcs, sysMB)
		if count > 0 {
			rps, p50, p99, alc, gcs, sysMB = runHTTPPipeline("v13_meta_1K", noopMetaBin, noopMetaSha, sdk.SDKProtocolV2, count, payload1K, *scaleReqs)
			fmt.Printf("payload=1KiB   mode=v13_meta_proj   workers=%02d rps=%-8.1f p50=%-9s p99=%-9s alloc=%.1fKiB/op gcs=%d sys=%.1fMB\n",
				count, rps, p50.Round(time.Microsecond), p99.Round(time.Microsecond), alc, gcs, sysMB)
			rps, p50, p99, alc, gcs, sysMB = runHTTPPipeline("v13_body_1K", noopBodyBin, noopBodySha, sdk.SDKProtocolV2, count, payload1K, *scaleReqs)
			fmt.Printf("payload=1KiB   mode=v13_body_cached workers=%02d rps=%-8.1f p50=%-9s p99=%-9s alloc=%.1fKiB/op gcs=%d sys=%.1fMB\n",
				count, rps, p50.Round(time.Microsecond), p99.Round(time.Microsecond), alc, gcs, sysMB)
		}
	}
	for _, count := range []int{5, 10, 20} {
		rps, p50, p99, alc, gcs, sysMB := runHTTPPipeline("v1_legacy_100K", noopLegacyBin, noopLegacySha, sdk.SDKProtocolVersion, count, payload100K, *ablationReqs)
		fmt.Printf("payload=100KiB mode=v1_legacy       workers=%02d rps=%-8.1f p50=%-9s p99=%-9s alloc=%.1fKiB/op gcs=%d sys=%.1fMB\n",
			count, rps, p50.Round(time.Microsecond), p99.Round(time.Microsecond), alc, gcs, sysMB)
		rps, p50, p99, alc, gcs, sysMB = runHTTPPipeline("v13_meta_100K", noopMetaBin, noopMetaSha, sdk.SDKProtocolV2, count, payload100K, *ablationReqs)
		fmt.Printf("payload=100KiB mode=v13_meta_proj   workers=%02d rps=%-8.1f p50=%-9s p99=%-9s alloc=%.1fKiB/op gcs=%d sys=%.1fMB\n",
			count, rps, p50.Round(time.Microsecond), p99.Round(time.Microsecond), alc, gcs, sysMB)
		rps, p50, p99, alc, gcs, sysMB = runHTTPPipeline("v13_body_100K", noopBodyBin, noopBodySha, sdk.SDKProtocolV2, count, payload100K, *ablationReqs)
		fmt.Printf("payload=100KiB mode=v13_body_cached workers=%02d rps=%-8.1f p50=%-9s p99=%-9s alloc=%.1fKiB/op gcs=%d sys=%.1fMB\n",
			count, rps, p50.Round(time.Microsecond), p99.Round(time.Microsecond), alc, gcs, sysMB)
	}

	// SSE Streaming check with v2 sse_buf_worker
	fmt.Println("\n=== PART B2: Concurrent SSE Streaming (v2 WithFields Worker) ===")
	{
		sup, _ := worker.NewSupervisor(filepath.Join(tmpDir, "sse-sock"), worker.ServiceDeps{})
		defer sup.Shutdown()
		reg := kernel.NewRegistry()
		_ = components.RegisterAll(reg)
		sseSpec := worker.WorkerSpec{
			ComponentID: "sse_buf_worker", Version: "1.0.0", Digest: sseBufSha, BinaryPath: sseBufBin,
			PreferredProtocol: sdk.SDKProtocolV2,
			DeclaredHooks:     []core.HookID{core.H08OnResponseData, core.H09OnResponseEnd},
		}
		_ = reg.RegisterVersioned("sse_buf_worker", "1.0.0", func(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
			d, _ := reg.Descriptor("sse_buf_worker")
			return worker.NewWorkerComponent(id, sseSpec, cfg, d, sup), nil
		}, core.ComponentDescriptor{Type: "sse_buf_worker", Version: "1.0.0", Schema: core.ConfigSchema{AllowUnknown: true}, MountedHooks: sseSpec.DeclaredHooks, Source: "worker_zip"})
		cfg := kernel.GatewayConfig{
			Version: "sse-v2", MandatoryComponents: []string{components.MandatoryGuardType},
			Tenants:   []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
			APIKeys:   []kernel.APIKeyConfig{{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k1")}},
			Pipelines: []kernel.PipelineConfig{{ID: "p1", Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "sse-1", Type: "sse_buf_worker", Version: "1.0.0", Config: map[string]any{"buffer_chars": 8}},
				{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{"model": "gpt-mock", "channel": "ch1", "provider": "openai", "endpoint_url": upSrv.URL, "credential_ref": "mk", "allow_private": true}},
				{ID: "rl-1", Type: components.ModelRateLimitType},
			}}},
		}
		mgr, err := kernel.NewSnapshotManager(cfg, reg, kernel.ComponentDeps{AuxClient: tr})
		if err != nil {
			panic(err)
		}
		srv := httptest.NewServer(kernel.NewHTTPHandler(kernel.NewEngine(mgr, providers, tr, nil, nil), nil))
		cl := srv.Client()
		// Quick sanity check on 1 SSE request before concurrent burst
		{
			testReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","stream":true,"messages":[{"role":"user","content":"sse"}]}`))
			testReq.Header.Set("Authorization", "Bearer k1")
			tResp, terr := cl.Do(testReq)
			if terr != nil {
				panic(terr)
			}
			tb, _ := io.ReadAll(tResp.Body)
			_ = tResp.Body.Close()
			if tResp.StatusCode != http.StatusOK {
				panic(fmt.Sprintf("SSE warmup failed: status=%d body=%s", tResp.StatusCode, string(tb)))
			}
		}
		sseLat := make([]time.Duration, *sseStreams)
		var sseErrs atomic.Int64
		var wg sync.WaitGroup
		stAll := time.Now()
		for i := 0; i < *sseStreams; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				st := time.Now()
				req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","stream":true,"messages":[{"role":"user","content":"sse"}]}`))
				req.Header.Set("Authorization", "Bearer k1")
				resp, err := cl.Do(req)
				if err != nil {
					sseErrs.Add(1)
					return
				}
				_, _ = io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				sseLat[idx] = time.Since(st)
				if resp.StatusCode != http.StatusOK {
					sseErrs.Add(1)
				}
			}(i)
		}
		wg.Wait()
		tot := time.Since(stAll)
		srv.Close()
		_ = mgr.Shutdown(context.Background())
		sort.Slice(sseLat, func(i, j int) bool { return sseLat[i] < sseLat[j] })
		fmt.Printf("sse_v2_worker: streams=%d events=%d p50=%s p99=%s total=%s errs=%d\n",
			*sseStreams, *sseEvents, percentile(sseLat, 0.50).Round(time.Millisecond), percentile(sseLat, 0.99).Round(time.Millisecond), tot.Round(time.Millisecond), sseErrs.Load())
	}

	// =========================================================================
	// PART C: Snapshot Scale & Incremental Compilation Benchmark (A13-03)
	// =========================================================================
	fmt.Println("\n=== PART C: Snapshot Scale & Incremental Compilation (1k / 10k / 100k API Keys, A13-03) ===")
	for _, numKeys := range []int{1000, 10000, 100000} {
		sup, _ := worker.NewSupervisor(filepath.Join(tmpDir, fmt.Sprintf("scale-%d", numKeys)), worker.ServiceDeps{})
		reg := kernel.NewRegistry()
		_ = components.RegisterAll(reg)
		echoSpec := worker.WorkerSpec{
			ComponentID: "echo_guard", Version: "1.0.0", Digest: echoSha, BinaryPath: echoBin,
			PreferredProtocol: sdk.SDKProtocolV2,
			DeclaredHooks:     []core.HookID{core.H01OnRequestHeaders, core.H02OnRequestReady, core.H08OnResponseData, core.H09OnResponseEnd, core.H10OnRequestComplete},
			DeclaredServices:  []string{"approved_detector_call", "inc_metric", "record_audit"},
		}
		_ = reg.RegisterVersioned("echo_guard", "1.0.0", func(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
			d, _ := reg.Descriptor("echo_guard")
			return worker.NewWorkerComponent(id, echoSpec, cfg, d, sup), nil
		}, core.ComponentDescriptor{Type: "echo_guard", Version: "1.0.0", Schema: core.ConfigSchema{AllowUnknown: true}, MountedHooks: echoSpec.DeclaredHooks, Source: "worker_zip"})

		keys := make([]kernel.APIKeyConfig, numKeys)
		for i := 0; i < numKeys; i++ {
			keys[i] = kernel.APIKeyConfig{
				ID:        fmt.Sprintf("k-%06d", i),
				TenantID:  "t1",
				SubjectID: fmt.Sprintf("u-%06d", i),
				Role:      core.RoleCaller,
				KeySHA256: fmt.Sprintf("hash-%06d", i),
			}
		}
		cfg := kernel.GatewayConfig{
			Version:             fmt.Sprintf("scale-%d-v0", numKeys),
			MandatoryComponents: []string{components.MandatoryGuardType},
			DefaultPipelineID:   "p-main",
			Tenants: []kernel.TenantConfig{
				{ID: "t1", DefaultPipelineID: "p-main", AllowedPipelines: []string{"p-main", "p-alt"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}},
			},
			APIKeys: keys,
			ModelCatalog: []core.ModelCatalogEntry{
				{LogicalModel: "gpt-mock", Model: "gpt-mock", Channel: "ch1", Provider: "openai", EndpointURL: upSrv.URL, CredentialRef: "mk", AllowPrivate: true, Weight: 10},
			},
			Pipelines: []kernel.PipelineConfig{
				{
					ID: "p-main",
					Components: []kernel.ComponentInstanceConfig{
						{ID: "guard-1", Type: components.MandatoryGuardType},
						{ID: "echo-1", Type: "echo_guard", Version: "1.0.0", Digest: echoSha},
						{ID: "router-1", Type: components.RouterCatalogType, Config: map[string]any{"strategy": "weighted"}},
					},
				},
				{
					ID: "p-alt",
					Components: []kernel.ComponentInstanceConfig{
						{ID: "guard-2", Type: components.MandatoryGuardType},
						{ID: "router-2", Type: components.RouterCatalogType, Config: map[string]any{"strategy": "priority"}},
					},
				},
			},
		}

		runtime.GC()
		coldStart := time.Now()
		mgr, err := kernel.NewSnapshotManager(cfg, reg, kernel.ComponentDeps{AuxClient: tr})
		if err != nil {
			panic(err)
		}
		coldDur := time.Since(coldStart)
		pid0 := sup.Statuses()[0].PID
		heap0, sys0, gc0 := readMemMB()

		// 1) Incremental: Add 1 API Key
		cfgKey := cfg
		cfgKey.Version = fmt.Sprintf("scale-%d-key1", numKeys)
		newKeys := make([]kernel.APIKeyConfig, len(keys)+1)
		copy(newKeys, keys)
		newKeys[len(keys)] = kernel.APIKeyConfig{ID: "k-added", TenantID: "t1", SubjectID: "u-added", Role: core.RoleCaller, KeySHA256: "hash-added"}
		cfgKey.APIKeys = newKeys
		tKey := time.Now()
		if err := mgr.Reload(context.Background(), cfgKey, 2*time.Second); err != nil {
			panic(err)
		}
		dKey := time.Since(tKey)
		csKey := mgr.Current().CompileStats

		// 2) Incremental: Change 1 ModelCatalog channel weight
		cfgModel := cfgKey
		cfgModel.Version = fmt.Sprintf("scale-%d-model1", numKeys)
		cfgModel.ModelCatalog = []core.ModelCatalogEntry{
			{LogicalModel: "gpt-mock", Model: "gpt-mock", Channel: "ch1", Provider: "openai", EndpointURL: upSrv.URL, CredentialRef: "mk", AllowPrivate: true, Weight: 25},
		}
		tModel := time.Now()
		if err := mgr.Reload(context.Background(), cfgModel, 2*time.Second); err != nil {
			panic(err)
		}
		dModel := time.Since(tModel)
		csModel := mgr.Current().CompileStats

		// 3) Incremental: Change unrelated pipeline p-alt only -> p-main echo_guard PID stays identical!
		cfgPipe := cfgModel
		cfgPipe.Version = fmt.Sprintf("scale-%d-pipe1", numKeys)
		cfgPipe.Pipelines = []kernel.PipelineConfig{
			cfgModel.Pipelines[0],
			{
				ID: "p-alt",
				Components: []kernel.ComponentInstanceConfig{
					{ID: "guard-2", Type: components.MandatoryGuardType},
					{ID: "router-2", Type: components.RouterCatalogType, Config: map[string]any{"strategy": "weighted"}},
				},
			},
		}
		tPipe := time.Now()
		if err := mgr.Reload(context.Background(), cfgPipe, 2*time.Second); err != nil {
			panic(err)
		}
		dPipe := time.Since(tPipe)
		csPipe := mgr.Current().CompileStats
		pidEnd := sup.Statuses()[0].PID
		restarts := sup.Statuses()[0].Restarts
		heapEnd, sysEnd, gcEnd := readMemMB()

		fmt.Printf("keys=%-6d cold=%-9s keyInc=%-9s (pipeReused=%d instReused=%d compileUs=%d) modelInc=%-9s (idReused=%v pipeReused=%d instReused=%d compileUs=%d) pipeInc=%-9s (idReused=%v pipeReused=%d/%d instReused=%d created=%d compileUs=%d) workerRestarts=%d pidMatch=%v heap=%.1fMB->%.1fMB sys=%.1fMB->%.1fMB gcs=%d\n",
			numKeys,
			coldDur.Round(time.Microsecond),
			dKey.Round(time.Microsecond), csKey.PipelinesReused, csKey.InstancesReused, csKey.DurationMicros,
			dModel.Round(time.Microsecond), csModel.IdentityReused, csModel.PipelinesReused, csModel.InstancesReused, csModel.DurationMicros,
			dPipe.Round(time.Microsecond), csPipe.IdentityReused, csPipe.PipelinesReused, csPipe.PipelinesReused+csPipe.PipelinesRebuilt, csPipe.InstancesReused, csPipe.InstancesCreated, csPipe.DurationMicros,
			restarts, pid0 == pidEnd, heap0, heapEnd, sys0, sysEnd, gcEnd-gc0)

		_ = mgr.Shutdown(context.Background())
		sup.Shutdown()
		debug.FreeOSMemory()
	}
}
