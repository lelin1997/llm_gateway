package worker_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/resources"
	"github.com/lelin1997/llm_gateway/internal/transport"
	"github.com/lelin1997/llm_gateway/internal/worker"
)

func buildWorkerBinary(t *testing.T, pkgRel, outPath, ldflags string) string {
	t.Helper()
	args := []string{"build"}
	if ldflags != "" {
		args = append(args, "-ldflags", ldflags)
	}
	args = append(args, "-o", outPath, pkgRel)
	cmd := exec.Command("go", args...)
	cmd.Dir = filepath.Join("..", "..")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go build %s failed: %v\n%s", pkgRel, err, string(out))
	}
	sha, err := worker.FileSHA256(outPath)
	if err != nil {
		t.Fatalf("FileSHA256(%s): %v", outPath, err)
	}
	return sha
}

func TestWorkerUDSIPCConcurrencyCancelPatchAndStreamingSSE(t *testing.T) {
	tmpDir := t.TempDir()
	echoBin := filepath.Join(tmpDir, "echo_guard")
	echoSha := buildWorkerBinary(t, "./examples/components/echo_guard", echoBin, "-X main.componentVersion=1.0.0")

	bufBin := filepath.Join(tmpDir, "sse_buf_worker")
	bufSha := buildWorkerBinary(t, "./examples/components/sse_buf_worker", bufBin, "")

	sgBin := filepath.Join(tmpDir, "secret_guard_worker")
	sgSha := buildWorkerBinary(t, "./examples/components/secret_guard_worker", sgBin, "")

	// Mock upstream supporting both normal JSON and slow multi-chunk SSE
	upSrv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, body []byte, w http.ResponseWriter) {
		var req map[string]any
		_ = json.Unmarshal(body, &req)
		if stream, _ := req["stream"].(bool); stream {
			if strings.Contains(string(body), "CANCEL_STREAM") {
				// Emit an unverified first half ("secr") then pause so client cancel aborts before H09 EOF
				provider.WriteMockSSEResponse(w, "gpt-mock", []string{"secr", "et_part"}, &core.Usage{PromptTokens: 4, CompletionTokens: 2, TotalTokens: 6}, 300*time.Millisecond)
				return
			}
			provider.WriteMockSSEResponse(w, "gpt-mock", []string{"sec", "ret ", "tok", "en"}, &core.Usage{PromptTokens: 5, CompletionTokens: 4, TotalTokens: 9}, 0)
			return
		}
		provider.WriteMockJSONResponse(w, "gpt-mock", "ok", core.Usage{PromptTokens: 5, CompletionTokens: 2, TotalTokens: 7})
	})
	defer upSrv.Close()

	// Approved detector HTTP server
	detSrv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, body []byte, w http.ResponseWriter) {
		w.WriteHeader(http.StatusOK)
		if strings.Contains(string(body), "LEAK_DETECTOR") {
			_, _ = w.Write([]byte(`{"action":"block","reason":"detector caught secret"}`))
			return
		}
		_, _ = w.Write([]byte(`{"action":"allow"}`))
	})
	defer detSrv.Close()

	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk-up"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	resReg := resources.NewRegistry()
	_ = resReg.Upsert(resources.ApprovedResource{
		ID: "det-t1", Type: "detector", Name: "Tenant1 Detector", TenantID: "t1",
		Protocol: "custom_http", EndpointURL: detSrv.URL, AllowPrivate: true, Approved: true, Enabled: true,
	})
	_ = resReg.Upsert(resources.ApprovedResource{
		ID: "det-t2", Type: "detector", Name: "Tenant2 Detector", TenantID: "t2",
		Protocol: "custom_http", EndpointURL: detSrv.URL, AllowPrivate: true, Approved: true, Enabled: true,
	})

	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	sup, err := worker.NewSupervisor(filepath.Join(tmpDir, "socks"), worker.ServiceDeps{
		Metrics:   metrics,
		Audit:     audit,
		AuxClient: tr,
		Resources: resReg,
	})
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	defer sup.Shutdown()

	reg := kernel.NewRegistry()
	if err := components.RegisterAll(reg); err != nil {
		t.Fatalf("RegisterAll: %v", err)
	}

	echoSpec := worker.WorkerSpec{
		ComponentID: "echo_guard", Version: "1.0.0", Digest: echoSha, BinaryPath: echoBin,
		DeclaredHooks:    []core.HookID{core.H01OnRequestHeaders, core.H02OnRequestReady, core.H08OnResponseData, core.H09OnResponseEnd, core.H10OnRequestComplete},
		DeclaredServices: []string{"approved_detector_call", "inc_metric", "record_audit"},
	}
	if err := reg.Register("echo_guard", func(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
		desc, _ := reg.Descriptor("echo_guard")
		return worker.NewWorkerComponent(id, echoSpec, cfg, desc, sup), nil
	}, core.ComponentDescriptor{
		Type: "echo_guard", Version: "1.0.0",
		MountedHooks: echoSpec.DeclaredHooks,
		Schema:       core.ConfigSchema{AllowUnknown: true},
	}); err != nil {
		t.Fatalf("register echo_guard: %v", err)
	}

	bufSpec := worker.WorkerSpec{
		ComponentID: "sse_buf_worker", Version: "1.0.0", Digest: bufSha, BinaryPath: bufBin,
		DeclaredHooks: []core.HookID{core.H08OnResponseData, core.H09OnResponseEnd},
	}
	if err := reg.Register("sse_buf_worker", func(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
		desc, _ := reg.Descriptor("sse_buf_worker")
		return worker.NewWorkerComponent(id, bufSpec, cfg, desc, sup), nil
	}, core.ComponentDescriptor{
		Type: "sse_buf_worker", Version: "1.0.0",
		MountedHooks: bufSpec.DeclaredHooks,
		Schema:       core.ConfigSchema{AllowUnknown: true},
	}); err != nil {
		t.Fatalf("register sse_buf_worker: %v", err)
	}

	sgSpec := worker.WorkerSpec{
		ComponentID: "secret_guard_worker", Version: "1.0.0", Digest: sgSha, BinaryPath: sgBin,
		DeclaredHooks:    []core.HookID{core.H02OnRequestReady, core.H11OnUpstreamRequestReady},
		DeclaredServices: []string{"approved_detector_call", "inc_metric", "record_audit"},
		Mandatory:        true,
	}
	if err := reg.Register("secret_guard_worker", func(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
		desc, _ := reg.Descriptor("secret_guard_worker")
		return worker.NewWorkerComponent(id, sgSpec, cfg, desc, sup), nil
	}, core.ComponentDescriptor{
		Type: "secret_guard_worker", Version: "1.0.0",
		MountedHooks: sgSpec.DeclaredHooks,
		Schema:       core.ConfigSchema{AllowUnknown: true},
	}); err != nil {
		t.Fatalf("register secret_guard_worker: %v", err)
	}

	cfg := kernel.GatewayConfig{
		Version:             "wtest-v1",
		PolicyVersion:       "v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants:             []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p-main", AllowedPipelines: []string{"p-main", "p-slow", "p-cross"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
		APIKeys: []kernel.APIKeyConfig{
			{ID: "k-main", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k-main"), DefaultPipelineID: "p-main"},
			{ID: "k-slow", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k-slow"), DefaultPipelineID: "p-slow"},
			{ID: "k-cross", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k-cross"), DefaultPipelineID: "p-cross"},
		},
		Pipelines: []kernel.PipelineConfig{
			{
				ID: "p-main",
				Components: []kernel.ComponentInstanceConfig{
					{ID: "guard-1", Type: components.MandatoryGuardType},
					{ID: "sg-1", Type: "secret_guard_worker", Config: map[string]any{"detector": "det-t1", "timeout_ms": 1500, "fail_closed": true}},
					{ID: "echo-1", Type: "echo_guard", Config: map[string]any{"blocked_tags": []string{"ECHO_BLOCK"}}},
					// Two simultaneous buffering SSE Worker components verifying ordered transform + H09 cascading EOF!
					{ID: "buf-1", Type: "sse_buf_worker", Config: map[string]any{"buffer_chars": 8, "replace_from": "secret", "replace_to": "REDACTED"}},
					{ID: "buf-2", Type: "sse_buf_worker", Config: map[string]any{"buffer_chars": 50, "suffix_on_eof": " [EOF2]"}},
					{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{
						"model": "gpt-mock", "channel": "ch1", "provider": "openai", "endpoint_url": upSrv.URL, "credential_ref": "mk", "allow_private": true,
					}},
					{ID: "rl-1", Type: components.ModelRateLimitType},
				},
			},
			{
				ID: "p-slow",
				Components: []kernel.ComponentInstanceConfig{
					{ID: "guard-slow", Type: components.MandatoryGuardType},
					{ID: "echo-slow", Type: "echo_guard", Config: map[string]any{"sleep_ms": 400, "timeout_ms": 50}},
					{ID: "router-slow", Type: components.RouterBasicType, Config: map[string]any{
						"model": "gpt-mock", "channel": "ch1", "provider": "openai", "endpoint_url": upSrv.URL, "credential_ref": "mk", "allow_private": true,
					}},
					{ID: "rl-slow", Type: components.ModelRateLimitType},
				},
			},
			{
				ID: "p-cross",
				Components: []kernel.ComponentInstanceConfig{
					{ID: "guard-cross", Type: components.MandatoryGuardType},
					// Attempting to reference tenant t2's detector from tenant t1 -> MUST fail closed via reverse RPC tenant check!
					{ID: "sg-cross", Type: "secret_guard_worker", Config: map[string]any{"detector": "det-t2", "timeout_ms": 1000, "fail_closed": true}},
					{ID: "router-cross", Type: components.RouterBasicType, Config: map[string]any{
						"model": "gpt-mock", "channel": "ch1", "provider": "openai", "endpoint_url": upSrv.URL, "credential_ref": "mk", "allow_private": true,
					}},
					{ID: "rl-cross", Type: components.ModelRateLimitType},
				},
			},
		},
	}

	mgr, err := kernel.NewSnapshotManager(cfg, reg, kernel.ComponentDeps{Metrics: metrics, Audit: audit, AuxClient: tr})
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	eng := kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, metrics, audit)
	h := kernel.NewHTTPHandler(eng, nil)

	// 1. Concurrent IPC calls across 24 goroutines + reverse RPC metric/detector + H02->H11 reuse
	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"concurrent hello"}]}`))
			req.Header.Set("Authorization", "Bearer k-main")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != http.StatusOK {
				t.Errorf("concurrent IPC request failed: code=%d body=%s", w.Code, w.Body.String())
			}
		}()
	}
	wg.Wait()

	// 2. Illegal patch test: echo_guard sets both legal + Authorization header -> rejected with zero partial mutation!
	reqIll := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"hello"}]}`))
	reqIll.Header.Set("Authorization", "Bearer k-main")
	reqIll.Header.Set("x-test-illegal-patch", "1")
	wIll := httptest.NewRecorder()
	h.ServeHTTP(wIll, reqIll)
	if wIll.Code == http.StatusOK {
		t.Fatalf("expected illegal Authorization patch rejected, got 200")
	}

	// 3. Reverse RPC detector block + cross-tenant detector isolation
	reqDet := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"LEAK_DETECTOR"}]}`))
	reqDet.Header.Set("Authorization", "Bearer k-main")
	wDet := httptest.NewRecorder()
	h.ServeHTTP(wDet, reqDet)
	if wDet.Code != http.StatusForbidden {
		t.Fatalf("expected 403 detector block, got %d body=%s", wDet.Code, wDet.Body.String())
	}

	reqCross := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"hello"}]}`))
	reqCross.Header.Set("Authorization", "Bearer k-cross")
	wCross := httptest.NewRecorder()
	h.ServeHTTP(wCross, reqCross)
	if wCross.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected cross-tenant detector rejected fail-closed 503, got %d body=%s", wCross.Code, wCross.Body.String())
	}

	// 4a. Slow Worker cooperative cancel via Worker ctx.Deadline() -> finishes in ~50ms (499 or 503), never waits 400ms
	t0 := time.Now()
	reqSlow := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"slow"}]}`))
	reqSlow.Header.Set("Authorization", "Bearer k-slow")
	wSlow := httptest.NewRecorder()
	h.ServeHTTP(wSlow, reqSlow)
	if (wSlow.Code != http.StatusServiceUnavailable && wSlow.Code != 499) || time.Since(t0) > 250*time.Millisecond {
		t.Fatalf("expected fast deadline timeout 503/499, got code=%d elapsed=%v body=%s", wSlow.Code, time.Since(t0), wSlow.Body.String())
	}

	// 4b. Uncooperative blocking Worker in H01 (ignores ctx.Done()) -> Master MUST abort IPC call at 50ms, return 503, and discard late result!
	t1 := time.Now()
	reqBlock := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"blocked"}]}`))
	reqBlock.Header.Set("Authorization", "Bearer k-slow")
	reqBlock.Header.Set("x-test-slow-ms", "1")
	wBlock := httptest.NewRecorder()
	h.ServeHTTP(wBlock, reqBlock)
	if wBlock.Code != http.StatusServiceUnavailable || time.Since(t1) > 250*time.Millisecond {
		t.Fatalf("expected master timeout 503 on uncooperative blocking worker, got code=%d elapsed=%v body=%s", wBlock.Code, time.Since(t1), wBlock.Body.String())
	}

	// 5. Streaming SSE through TWO simultaneous buffering Worker instances (buf-1 -> buf-2 + H09 cascading EOF)
	reqSSE := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","stream":true,"messages":[{"role":"user","content":"sse"}]}`))
	reqSSE.Header.Set("Authorization", "Bearer k-main")
	wSSE := httptest.NewRecorder()
	h.ServeHTTP(wSSE, reqSSE)
	if wSSE.Code != http.StatusOK {
		t.Fatalf("expected SSE 200, got %d body=%s", wSSE.Code, wSSE.Body.String())
	}
	sseBody := wSSE.Body.String()
	if !strings.Contains(sseBody, "REDACTED") || strings.Contains(sseBody, "secret token") || !strings.Contains(sseBody, "[EOF2]") {
		t.Fatalf("expected two-stage Worker SSE redaction + cascading EOF suffix, got:\n%s", sseBody)
	}

	// 6. Canceled stream MUST discard buffered unverified prefix without firing H09 [EOF2]
	cctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	reqCan := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","stream":true,"messages":[{"role":"user","content":"CANCEL_STREAM"}]}`)).WithContext(cctx)
	reqCan.Header.Set("Authorization", "Bearer k-main")
	wCan := httptest.NewRecorder()
	h.ServeHTTP(wCan, reqCan)
	if strings.Contains(wCan.Body.String(), "[EOF2]") || strings.Contains(wCan.Body.String(), "secr") {
		t.Fatalf("canceled stream leaked unverified buffer or ran H09 EOF:\n%s", wCan.Body.String())
	}

	// 7. Verify WorkerStatus lists real live OS PIDs for all 3 Workers
	statuses := sup.Statuses()
	if len(statuses) != 3 {
		t.Fatalf("expected 3 managed worker processes, got %d: %+v", len(statuses), statuses)
	}
	for _, st := range statuses {
		if st.PID <= 0 || !st.Healthy {
			t.Fatalf("expected healthy live PID for %s, got %+v", st.Key, st)
		}
	}
}
