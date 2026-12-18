package kernel_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/provider"
)

func TestKernel11HooksNormalJSONAndCacheShortCircuit(t *testing.T) {
	srv, behavior := provider.NewMockUpstreamServer(nil)
	defer srv.Close()

	rec := &hookRecorder{}
	reg, err := newProbeRegistry(rec, nil)
	if err != nil {
		t.Fatalf("newProbeRegistry: %v", err)
	}
	cfg := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	eng, _, _, err := buildTestEngine(cfg, reg, nil)
	if err != nil {
		t.Fatalf("buildTestEngine: %v", err)
	}

	// 1. Normal JSON request -> all hooks except H05 (non-streaming) fire once in order.
	reqHeaders := http.Header{"Authorization": []string{"Bearer secret-client-key-a"}}
	body := `{"model":"gpt-mock","messages":[{"role":"user","content":"hello world"}]}`
	sink := newMemoryResponseSink()
	rctx := eng.HandleChatCompletion(context.Background(), reqHeaders, strings.NewReader(body), sink)

	if sink.Status() != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", sink.Status(), sink.BodyString())
	}
	if behavior.AttemptCount() != 1 {
		t.Fatalf("expected 1 upstream attempt, got %d", behavior.AttemptCount())
	}

	// Verify exact hook sequence from probe-1.
	gotHooks := make([]core.HookID, 0)
	for _, ev := range rec.Events() {
		gotHooks = append(gotHooks, ev.Hook)
	}
	wantHooks := []core.HookID{
		core.H01OnRequestHeaders,
		core.H02OnRequestReady,
		core.H03BeforeUpstreamAttempt,
		core.H11OnUpstreamRequestReady,
		core.H04OnUpstreamHeaders,
		core.H07OnResponseHeaders,
		core.H08OnResponseData,
		core.H09OnResponseEnd,
		core.H06OnUpstreamAttemptEnd,
		core.H10OnRequestComplete,
	}
	if len(gotHooks) != len(wantHooks) {
		t.Fatalf("hook count mismatch: got %v, want %v", gotHooks, wantHooks)
	}
	for i := range wantHooks {
		if gotHooks[i] != wantHooks[i] {
			t.Fatalf("hook[%d] = %s, want %s (full=%v)", i, gotHooks[i], wantHooks[i], gotHooks)
		}
	}
	if rctx.Usage().TotalTokens != 16 {
		t.Fatalf("expected usage total=16, got %+v", rctx.Usage())
	}

	// 2. Cache short-circuit (RespondLocal in H02) -> zero upstream calls, still runs H07/H08/H09/H10.
	rec2 := &hookRecorder{}
	reg2, _ := newProbeRegistry(rec2, nil)
	eng2, _, _, err := buildTestEngine(cfg, reg2, nil)
	if err != nil {
		t.Fatalf("buildTestEngine 2: %v", err)
	}
	beforeAttempts := behavior.AttemptCount()
	sink2 := newMemoryResponseSink()
	cacheBody := `{"model":"gpt-mock","messages":[{"role":"user","content":"CACHE_HIT:ping"}]}`
	eng2.HandleChatCompletion(context.Background(), reqHeaders, strings.NewReader(cacheBody), sink2)

	if sink2.Status() != http.StatusOK || !strings.Contains(sink2.BodyString(), "cached-response-ok") {
		t.Fatalf("expected cached response, got status=%d body=%s", sink2.Status(), sink2.BodyString())
	}
	if behavior.AttemptCount() != beforeAttempts {
		t.Fatalf("cache hit must not call upstream; attempts changed %d -> %d", beforeAttempts, behavior.AttemptCount())
	}
	if rec2.CountHook(core.H03BeforeUpstreamAttempt) != 0 || rec2.CountHook(core.H06OnUpstreamAttemptEnd) != 0 {
		t.Fatalf("short-circuit must not enter upstream hooks")
	}
	if rec2.CountHook(core.H07OnResponseHeaders) != 1 || rec2.CountHook(core.H08OnResponseData) != 1 || rec2.CountHook(core.H09OnResponseEnd) != 1 || rec2.CountHook(core.H10OnRequestComplete) != 1 {
		t.Fatalf("short-circuit must still execute response & completion hooks, got %v", rec2.Events())
	}
}

func TestKernelFallbackRetryAndPostCommitNoRetry(t *testing.T) {
	// Primary fails with 503 retryable, fallback succeeds.
	primarySrv, primaryBeh := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"message":"overloaded"}}`))
	})
	defer primarySrv.Close()

	fallbackSrv, fallbackBeh := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		provider.WriteMockJSONResponse(w, "gpt-fallback", "served from fallback", core.Usage{PromptTokens: 4, CompletionTokens: 3, TotalTokens: 7})
	})
	defer fallbackSrv.Close()

	rec := &hookRecorder{}
	reg, _ := newProbeRegistry(rec, nil)
	cfg := baseGatewayConfig(primarySrv.URL+"/v1/chat/completions", fallbackSrv.URL+"/v1/chat/completions")
	eng, _, _, err := buildTestEngine(cfg, reg, nil)
	if err != nil {
		t.Fatalf("buildTestEngine: %v", err)
	}

	sink := newMemoryResponseSink()
	reqHeaders := http.Header{"Authorization": []string{"Bearer secret-client-key-a"}}
	eng.HandleChatCompletion(context.Background(), reqHeaders, strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"hi"}]}`), sink)

	if sink.Status() != http.StatusOK || !strings.Contains(sink.BodyString(), "served from fallback") {
		t.Fatalf("expected fallback 200, got status=%d body=%s", sink.Status(), sink.BodyString())
	}
	if primaryBeh.AttemptCount() != 1 || fallbackBeh.AttemptCount() != 1 {
		t.Fatalf("expected 1 primary + 1 fallback attempt, got primary=%d fallback=%d", primaryBeh.AttemptCount(), fallbackBeh.AttemptCount())
	}
	if rec.CountHook(core.H06OnUpstreamAttemptEnd) != 2 || rec.CountHook(core.H10OnRequestComplete) != 1 {
		t.Fatalf("expected H06=2 and H10=1, got H06=%d H10=%d", rec.CountHook(core.H06OnUpstreamAttemptEnd), rec.CountHook(core.H10OnRequestComplete))
	}

	// Post-commit stream failure MUST NOT transparently retry!
	midFailSrv, midFailBeh := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("data: {\"id\":\"1\",\"model\":\"gpt-mock\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}]}\n\n"))
		w.(http.Flusher).Flush()
		// Corrupt frame triggers post-commit stream error after headers & first chunk were committed.
		_, _ = w.Write([]byte("data: {malformed-json\n\n"))
		w.(http.Flusher).Flush()
	})
	defer midFailSrv.Close()

	cfg2 := baseGatewayConfig(midFailSrv.URL+"/v1/chat/completions", fallbackSrv.URL+"/v1/chat/completions")
	rec2 := &hookRecorder{}
	reg2, _ := newProbeRegistry(rec2, nil)
	eng2, _, _, err := buildTestEngine(cfg2, reg2, nil)
	if err != nil {
		t.Fatalf("buildTestEngine 2: %v", err)
	}
	fbBefore := fallbackBeh.AttemptCount()
	sink2 := newMemoryResponseSink()
	eng2.HandleChatCompletion(context.Background(), reqHeaders, strings.NewReader(`{"model":"gpt-mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`), sink2)

	if midFailBeh.AttemptCount() != 1 {
		t.Fatalf("expected 1 attempt on post-commit stream failure, got %d", midFailBeh.AttemptCount())
	}
	if fallbackBeh.AttemptCount() != fbBefore {
		t.Fatalf("post-commit error MUST NOT retry to fallback!")
	}
	if !strings.Contains(sink2.BodyString(), "event: error") {
		t.Fatalf("expected SSE error termination after commit, got %s", sink2.BodyString())
	}
}

func TestKernelPanicIsolationAndGuaranteedCleanup(t *testing.T) {
	srv, _ := provider.NewMockUpstreamServer(nil)
	defer srv.Close()

	var cleanupRan []string
	var mu sync.Mutex
	rec := &hookRecorder{}
	reg, err := newProbeRegistry(rec, func(r *kernel.Registry) error {
		if err := r.Register("panicker", func(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
			return &panicTestComp{id: id, mode: cfg["mode"].(string), log: &cleanupRan, mu: &mu}, nil
		}, core.ComponentDescriptor{
			Type:   "panicker",
			Schema: core.ConfigSchema{Fields: []core.FieldSchema{{Name: "mode", Type: core.FieldString, Required: true}}},
		}); err != nil {
			return err
		}
		return r.Register("cleanup_observer", func(id string, _ map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
			return &cleanupObserverComp{id: id, log: &cleanupRan, mu: &mu}, nil
		}, core.ComponentDescriptor{Type: "cleanup_observer"})
	})
	if err != nil {
		t.Fatalf("newProbeRegistry: %v", err)
	}

	// Case 1: Panic in H06 and H10 must NOT skip remaining H06 / H10 handlers!
	cfg := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	cfg.Pipelines[0].Components = append(cfg.Pipelines[0].Components,
		kernel.ComponentInstanceConfig{ID: "pan-1", Type: "panicker", Config: map[string]any{"mode": "h06_h10"}},
		kernel.ComponentInstanceConfig{ID: "clean-after", Type: "cleanup_observer"},
	)
	eng, _, _, err := buildTestEngine(cfg, reg, nil)
	if err != nil {
		t.Fatalf("buildTestEngine: %v", err)
	}
	sink := newMemoryResponseSink()
	reqHeaders := http.Header{"Authorization": []string{"Bearer secret-client-key-a"}}
	eng.HandleChatCompletion(context.Background(), reqHeaders, strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"hi"}]}`), sink)

	if sink.Status() != http.StatusOK {
		t.Fatalf("expected 200 even if cleanup handler panicked, got %d", sink.Status())
	}
	joined := strings.Join(cleanupRan, ",")
	if !strings.Contains(joined, "h06:clean-after") || !strings.Contains(joined, "h10:clean-after") {
		t.Fatalf("expected subsequent H06 and H10 cleanup handlers to execute after panic, got %v", cleanupRan)
	}

	// Case 2: Panic in H02 converts to safe 500 error without crashing and still runs H10.
	cleanupRan = nil
	cfg2 := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	cfg2.Pipelines[0].Components = append(cfg2.Pipelines[0].Components,
		kernel.ComponentInstanceConfig{ID: "pan-2", Type: "panicker", Config: map[string]any{"mode": "h02"}},
		kernel.ComponentInstanceConfig{ID: "clean-after", Type: "cleanup_observer"},
	)
	eng2, _, _, err := buildTestEngine(cfg2, reg, nil)
	if err != nil {
		t.Fatalf("buildTestEngine 2: %v", err)
	}
	sink2 := newMemoryResponseSink()
	eng2.HandleChatCompletion(context.Background(), reqHeaders, strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"hi"}]}`), sink2)
	if sink2.Status() != http.StatusInternalServerError {
		t.Fatalf("expected 500 on H02 panic, got %d body=%s", sink2.Status(), sink2.BodyString())
	}
	if !strings.Contains(strings.Join(cleanupRan, ","), "h10:clean-after") {
		t.Fatalf("expected H10 cleanup to run after H02 panic, got %v", cleanupRan)
	}
}

type panicTestComp struct {
	id   string
	mode string
	log  *[]string
	mu   *sync.Mutex
}

func (p *panicTestComp) Descriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{Type: "panicker", Version: "1.0.0"}
}

func (p *panicTestComp) Register(r kernel.Registrar) {
	if p.mode == "h02" {
		r.OnRequestReady(func(ctx *kernel.RequestContext) kernel.Action {
			panic("boom in h02")
		})
	}
	if p.mode == "h06_h10" {
		r.OnUpstreamAttemptEnd(func(ctx *kernel.AttemptContext) kernel.Action {
			panic("boom in h06")
		})
		r.OnRequestComplete(func(ctx *kernel.RequestContext) kernel.Action {
			panic("boom in h10")
		})
	}
}

type cleanupObserverComp struct {
	id  string
	log *[]string
	mu  *sync.Mutex
}

func (c *cleanupObserverComp) Descriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{Type: "cleanup_observer", Version: "1.0.0"}
}

func (c *cleanupObserverComp) Register(r kernel.Registrar) {
	r.OnUpstreamAttemptEnd(func(ctx *kernel.AttemptContext) kernel.Action {
		c.mu.Lock()
		*c.log = append(*c.log, "h06:"+c.id)
		c.mu.Unlock()
		return kernel.Continue()
	})
	r.OnRequestComplete(func(ctx *kernel.RequestContext) kernel.Action {
		c.mu.Lock()
		*c.log = append(*c.log, "h10:"+c.id)
		c.mu.Unlock()
		return kernel.Continue()
	})
}

func TestPipelineOrderValidationAndSelection(t *testing.T) {
	srv, _ := provider.NewMockUpstreamServer(nil)
	defer srv.Close()

	rec := &hookRecorder{}
	reg, _ := newProbeRegistry(rec, nil)
	deps := kernel.ComponentDeps{Metrics: core.NewInMemoryMetrics(), Audit: core.NewInMemoryAudit()}

	// 1. Custom HookOrder changes ONLY specified hook; default order preserved on others.
	cfg := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	cfg.Pipelines[0].Components = append(cfg.Pipelines[0].Components,
		kernel.ComponentInstanceConfig{ID: "buf-a", Type: components.SSEBufferFilterType, Config: map[string]any{"tag": "A"}},
		kernel.ComponentInstanceConfig{ID: "buf-b", Type: components.SSEBufferFilterType, Config: map[string]any{"tag": "B"}},
	)
	cfg.Pipelines[0].HookOrder = map[core.HookID][]string{
		// Swap buf-b before buf-a on BOTH H08 and H09 (consistent relative order!), leave guard-1 and probe-1 in place.
		core.H08OnResponseData: {"guard-1", "probe-1", "buf-b", "buf-a"},
		core.H09OnResponseEnd:  {"guard-1", "probe-1", "buf-b", "buf-a"},
	}
	snap, err := kernel.CompileSnapshot(cfg, reg, deps)
	if err != nil {
		t.Fatalf("expected valid custom HookOrder, got err: %v", err)
	}
	chains := snap.DescribeChains()
	h08Order := chains[0].HookOrder[core.H08OnResponseData]
	if strings.Join(h08Order, ",") != "guard-1,probe-1,buf-b,buf-a" {
		t.Fatalf("unexpected H08 order: %v", h08Order)
	}
	// H01 was not specified -> stays default: probe-1, audit-1
	h01Order := chains[0].HookOrder[core.H01OnRequestHeaders]
	if strings.Join(h01Order, ",") != "probe-1,audit-1" {
		t.Fatalf("expected H01 default order preserved, got %v", h01Order)
	}

	// 2. Reject missing member in HookOrder
	badMissing := baseGatewayConfig(srv.URL, "")
	badMissing.Pipelines[0].HookOrder = map[core.HookID][]string{
		core.H01OnRequestHeaders: {"probe-1"}, // missing audit-1
	}
	if _, err := kernel.CompileSnapshot(badMissing, reg, deps); err == nil {
		t.Fatalf("expected HookOrder missing member to be rejected")
	}

	// 3. Reject duplicate member in HookOrder
	badDup := baseGatewayConfig(srv.URL, "")
	badDup.Pipelines[0].HookOrder = map[core.HookID][]string{
		core.H01OnRequestHeaders: {"probe-1", "probe-1"},
	}
	if _, err := kernel.CompileSnapshot(badDup, reg, deps); err == nil {
		t.Fatalf("expected HookOrder duplicate member to be rejected")
	}

	// 4. Reject unknown/cross-hook member in HookOrder
	badUnknown := baseGatewayConfig(srv.URL, "")
	badUnknown.Pipelines[0].HookOrder = map[core.HookID][]string{
		core.H01OnRequestHeaders: {"probe-1", "router-1"}, // router-1 is not mounted on H01
	}
	if _, err := kernel.CompileSnapshot(badUnknown, reg, deps); err == nil {
		t.Fatalf("expected HookOrder unmounted member to be rejected")
	}

	// 5. Reject conflicting H08 vs H09 relative order
	badConflict := baseGatewayConfig(srv.URL, "")
	badConflict.Pipelines[0].Components = append(badConflict.Pipelines[0].Components,
		kernel.ComponentInstanceConfig{ID: "buf-a", Type: components.SSEBufferFilterType},
		kernel.ComponentInstanceConfig{ID: "buf-b", Type: components.SSEBufferFilterType},
	)
	badConflict.Pipelines[0].HookOrder = map[core.HookID][]string{
		core.H08OnResponseData: {"guard-1", "probe-1", "buf-a", "buf-b"},
		core.H09OnResponseEnd:  {"guard-1", "probe-1", "buf-b", "buf-a"}, // conflicts with H08!
	}
	if _, err := kernel.CompileSnapshot(badConflict, reg, deps); err == nil || !strings.Contains(err.Error(), "H08/H09") {
		t.Fatalf("expected H08/H09 order conflict rejection, got: %v", err)
	}
}

func TestPipelineSelectionAndIdentityBoundary(t *testing.T) {
	srv, _ := provider.NewMockUpstreamServer(nil)
	defer srv.Close()

	rec := &hookRecorder{}
	reg, _ := newProbeRegistry(rec, nil)

	cfg := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	altPipe := cfg.Pipelines[0]
	altPipe.ID = "pipe-alt"
	unauthPipe := cfg.Pipelines[0]
	unauthPipe.ID = "pipe-secret"
	cfg.Pipelines = append(cfg.Pipelines, altPipe, unauthPipe)
	cfg.EntrypointMappings = map[string]string{
		"agent-ep":  "pipe-alt",
		"secret-ep": "pipe-secret",
	}
	cfg.ModelMappings = map[string]string{
		"gpt-mock": "pipe-main",
	}

	eng, _, audit, err := buildTestEngine(cfg, reg, nil)
	if err != nil {
		t.Fatalf("buildTestEngine: %v", err)
	}

	// 1. Auth failure -> 401, ZERO tenant hooks executed, base audit recorded.
	sink := newMemoryResponseSink()
	eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer wrong-key"}}, strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"hi"}]}`), sink)
	if sink.Status() != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", sink.Status())
	}
	if len(rec.Events()) != 0 {
		t.Fatalf("auth failure must NOT execute tenant hooks, got %v", rec.Events())
	}
	if len(audit.SnapshotEvents()) == 0 {
		t.Fatalf("expected base audit event on auth failure")
	}

	// 2. Arbitrary client X-Gateway-Pipeline header rejected (403)
	sink2 := newMemoryResponseSink()
	eng.HandleChatCompletion(context.Background(), http.Header{
		"Authorization":      []string{"Bearer secret-client-key-a"},
		"X-Gateway-Pipeline": []string{"pipe-alt"},
	}, strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"hi"}]}`), sink2)
	if sink2.Status() != http.StatusForbidden {
		t.Fatalf("expected 403 for arbitrary X-Gateway-Pipeline, got %d", sink2.Status())
	}

	// 3. Conflicting entrypoint & trusted model mappings -> 409
	sink3 := newMemoryResponseSink()
	eng.HandleChatCompletion(context.Background(), http.Header{
		"Authorization":        []string{"Bearer secret-client-key-a"},
		"X-Gateway-Entrypoint": []string{"agent-ep"},
		"X-Gateway-Model":      []string{"gpt-mock"},
	}, strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"hi"}]}`), sink3)
	if sink3.Status() != http.StatusConflict {
		t.Fatalf("expected 409 on mapping conflict, got %d", sink3.Status())
	}

	// 4. Unauthorized mapped pipeline -> 403
	sink4 := newMemoryResponseSink()
	eng.HandleChatCompletion(context.Background(), http.Header{
		"Authorization":        []string{"Bearer secret-client-key-a"},
		"X-Gateway-Entrypoint": []string{"secret-ep"},
	}, strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"hi"}]}`), sink4)
	if sink4.Status() != http.StatusForbidden {
		t.Fatalf("expected 403 for unauthorized pipeline, got %d", sink4.Status())
	}

	// 5. Entrypoint override selects pipe-alt, and body-only model does NOT switch pipeline mid-request!
	sink5 := newMemoryResponseSink()
	rctx := eng.HandleChatCompletion(context.Background(), http.Header{
		"Authorization":        []string{"Bearer secret-client-key-a"},
		"X-Gateway-Entrypoint": []string{"agent-ep"},
	}, strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"hi"}]}`), sink5)
	if sink5.Status() != http.StatusOK || rctx.PipelineID() != "pipe-alt" {
		t.Fatalf("expected pipe-alt and 200, got pipeline=%s status=%d", rctx.PipelineID(), sink5.Status())
	}
}

func TestHotReloadSnapshotConsistencyAndNoGoroutineLeak(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()

	enteredSlow := make(chan struct{})
	releaseSlow := make(chan struct{})
	srvV1, _ := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		select {
		case enteredSlow <- struct{}{}:
		default:
		}
		<-releaseSlow
		provider.WriteMockJSONResponse(w, "gpt-mock", "from-v1", core.Usage{TotalTokens: 5})
	})
	defer srvV1.Close()

	srvV2, _ := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		provider.WriteMockJSONResponse(w, "gpt-mock", "from-v2", core.Usage{TotalTokens: 5})
	})
	defer srvV2.Close()

	rec := &hookRecorder{}
	reg, _ := newProbeRegistry(rec, nil)
	cfgV1 := baseGatewayConfig(srvV1.URL+"/v1/chat/completions", "")
	cfgV1.Version = "snap-v1"
	eng, _, _, err := buildTestEngine(cfgV1, reg, nil)
	if err != nil {
		t.Fatalf("buildTestEngine: %v", err)
	}

	// Start in-flight request on snap-v1
	var wg sync.WaitGroup
	wg.Add(1)
	var v1Rctx *kernel.RequestContext
	v1Sink := newMemoryResponseSink()
	go func() {
		defer wg.Done()
		v1Rctx = eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer secret-client-key-a"}}, strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"slow"}]}`), v1Sink)
	}()

	<-enteredSlow

	// Invalid reload must fail and preserve snap-v1!
	badCfg := cfgV1
	badCfg.Version = "bad-v2"
	badCfg.MandatoryComponents = []string{"non_existent_mandatory"}
	if err := eng.Snapshots().Reload(context.Background(), badCfg, time.Second); err == nil {
		t.Fatalf("expected invalid reload config to fail")
	}
	if eng.Snapshots().Current().Version != "snap-v1" {
		t.Fatalf("failed reload altered active snapshot to %s", eng.Snapshots().Current().Version)
	}

	// Valid reload swaps atomically to snap-v2 while slow v1 request is still in flight.
	cfgV2 := baseGatewayConfig(srvV2.URL+"/v1/chat/completions", "")
	cfgV2.Version = "snap-v2"
	if err := eng.Snapshots().Reload(context.Background(), cfgV2, 2*time.Second); err != nil {
		t.Fatalf("valid reload failed: %v", err)
	}

	// New request immediately uses snap-v2.
	v2Sink := newMemoryResponseSink()
	v2Rctx := eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer secret-client-key-a"}}, strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"fast"}]}`), v2Sink)
	if v2Rctx.SnapshotVersion() != "snap-v2" || !strings.Contains(v2Sink.BodyString(), "from-v2") {
		t.Fatalf("expected snap-v2 response, got ver=%s body=%s", v2Rctx.SnapshotVersion(), v2Sink.BodyString())
	}

	// Release slow v1 request -> completes entirely on snap-v1!
	close(releaseSlow)
	wg.Wait()
	if v1Rctx.SnapshotVersion() != "snap-v1" || !strings.Contains(v1Sink.BodyString(), "from-v1") {
		t.Fatalf("in-flight request switched snapshot! got ver=%s body=%s", v1Rctx.SnapshotVersion(), v1Sink.BodyString())
	}

	// Shutdown servers & engine and verify no goroutine leaks.
	srvV1.Close()
	srvV2.Close()
	if err := eng.Close(context.Background()); err != nil {
		t.Fatalf("engine close: %v", err)
	}
	// Allow net/http connection readLoop/writeLoop goroutines a brief moment to exit.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseGoroutines+1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	afterGoroutines := runtime.NumGoroutine()
	if afterGoroutines > baseGoroutines+1 {
		t.Fatalf("potential goroutine leak: before=%d after=%d", baseGoroutines, afterGoroutines)
	}
}

func TestErrorResponseH07NonRecursive(t *testing.T) {
	srv, _ := provider.NewMockUpstreamServer(nil)
	defer srv.Close()

	rec := &hookRecorder{}
	reg, _ := newProbeRegistry(rec, func(r *kernel.Registry) error {
		return r.Register("h07_rejector", func(id string, _ map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
			return &h07RejectorComp{id: id}, nil
		}, core.ComponentDescriptor{Type: "h07_rejector"})
	})
	cfg := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	cfg.Pipelines[0].Components = append(cfg.Pipelines[0].Components, kernel.ComponentInstanceConfig{
		ID: "h07-rej", Type: "h07_rejector",
	})
	eng, _, _, err := buildTestEngine(cfg, reg, nil)
	if err != nil {
		t.Fatalf("buildTestEngine: %v", err)
	}

	sink := newMemoryResponseSink()
	// Trigger H02 block, which enters error response path -> H07 also rejects -> must NOT infinite loop!
	eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer secret-client-key-a"}}, strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"BLOCK_ME"}]}`), sink)
	if sink.Status() != http.StatusForbidden {
		t.Fatalf("expected 403 error output without recursion, got %d body=%s", sink.Status(), sink.BodyString())
	}
	var errJSON map[string]any
	if err := json.Unmarshal([]byte(sink.BodyString()), &errJSON); err != nil {
		t.Fatalf("expected valid JSON error body, got %s", sink.BodyString())
	}
	_ = bytes.Buffer{}
}

type h07RejectorComp struct{ id string }

func (h *h07RejectorComp) Descriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{Type: "h07_rejector", Version: "1.0.0"}
}
func (h *h07RejectorComp) Register(r kernel.Registrar) {
	r.OnResponseHeaders(func(ctx *kernel.StreamContext) kernel.Action {
		return kernel.Reject(core.NewError(core.CodePolicyViolation, core.SourceComponent, "reject in h07", false))
	})
}
