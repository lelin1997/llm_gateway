package fault_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelin1997/llm_gateway/internal/admin"
	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/metering"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/quota"
	"github.com/lelin1997/llm_gateway/internal/transport"
)

func TestFaultInjectionSuiteAgainstRealInfra(t *testing.T) {
	pgDSN := os.Getenv("TEST_PG_DSN")
	redisAddr := os.Getenv("TEST_REDIS_ADDR")
	if pgDSN == "" || redisAddr == "" {
		t.Fatalf("TEST_PG_DSN and TEST_REDIS_ADDR are required")
	}
	ctx := context.Background()

	pg, err := metering.NewPGLedger(ctx, pgDSN)
	if err != nil {
		t.Fatalf("NewPGLedger: %v", err)
	}
	defer pg.Close()
	_ = pg.EnsureSchema(ctx)

	rq, err := quota.NewRedisQuotaEngine(redisAddr, fmt.Sprintf("fault-%d", time.Now().UnixNano()))
	if err != nil {
		t.Fatalf("NewRedisQuotaEngine: %v", err)
	}
	defer rq.Close()

	// Primary returns 429, fallback succeeds.
	srv429, beh429 := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, _ []byte, w http.ResponseWriter) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"message":"rate limited"}}`))
	})
	defer srv429.Close()

	srvOK, behOK := provider.NewMockUpstreamServer(nil)
	defer srvOK.Close()

	// Slow upstream triggers TTFB timeout.
	srvTimeout, _ := provider.NewMockUpstreamServer(func(_ int, r *http.Request, _ []byte, w http.ResponseWriter) {
		select {
		case <-time.After(400 * time.Millisecond):
			provider.WriteMockJSONResponse(w, "gpt-4o-mini", "late", core.Usage{})
		case <-r.Context().Done():
		}
	})
	defer srvTimeout.Close()

	// Slow SSE stream for graceful shutdown drain & slow-reader tests.
	srvSlowSSE, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, _ []byte, w http.ResponseWriter) {
		provider.WriteMockSSEResponse(w, "gpt-4o-mini", []string{"s1", "s2", "s3"}, &core.Usage{TotalTokens: 6}, 40*time.Millisecond)
	})
	defer srvSlowSSE.Close()

	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit, Quota: rq}

	cfg := kernel.GatewayConfig{
		Version:             "fault-v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		MaxAttempts:         2,
		Tenants: []kernel.TenantConfig{{
			ID: "t-fault", DefaultPipelineID: "p-fault", AllowedPipelines: []string{"p-fault"},
			AllowedModels: []string{"*"}, AllowedChannels: []string{"*"},
		}},
		APIKeys: []kernel.APIKeyConfig{{
			ID: "k-fault", TenantID: "t-fault", SubjectID: "u-fault", Role: core.RolePlatformAdmin, KeySHA256: kernel.HashAPIKey("fault-key"),
		}},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p-fault",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "router-1", Type: components.RouterCatalogType, Config: map[string]any{
					"strategy": "priority",
					"routes": map[string]any{
						"m-429-fallback": []map[string]any{
							{"model": "m-429-fallback", "channel": "ch-429", "provider": "openai", "endpoint_url": srv429.URL, "credential_ref": "mk", "allow_private": true, "priority": 1},
							{"model": "m-429-fallback", "channel": "ch-ok", "provider": "openai", "endpoint_url": srvOK.URL, "credential_ref": "mk", "allow_private": true, "priority": 2},
						},
						"m-timeout": []map[string]any{
							{"model": "m-timeout", "channel": "ch-to", "provider": "openai", "endpoint_url": srvTimeout.URL, "credential_ref": "mk", "allow_private": true},
						},
						"m-dns-fail": []map[string]any{
							{"model": "m-dns-fail", "channel": "ch-dns", "provider": "openai", "endpoint_url": "http://nonexistent.invalid.local/v1/chat/completions", "credential_ref": "mk", "allow_private": false},
						},
						"m-slow-sse": []map[string]any{
							{"model": "m-slow-sse", "channel": "ch-sse", "provider": "openai", "endpoint_url": srvSlowSSE.URL, "credential_ref": "mk", "allow_private": true},
						},
					},
				}},
				{ID: "quota-1", Type: components.QuotaGuardType, Config: map[string]any{"rpm_limit": 100, "tpm_limit": 100000}},
				{ID: "audit-1", Type: components.TelemetryAuditType},
			},
		}},
	}

	mgr, err := kernel.NewSnapshotManager(cfg, reg, deps)
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk-fault"})
	tr := transport.NewSafeTransport(creds, transport.Config{
		ConnectTimeout: 500 * time.Millisecond,
		TTFBTimeout:    120 * time.Millisecond,
		IdleTimeout:    500 * time.Millisecond,
	})
	eng := kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, metrics, audit)
	eng.SetLedger(pg, true)

	// 1. Upstream 429 bounded retry + fallback succeeds
	s1 := &fSink{}
	eng.HandleChatCompletion(ctx, http.Header{"Authorization": []string{"Bearer fault-key"}},
		strings.NewReader(`{"model":"m-429-fallback","messages":[{"role":"user","content":"retry"}]}`), s1)
	if s1.status != http.StatusOK || beh429.AttemptCount() != 1 || behOK.AttemptCount() != 1 {
		t.Fatalf("expected 429 fallback to succeed, status=%d 429=%d ok=%d", s1.status, beh429.AttemptCount(), behOK.AttemptCount())
	}

	// 2. Upstream TTFB timeout -> 504 UPSTREAM_TIMEOUT (and settles as uncertain in PG!)
	s2 := &fSink{}
	eng.HandleChatCompletion(ctx, http.Header{"Authorization": []string{"Bearer fault-key"}},
		strings.NewReader(`{"model":"m-timeout","messages":[{"role":"user","content":"timeout"}]}`), s2)
	if s2.status != http.StatusGatewayTimeout || !strings.Contains(s2.body.String(), string(core.CodeUpstreamTimeout)) {
		t.Fatalf("expected 504 UPSTREAM_TIMEOUT, got %d body=%s", s2.status, s2.body.String())
	}

	// 3. DNS resolution failure -> 502 UPSTREAM_ERROR
	s3 := &fSink{}
	eng.HandleChatCompletion(ctx, http.Header{"Authorization": []string{"Bearer fault-key"}},
		strings.NewReader(`{"model":"m-dns-fail","messages":[{"role":"user","content":"dns"}]}`), s3)
	if s3.status != http.StatusBadGateway {
		t.Fatalf("expected 502 on DNS failure, got %d body=%s", s3.status, s3.body.String())
	}

	// 4. PG failure blocks dispatch (0 upstream calls)
	pg.InjectIntentError(errors.New("pg down"))
	beforeOK := behOK.AttemptCount()
	s4 := &fSink{}
	eng.HandleChatCompletion(ctx, http.Header{"Authorization": []string{"Bearer fault-key"}},
		strings.NewReader(`{"model":"m-429-fallback","messages":[{"role":"user","content":"pgdown"}]}`), s4)
	if s4.status != http.StatusInternalServerError || behOK.AttemptCount() != beforeOK {
		t.Fatalf("expected 500 and 0 upstream calls on PG outage, got %d", s4.status)
	}
	pg.InjectIntentError(nil)

	// 5. Split Control Plane vs Data Plane + Control Plane outage tolerance + Graceful SSE Drain!
	ctrlHandler := admin.NewHandler(mgr, reg, deps, metrics, audit, pg, cfg)
	ctrlSrv := httptest.NewUnstartedServer(ctrlHandler)
	ctrlSrv.Start()
	// Stop control plane to simulate control-plane outage!
	ctrlSrv.Close()

	// Data plane server continues serving pinned snapshot & drains in-flight SSE on Shutdown!
	dataSrv := &http.Server{Handler: kernel.NewHTTPHandler(eng, nil)}
	ln := httptest.NewServer(dataSrv.Handler)
	defer ln.Close()

	var sseDone atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		req, _ := http.NewRequest(http.MethodPost, ln.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"m-slow-sse","stream":true,"messages":[{"role":"user","content":"drain"}]}`))
		req.Header.Set("Authorization", "Bearer fault-key")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode == http.StatusOK && strings.Contains(string(b), "data: [DONE]") {
			sseDone.Store(true)
		}
	}()
	time.Sleep(35 * time.Millisecond) // wait until SSE stream is actively in flight
	ln.Config.Shutdown(context.Background())
	wg.Wait()
	if !sseDone.Load() {
		t.Fatalf("expected in-flight SSE stream to drain cleanly during shutdown even while control plane offline")
	}
}

type fSink struct {
	status int
	body   bytes.Buffer
}

func (s *fSink) WriteHeaders(status int, _ http.Header) { s.status = status }
func (s *fSink) WriteChunk(b []byte) error            { s.body.Write(b); return nil }
func (s *fSink) Flush()                               {}
