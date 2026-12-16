package components_test

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"llm-gateway/internal/components"
	"llm-gateway/internal/core"
	"llm-gateway/internal/kernel"
	"llm-gateway/internal/provider"
	"llm-gateway/internal/transport"
)

func TestRouterCatalogStrategiesAndFallback(t *testing.T) {
	srvFast, behFast := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		provider.WriteMockJSONResponse(w, "gpt-fast", "from-fast", core.Usage{TotalTokens: 5})
	})
	defer srvFast.Close()

	srvCheap, behCheap := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		provider.WriteMockJSONResponse(w, "gpt-cheap", "from-cheap", core.Usage{TotalTokens: 5})
	})
	defer srvCheap.Close()

	srvFail, behFail := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"message":"down"}}`))
	})
	defer srvFail.Close()

	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit}
	creds := core.NewInMemoryCredentialStore(map[string]string{"k": "sk-test"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	provs := map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}

	buildCfg := func(strategy string, routes map[string]any) kernel.GatewayConfig {
		return kernel.GatewayConfig{
			Version:             "rc-v1",
			MandatoryComponents: []string{components.MandatoryGuardType},
			MaxAttempts:         3,
			Tenants: []kernel.TenantConfig{{
				ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"},
			}},
			APIKeys: []kernel.APIKeyConfig{{
				ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("demo-key"),
			}},
			Pipelines: []kernel.PipelineConfig{{
				ID: "p1",
				Components: []kernel.ComponentInstanceConfig{
					{ID: "guard-1", Type: components.MandatoryGuardType},
					{ID: "rc-1", Type: components.RouterCatalogType, Config: map[string]any{
						"strategy": strategy,
						"routes":   routes,
					}},
					{ID: "rl-1", Type: components.ModelRateLimitType},
				},
			}},
		}
	}

	routes := map[string]any{
		"gpt-smart": []map[string]any{
			{"model": "gpt-fast", "channel": "ch-fast", "provider": "openai", "endpoint_url": srvFast.URL, "credential_ref": "k", "allow_private": true, "priority": 1, "weight": 1, "cost_per_1k_tokens": 0.010},
			{"model": "gpt-cheap", "channel": "ch-cheap", "provider": "openai", "endpoint_url": srvCheap.URL, "credential_ref": "k", "allow_private": true, "priority": 2, "weight": 1, "cost_per_1k_tokens": 0.001},
		},
	}

	// 1. lowest_cost selects ch-cheap
	mgrCost, err := kernel.NewSnapshotManager(buildCfg("lowest_cost", routes), reg, deps)
	if err != nil {
		t.Fatalf("compile lowest_cost: %v", err)
	}
	engCost := kernel.NewEngine(mgrCost, provs, tr, metrics, audit)
	s1 := &testSink{}
	engCost.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer demo-key"}},
		strings.NewReader(`{"model":"gpt-smart","messages":[{"role":"user","content":"hi"}]}`), s1)
	if s1.status != 200 || !strings.Contains(s1.body.String(), "from-cheap") || behCheap.AttemptCount() != 1 {
		t.Fatalf("lowest_cost expected from-cheap, got %d %s", s1.status, s1.body.String())
	}

	// 2. round_robin distributes across ch-fast and ch-cheap
	mgrRR, _ := kernel.NewSnapshotManager(buildCfg("round_robin", routes), reg, deps)
	engRR := kernel.NewEngine(mgrRR, provs, tr, metrics, audit)
	fastBefore, cheapBefore := behFast.AttemptCount(), behCheap.AttemptCount()
	for i := 0; i < 2; i++ {
		s := &testSink{}
		engRR.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer demo-key"}},
			strings.NewReader(`{"model":"gpt-smart","messages":[{"role":"user","content":"hi"}]}`), s)
		if s.status != 200 {
			t.Fatalf("round_robin req %d failed: %d", i, s.status)
		}
	}
	if behFast.AttemptCount() != fastBefore+1 || behCheap.AttemptCount() != cheapBefore+1 {
		t.Fatalf("round_robin did not balance: fast=%d cheap=%d", behFast.AttemptCount()-fastBefore, behCheap.AttemptCount()-cheapBefore)
	}

	// 3. priority fallback skips failing primary and hits healthy secondary
	failRoutes := map[string]any{
		"gpt-smart": []map[string]any{
			{"model": "gpt-fast", "channel": "ch-fail", "provider": "openai", "endpoint_url": srvFail.URL, "credential_ref": "k", "allow_private": true, "priority": 1},
			{"model": "gpt-cheap", "channel": "ch-cheap", "provider": "openai", "endpoint_url": srvCheap.URL, "credential_ref": "k", "allow_private": true, "priority": 2},
		},
	}
	mgrPri, _ := kernel.NewSnapshotManager(buildCfg("priority", failRoutes), reg, deps)
	engPri := kernel.NewEngine(mgrPri, provs, tr, metrics, audit)
	sPri := &testSink{}
	engPri.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer demo-key"}},
		strings.NewReader(`{"model":"gpt-smart","messages":[{"role":"user","content":"hi"}]}`), sPri)
	if sPri.status != 200 || !strings.Contains(sPri.body.String(), "from-cheap") || behFail.AttemptCount() != 1 {
		t.Fatalf("expected priority fallback to ch-cheap, got %d %s", sPri.status, sPri.body.String())
	}
}
