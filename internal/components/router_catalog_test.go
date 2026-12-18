package components_test

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/transport"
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

func TestGlobalModelCatalogSharedAndPipelineScoped(t *testing.T) {
	sharedSrv, _ := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		provider.WriteMockJSONResponse(w, "gpt-shared", "from-shared", core.Usage{TotalTokens: 5})
	})
	defer sharedSrv.Close()
	vipSrv, _ := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		provider.WriteMockJSONResponse(w, "gpt-vip-only", "from-vip-only", core.Usage{TotalTokens: 5})
	})
	defer vipSrv.Close()

	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	provs := map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit, AuxClient: tr}

	makePipe := func(id string) kernel.PipelineConfig {
		return kernel.PipelineConfig{
			ID: id,
			Components: []kernel.ComponentInstanceConfig{
				{ID: id + "-guard", Type: components.MandatoryGuardType},
				{ID: id + "-router", Type: components.RouterCatalogType, Config: map[string]any{"strategy": "priority", "cooldown_seconds": 10}},
				{ID: id + "-rl", Type: components.ModelRateLimitType},
			},
		}
	}

	cfg := kernel.GatewayConfig{
		Version:             "cat-v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		DefaultPipelineID:   "p-default",
		ModelCatalog: []core.ModelCatalogEntry{
			{
				LogicalModel: "gpt-shared", Model: "gpt-shared", Channel: "ch-shared", Provider: "openai",
				EndpointURL: sharedSrv.URL, CredentialRef: "mk", AllowPrivate: true, Priority: 1, Weight: 10,
			},
			{
				LogicalModel: "gpt-vip-only", Model: "gpt-vip-only", Channel: "ch-vip", Provider: "openai",
				EndpointURL: vipSrv.URL, CredentialRef: "mk", AllowPrivate: true, Priority: 1, Weight: 10,
				Pipelines: []string{"p-vip"},
			},
		},
		Tenants: []kernel.TenantConfig{
			{ID: "t1", DefaultPipelineID: "p-default", AllowedPipelines: []string{"p-default", "p-vip"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}},
		},
		APIKeys: []kernel.APIKeyConfig{
			{ID: "k-def", TenantID: "t1", SubjectID: "u-def", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k-def")},
			{ID: "k-vip", TenantID: "t1", SubjectID: "u-vip", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k-vip"), DefaultPipelineID: "p-vip"},
		},
		Pipelines: []kernel.PipelineConfig{
			makePipe("p-default"),
			makePipe("p-vip"),
		},
	}

	mgr, err := kernel.NewSnapshotManager(cfg, reg, deps)
	if err != nil {
		t.Fatalf("NewSnapshotManager with global model_catalog failed: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()
	eng := kernel.NewEngine(mgr, provs, tr, metrics, audit)

	callModel := func(key, model string) (int, string) {
		s := &testSink{}
		eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer " + key}},
			strings.NewReader(`{"model":"`+model+`","messages":[{"role":"user","content":"hi"}]}`), s)
		return s.status, s.body.String()
	}

	// Both p-default and p-vip share gpt-shared without duplicating inline routes!
	if code, body := callModel("k-def", "gpt-shared"); code != 200 || !strings.Contains(body, "from-shared") {
		t.Fatalf("p-default should route gpt-shared, got %d %s", code, body)
	}
	if code, body := callModel("k-vip", "gpt-shared"); code != 200 || !strings.Contains(body, "from-shared") {
		t.Fatalf("p-vip should also route gpt-shared, got %d %s", code, body)
	}
	// gpt-vip-only is scoped only to p-vip!
	if code, body := callModel("k-vip", "gpt-vip-only"); code != 200 || !strings.Contains(body, "from-vip-only") {
		t.Fatalf("p-vip should route gpt-vip-only, got %d %s", code, body)
	}
	if code, _ := callModel("k-def", "gpt-vip-only"); code == 200 {
		t.Fatalf("p-default MUST NOT route p-vip-only model, got 200")
	}

	// Unknown pipeline in model_catalog MUST fail CompileSnapshot!
	badCfg := cfg
	badCfg.ModelCatalog = []core.ModelCatalogEntry{{
		LogicalModel: "bad", Model: "bad", Channel: "c1", Provider: "openai",
		EndpointURL: sharedSrv.URL, Pipelines: []string{"no-such-pipeline"},
	}}
	if _, err := kernel.CompileSnapshot(badCfg, reg, deps); err == nil {
		t.Fatalf("expected unknown pipeline reference in model_catalog to fail")
	}
}
