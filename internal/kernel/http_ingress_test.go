package kernel_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/transport"
)

func TestDebugEndpointsDisabledByDefaultAndToggleable(t *testing.T) {
	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit}

	cfg := kernel.GatewayConfig{
		Version:             "v-debug-test",
		PolicyVersion:       "p1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants:             []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}}},
		APIKeys:             []kernel.APIKeyConfig{{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("s1")}},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p1",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{
					"model": "gpt-4o", "channel": "c1", "provider": "openai", "endpoint_url": "https://api.example.com",
				}},
			},
		}},
	}
	mgr, err := kernel.NewSnapshotManager(cfg, reg, deps)
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	eng := kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, transport.NewSafeTransport(nil, transport.Config{}), metrics, audit)
	reloadCalled := false
	h := kernel.NewHTTPHandler(eng, func() error {
		reloadCalled = true
		return nil
	})

	// Disabled by default -> 404
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/_debug/chains"},
		{http.MethodPost, "/_debug/reload"},
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s %s expected 404 by default, got %d", tc.method, tc.path, rec.Code)
		}
	}
	if reloadCalled {
		t.Fatalf("reloadFunc must not be invoked while debug endpoints are disabled")
	}

	// Enabled explicitly -> 200 with valid JSON
	h.SetDebugEndpointsEnabled(true)

	recChains := httptest.NewRecorder()
	h.ServeHTTP(recChains, httptest.NewRequest(http.MethodGet, "/_debug/chains", nil))
	if recChains.Code != http.StatusOK {
		t.Fatalf("GET /_debug/chains expected 200 when enabled, got %d", recChains.Code)
	}
	var chainsBody map[string]any
	if err := json.Unmarshal(recChains.Body.Bytes(), &chainsBody); err != nil || chainsBody["version"] != "v-debug-test" {
		t.Fatalf("unexpected /_debug/chains JSON: %s (%v)", recChains.Body.String(), err)
	}

	recReload := httptest.NewRecorder()
	h.ServeHTTP(recReload, httptest.NewRequest(http.MethodPost, "/_debug/reload", nil))
	if recReload.Code != http.StatusOK || !reloadCalled {
		t.Fatalf("POST /_debug/reload expected 200 and reloadCalled=true, got code=%d called=%v", recReload.Code, reloadCalled)
	}
	var reloadBody map[string]any
	if err := json.Unmarshal(recReload.Body.Bytes(), &reloadBody); err != nil || reloadBody["status"] != "reloaded" {
		t.Fatalf("unexpected /_debug/reload JSON: %s (%v)", recReload.Body.String(), err)
	}
}
