package components_test

import (
	"bytes"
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

func TestRequestCostPredictorAcceptance(t *testing.T) {
	srv, _ := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		provider.WriteMockJSONResponse(w, "gpt-mock", "cost tracked", core.Usage{
			PromptTokens: 100, CompletionTokens: 50, TotalTokens: 150,
		})
	})
	defer srv.Close()

	reg := kernel.NewRegistry()
	if err := components.RegisterAll(reg); err != nil {
		t.Fatalf("RegisterAll: %v", err)
	}
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit}

	// 1. Invalid schema config (negative price / unknown field) MUST be rejected.
	badCfg := costTestConfig(srv.URL+"/v1/chat/completions", map[string]any{
		"price_per_1k_input_tokens": -0.5,
	})
	if _, err := kernel.CompileSnapshot(badCfg, reg, deps); err == nil {
		t.Fatalf("expected negative price to fail schema validation")
	}
	unknownCfg := costTestConfig(srv.URL+"/v1/chat/completions", map[string]any{
		"unknown_flag": true,
	})
	if _, err := kernel.CompileSnapshot(unknownCfg, reg, deps); err == nil {
		t.Fatalf("expected unknown field to fail schema validation")
	}

	// 2. Valid config applies defaults & appears accurately in Snapshot.DescribeChains().
	validCfg := costTestConfig(srv.URL+"/v1/chat/completions", map[string]any{
		"max_estimated_cost_usd": 0.01,
	})
	mgr, err := kernel.NewSnapshotManager(validCfg, reg, deps)
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	chains := mgr.Current().DescribeChains()
	foundComp := false
	for _, c := range chains[0].Components {
		if c.ID == "cost-1" {
			foundComp = true
			if len(c.MountedHooks) != 4 {
				t.Fatalf("expected 4 mounted hooks for RequestCostPredictor, got %v", c.MountedHooks)
			}
			if c.Config["default_output_tokens"] != 256 {
				t.Fatalf("expected default_output_tokens=256 applied, got %v", c.Config["default_output_tokens"])
			}
		}
	}
	if !foundComp {
		t.Fatalf("cost-1 missing from DescribeChains")
	}

	creds := core.NewInMemoryCredentialStore(map[string]string{"mock-key": "sk-mock"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	eng := kernel.NewEngine(mgr, map[string]provider.Provider{"mock-openai": provider.NewMockProvider("mock-openai", nil)}, tr, metrics, audit)

	// 3. Normal request runs H02->H03->H06->H10 and emits cost metrics.
	sink := &testSink{}
	eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer demo-key"}},
		strings.NewReader(`{"model":"gpt-mock","max_tokens":100,"messages":[{"role":"user","content":"hello cost"}]}`), sink)
	if sink.status != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", sink.status, sink.body.String())
	}

	hist := metrics.SnapshotHistograms()
	var sawEst, sawAct bool
	for _, s := range hist {
		if s.Name == "cost_predictor_estimated_usd" {
			sawEst = true
		}
		if s.Name == "cost_predictor_actual_usd" && s.Value > 0 {
			sawAct = true
		}
	}
	if !sawEst || !sawAct {
		t.Fatalf("expected both estimated and actual cost metrics, got %+v", hist)
	}

	// 4. Over-budget request rejected in H02 with 429 QUOTA_EXCEEDED.
	sinkOver := &testSink{}
	eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer demo-key"}},
		strings.NewReader(`{"model":"gpt-mock","max_tokens":50000,"messages":[{"role":"user","content":"too expensive"}]}`), sinkOver)
	if sinkOver.status != http.StatusTooManyRequests || !strings.Contains(sinkOver.body.String(), string(core.CodeQuotaExceeded)) {
		t.Fatalf("expected 429 QUOTA_EXCEEDED, got status=%d body=%s", sinkOver.status, sinkOver.body.String())
	}
}

func costTestConfig(endpoint string, costCfg map[string]any) kernel.GatewayConfig {
	return kernel.GatewayConfig{
		Version:             "cost-v1",
		PolicyVersion:       "v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants: []kernel.TenantConfig{{
			ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"gpt-mock"}, AllowedChannels: []string{"primary"},
		}},
		APIKeys: []kernel.APIKeyConfig{{
			ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("demo-key"),
		}},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p1",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "cost-1", Type: components.RequestCostPredictorType, Config: costCfg},
				{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{
					"model": "gpt-mock", "channel": "primary", "provider": "mock-openai", "endpoint_url": endpoint, "credential_ref": "mock-key", "allow_private": true,
				}},
				{ID: "rl-1", Type: components.ModelRateLimitType},
			},
		}},
	}
}

type testSink struct {
	status int
	body   bytes.Buffer
}

func (s *testSink) WriteHeaders(status int, _ http.Header) { s.status = status }
func (s *testSink) WriteChunk(b []byte) error            { s.body.Write(b); return nil }
func (s *testSink) Flush()                               {}
