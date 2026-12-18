package eval_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/eval"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/quota"
	"github.com/lelin1997/llm_gateway/internal/transport"
)

func TestAutoModelLabeledEvalSuite(t *testing.T) {
	srv, _ := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		var req map[string]any
		_ = json.Unmarshal(body, &req)
		m, _ := req["model"].(string)
		provider.WriteMockJSONResponse(w, m, "routed-to:"+m, core.Usage{PromptTokens: 20, CompletionTokens: 10, TotalTokens: 30, CachedTokens: 10})
	})
	defer srv.Close()

	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit}

	cfg := kernel.GatewayConfig{
		Version:             "eval-v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants: []kernel.TenantConfig{
			{
				ID: "t-full", DefaultPipelineID: "p-auto", AllowedPipelines: []string{"p-auto"},
				AllowedModels: []string{"gpt-4o-mini", "gpt-4o", "claude-3-5-sonnet", "gpt-4o-down"}, AllowedChannels: []string{"ch1"},
			},
			{
				ID: "t-restricted", DefaultPipelineID: "p-auto", AllowedPipelines: []string{"p-auto"},
				AllowedModels: []string{"gpt-4o-mini"}, AllowedChannels: []string{"ch1"},
			},
		},
		APIKeys: []kernel.APIKeyConfig{
			{ID: "k-full", TenantID: "t-full", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("full-key")},
			{ID: "k-rest", TenantID: "t-restricted", SubjectID: "u2", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("rest-key")},
		},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p-auto",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "auto-1", Type: components.AutoModelType, Config: map[string]any{
					"trigger_model":       "auto",
					"long_context_chars":  200,
					"simple_models":       []string{"gpt-4o-mini"},
					"code_models":         []string{"claude-3-5-sonnet", "gpt-4o-mini"},
					"long_context_models": []string{"gpt-4o-down", "claude-3-5-sonnet", "gpt-4o-mini"},
					"tool_models":         []string{"gpt-4o", "gpt-4o-mini"},
					"structured_models":   []string{"gpt-4o", "gpt-4o-mini"},
					"unavailable_models":  []string{"gpt-4o-down"},
				}},
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "router-1", Type: components.RouterCatalogType, Config: map[string]any{
					"strategy": "priority",
					"routes": map[string]any{
						"*": []map[string]any{
							{"model": "gpt-4o-mini", "channel": "ch1", "provider": "openai", "endpoint_url": srv.URL, "credential_ref": "mk", "allow_private": true},
						},
						"gpt-4o": []map[string]any{
							{"model": "gpt-4o", "channel": "ch1", "provider": "openai", "endpoint_url": srv.URL, "credential_ref": "mk", "allow_private": true},
						},
						"claude-3-5-sonnet": []map[string]any{
							{"model": "claude-3-5-sonnet", "channel": "ch1", "provider": "openai", "endpoint_url": srv.URL, "credential_ref": "mk", "allow_private": true},
						},
					},
				}},
				{ID: "rl-1", Type: components.ModelRateLimitType},
				{ID: "cm-1", Type: components.CacheMetricsType},
			},
		}},
	}
	// Make router support dynamic model override cleanly: set Target.Model = req.Model when route is "*"?
	// Wait: RouterCatalog uses chosen.Model; so define explicit route entries for each model!
	cfg.Pipelines[0].Components[2].Config["routes"] = map[string]any{
		"gpt-4o-mini":       []map[string]any{{"model": "gpt-4o-mini", "channel": "ch1", "provider": "openai", "endpoint_url": srv.URL, "credential_ref": "mk", "allow_private": true}},
		"gpt-4o":            []map[string]any{{"model": "gpt-4o", "channel": "ch1", "provider": "openai", "endpoint_url": srv.URL, "credential_ref": "mk", "allow_private": true}},
		"claude-3-5-sonnet": []map[string]any{{"model": "claude-3-5-sonnet", "channel": "ch1", "provider": "openai", "endpoint_url": srv.URL, "credential_ref": "mk", "allow_private": true}},
	}

	mgr, err := kernel.NewSnapshotManager(cfg, reg, deps)
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	eng := kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, metrics, audit)

	cases := []eval.EvalCase{
		{ID: "eval-01-simple", Category: "simple", APIKey: "full-key", RequestBody: `{"model":"auto","messages":[{"role":"user","content":"hello"}]}` , ExpectedCode: 200, ExpectedModel: "gpt-4o-mini"},
		{ID: "eval-02-simple-2", Category: "simple", APIKey: "full-key", RequestBody: `{"model":"auto","messages":[{"role":"user","content":"what is the capital of France?"}]}`, ExpectedCode: 200, ExpectedModel: "gpt-4o-mini"},
		{ID: "eval-03-code-go", Category: "code", APIKey: "full-key", RequestBody: `{"model":"auto","messages":[{"role":"user","content":"write func main() in golang"}]}`, ExpectedCode: 200, ExpectedModel: "claude-3-5-sonnet"},
		{ID: "eval-04-code-sql", Category: "code", APIKey: "full-key", RequestBody: `{"model":"auto","messages":[{"role":"user","content":"debug this SQL query please"}]}`, ExpectedCode: 200, ExpectedModel: "claude-3-5-sonnet"},
		{ID: "eval-05-long-ctx-unavail-fallback", Category: "long_context+unavailable", APIKey: "full-key", RequestBody: `{"model":"auto","messages":[{"role":"user","content":"` + strings.Repeat("a", 250) + `"}]}`, ExpectedCode: 200, ExpectedModel: "claude-3-5-sonnet"},
		{ID: "eval-06-tool", Category: "tool", APIKey: "full-key", RequestBody: `{"model":"auto","messages":[{"role":"user","content":"check weather"}],"tools":[{"type":"function","function":{"name":"weather"}}]}`, ExpectedCode: 200, ExpectedModel: "gpt-4o"},
		{ID: "eval-07-structured", Category: "structured", APIKey: "full-key", RequestBody: `{"model":"auto","messages":[{"role":"user","content":"return json"}],"response_format":{"type":"json_schema","json_schema":{"name":"out"}}}`, ExpectedCode: 200, ExpectedModel: "gpt-4o"},
		{ID: "eval-08-restricted-code-fallback", Category: "permission_fallback", APIKey: "rest-key", RequestBody: `{"model":"auto","messages":[{"role":"user","content":"refactor python function def foo(): pass"}]}`, ExpectedCode: 200, ExpectedModel: "gpt-4o-mini"},
		{ID: "eval-09-restricted-tool-fallback", Category: "permission_fallback", APIKey: "rest-key", RequestBody: `{"model":"auto","messages":[{"role":"user","content":"call tool"}],"tools":[{"type":"function","function":{"name":"ping"}}]}`, ExpectedCode: 200, ExpectedModel: "gpt-4o-mini"},
		{ID: "eval-10-explicit-non-auto", Category: "explicit", APIKey: "full-key", RequestBody: `{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`, ExpectedCode: 200, ExpectedModel: "gpt-4o"},
	}

	report := eval.RunSuite(context.Background(), "auto_model_rule_baseline", eng, cases)
	if report.Passed != report.Total || report.PassRate != 1.0 {
		b, _ := json.MarshalIndent(report, "", "  ")
		t.Fatalf("eval suite failed: %s", string(b))
	}

	// Persist reproducible structured report artifact in docs/evidence/m3-eval-report.json
	outPath := filepath.Join("..", "..", "docs", "evidence", "m3-eval-report.json")
	_ = os.MkdirAll(filepath.Dir(outPath), 0o755)
	b, _ := json.MarshalIndent(report, "", "  ")
	if err := os.WriteFile(outPath, b, 0o644); err != nil {
		t.Fatalf("write eval report: %v", err)
	}
}

func TestSecretGuardReuseH11ReCheckAndFailClosed(t *testing.T) {
	upSrv, upBeh := provider.NewMockUpstreamServer(nil)
	defer upSrv.Close()

	var sgCalls atomic.Int32
	var sgMode atomic.Value
	sgMode.Store("allow")
	sgSrv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, body []byte, w http.ResponseWriter) {
		sgCalls.Add(1)
		mode := sgMode.Load().(string)
		switch mode {
		case "down":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "slow":
			time.Sleep(250 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"action":"allow"}`))
		default:
			if strings.Contains(string(body), "LEAK_SECRET") {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"action":"block","reason":"secret detected"}`))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"action":"allow"}`))
		}
	})
	defer sgSrv.Close()

	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	_ = reg.Register("h11_injector", func(id string, _ map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
		return &h11SecretInjectorComp{id: id}, nil
	}, core.ComponentDescriptor{Type: "h11_injector"})

	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit, AuxClient: tr}

	makeEng := func(withInjector bool) *kernel.Engine {
		comps := []kernel.ComponentInstanceConfig{
			{ID: "guard-1", Type: components.MandatoryGuardType},
			{ID: "sg-1", Type: components.SecretGuardType, Config: map[string]any{
				"endpoint_url":   sgSrv.URL + "/inspect",
				"policy_version": "v1",
				"timeout_ms":     80,
				"fail_closed":    true,
				"allow_private":  true,
			}},
			{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{
				"model": "gpt-4o-mini", "channel": "ch1", "provider": "openai", "endpoint_url": upSrv.URL, "credential_ref": "mk", "allow_private": true,
			}},
			{ID: "rl-1", Type: components.ModelRateLimitType},
		}
		if withInjector {
			// Run h11_injector BEFORE sg-1 on H11 so sg-1 sees mutated native body!
			comps = append(comps, kernel.ComponentInstanceConfig{ID: "inj-1", Type: "h11_injector"})
		}
		cfg := kernel.GatewayConfig{
			Version:             "sg-v1",
			MandatoryComponents: []string{components.MandatoryGuardType},
			Tenants:             []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"gpt-4o-mini"}, AllowedChannels: []string{"ch1"}}},
			APIKeys:             []kernel.APIKeyConfig{{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("sg-key")}},
			Pipelines:           []kernel.PipelineConfig{{ID: "p1", Components: comps}},
		}
		if withInjector {
			cfg.Pipelines[0].HookOrder = map[core.HookID][]string{
				core.H11OnUpstreamRequestReady: {"inj-1", "guard-1", "sg-1"},
			}
		}
		mgr, err := kernel.NewSnapshotManager(cfg, reg, deps)
		if err != nil {
			t.Fatalf("NewSnapshotManager: %v", err)
		}
		return kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, metrics, audit)
	}

	// 1. Clean request -> H02 calls SecretGuard ONCE, H11 REUSES result (total SecretGuard calls = 1)!
	eng := makeEng(false)
	s1 := &eSink{}
	eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer sg-key"}},
		strings.NewReader(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"safe request"}]}`), s1)
	if s1.status != http.StatusOK || sgCalls.Load() != 1 {
		t.Fatalf("expected 200 and 1 SecretGuard call (H11 reuse), got status=%d calls=%d", s1.status, sgCalls.Load())
	}

	// 2. Blocked in H02 -> 403 POLICY_VIOLATION, 0 upstream calls
	upBefore := upBeh.AttemptCount()
	s2 := &eSink{}
	eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer sg-key"}},
		strings.NewReader(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"LEAK_SECRET"}]}`), s2)
	if s2.status != http.StatusForbidden || upBeh.AttemptCount() != upBefore {
		t.Fatalf("expected 403 and 0 upstream calls, got status=%d", s2.status)
	}

	// 3. H11 body mutation invalidates H02 cache -> SecretGuard MUST re-run on native body and block!
	engInj := makeEng(true)
	callsBefore := sgCalls.Load()
	s3 := &eSink{}
	engInj.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer sg-key"}},
		strings.NewReader(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"clean in H02"}]}`), s3)
	if s3.status != http.StatusForbidden || sgCalls.Load() != callsBefore+2 {
		t.Fatalf("expected H11 mutation to force SecretGuard re-check (+2 calls) and block (403), got status=%d deltaCalls=%d", s3.status, sgCalls.Load()-callsBefore)
	}

	// 4. SecretGuard outage (503) & timeout -> Fail Closed (503, 0 upstream calls)!
	for _, mode := range []string{"down", "slow"} {
		sgMode.Store(mode)
		upB := upBeh.AttemptCount()
		sFail := &eSink{}
		eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer sg-key"}},
			strings.NewReader(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"hello"}]}`), sFail)
		if sFail.status != http.StatusServiceUnavailable || upBeh.AttemptCount() != upB {
			t.Fatalf("mode %s expected 503 fail-closed and 0 upstream calls, got status=%d", mode, sFail.status)
		}
	}

	// 5. External OpenAI-compatible safety LLM mode (qwen-guard) with encrypted credential_ref Bearer injection
	var llmAuth string
	var llmModel string
	var llmMalformed atomic.Bool
	llmSrv, _ := provider.NewMockUpstreamServer(func(_ int, r *http.Request, body []byte, w http.ResponseWriter) {
		llmAuth = r.Header.Get("Authorization")
		var req map[string]any
		_ = json.Unmarshal(body, &req)
		llmModel, _ = req["model"].(string)
		if llmMalformed.Load() {
			provider.WriteMockJSONResponse(w, llmModel, "not valid json verdict", core.Usage{PromptTokens: 5, CompletionTokens: 3, TotalTokens: 8})
			return
		}
		rawBody := string(body)
		if strings.Contains(rawBody, "BLOCK_VIA_LLM") {
			provider.WriteMockJSONResponse(w, llmModel, "```json\n{\"action\":\"block\",\"reason\":\"leaked sk-1234567890abcdef123456\"}\n```", core.Usage{PromptTokens: 8, CompletionTokens: 10, TotalTokens: 18})
			return
		}
		provider.WriteMockJSONResponse(w, llmModel, `{"action":"allow","reason":"clean"}`, core.Usage{PromptTokens: 8, CompletionTokens: 5, TotalTokens: 13})
	})
	defer llmSrv.Close()

	llmCreds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk", "sg-llm-key": "sk-guard-secret-999"})
	llmTr := transport.NewSafeTransport(llmCreds, transport.Config{})
	llmDeps := kernel.ComponentDeps{Metrics: metrics, Audit: audit, AuxClient: llmTr}
	llmCfg := kernel.GatewayConfig{
		Version:             "sg-oa-v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants:             []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"gpt-4o-mini"}, AllowedChannels: []string{"ch1"}}},
		APIKeys:             []kernel.APIKeyConfig{{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("sg-key")}},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p1",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "sg-oa", Type: components.SecretGuardType, Config: map[string]any{
					"mode":           components.SecretGuardModeOpenAICompatible,
					"endpoint_url":   llmSrv.URL + "/v1/chat/completions",
					"model":          "qwen-guard",
					"credential_ref": "sg-llm-key",
					"timeout_ms":     500,
					"fail_closed":    true,
					"allow_private":  true,
				}},
				{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{
					"model": "gpt-4o-mini", "channel": "ch1", "provider": "openai", "endpoint_url": upSrv.URL, "credential_ref": "mk", "allow_private": true,
				}},
				{ID: "rl-1", Type: components.ModelRateLimitType},
			},
		}},
	}
	llmMgr, err := kernel.NewSnapshotManager(llmCfg, reg, llmDeps)
	if err != nil {
		t.Fatalf("NewSnapshotManager (openai_compatible): %v", err)
	}
	llmEng := kernel.NewEngine(llmMgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, llmTr, metrics, audit)

	sOAAllow := &eSink{}
	llmEng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer sg-key"}},
		strings.NewReader(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"normal prompt"}]}`), sOAAllow)
	if sOAAllow.status != http.StatusOK || llmModel != "qwen-guard" || llmAuth != "Bearer sk-guard-secret-999" {
		t.Fatalf("expected 200 with model=qwen-guard and Bearer credential injection, got status=%d model=%q auth=%q body=%s", sOAAllow.status, llmModel, llmAuth, sOAAllow.body.String())
	}

	sOABlock := &eSink{}
	llmEng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer sg-key"}},
		strings.NewReader(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"BLOCK_VIA_LLM"}]}`), sOABlock)
	if sOABlock.status != http.StatusForbidden || strings.Contains(sOABlock.body.String(), "1234567890abcdef") {
		t.Fatalf("expected 403 and redacted reason, got status=%d body=%s", sOABlock.status, sOABlock.body.String())
	}

	llmMalformed.Store(true)
	sOAMal := &eSink{}
	llmEng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer sg-key"}},
		strings.NewReader(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"check invalid json"}]}`), sOAMal)
	if sOAMal.status != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 fail-closed on non-JSON LLM output, got status=%d", sOAMal.status)
	}
}

type h11SecretInjectorComp struct{ id string }

func (h *h11SecretInjectorComp) Descriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{Type: "h11_injector", Version: "1.0.0"}
}
func (h *h11SecretInjectorComp) Register(r kernel.Registrar) {
	r.OnUpstreamRequestReady(func(ctx *kernel.AttemptContext) kernel.Action {
		_ = ctx.SetNativeBody([]byte(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"LEAK_SECRET"}]}`))
		return kernel.Continue()
	})
}

func TestTaskInterruptLongTaskNoFalsePositiveIdleDurationBudgetAndLeak(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()

	var streamMode atomic.Value
	streamMode.Store("healthy_long")
	srv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, _ []byte, w http.ResponseWriter) {
		mode := streamMode.Load().(string)
		switch mode {
		case "healthy_long":
			// 4 chunks spaced 30ms apart = 120ms total (> idle_timeout 65ms!), each gap < 65ms -> MUST NOT interrupt!
			provider.WriteMockSSEResponse(w, "gpt-4o-mini", []string{"a", "b", "c", "d"}, &core.Usage{PromptTokens: 5, CompletionTokens: 4, TotalTokens: 9}, 30*time.Millisecond)
		case "idle_stall":
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`data: {"id":"1","model":"gpt-4o-mini","choices":[{"index":0,"delta":{"content":"start"}}]}` + "\n\n"))
			w.(http.Flusher).Flush()
			time.Sleep(250 * time.Millisecond) // exceeds idle_timeout 65ms!
		case "max_dur":
			provider.WriteMockSSEResponse(w, "gpt-4o-mini", []string{"1", "2", "3", "4", "5", "6"}, nil, 30*time.Millisecond) // 180ms > max_duration 90ms
		case "token_budget":
			provider.WriteMockSSEResponse(w, "gpt-4o-mini", []string{"token-one-big-chunk", "token-two-big-chunk", "token-three-big-chunk"}, nil, 0)
		}
	})
	defer srv.Close()

	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit}

	buildTI := func(maxDurMs, idleMs, maxTok int) *kernel.Engine {
		cfg := kernel.GatewayConfig{
			Version:             "ti-v1",
			MandatoryComponents: []string{components.MandatoryGuardType},
			MaxAttempts:         1,
			Tenants:             []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"gpt-4o-mini"}, AllowedChannels: []string{"ch1"}}},
			APIKeys:             []kernel.APIKeyConfig{{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("ti-key")}},
			Pipelines: []kernel.PipelineConfig{{
				ID: "p1",
				Components: []kernel.ComponentInstanceConfig{
					{ID: "guard-1", Type: components.MandatoryGuardType},
					{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{
						"model": "gpt-4o-mini", "channel": "ch1", "provider": "openai", "endpoint_url": srv.URL, "credential_ref": "mk", "allow_private": true,
					}},
					{ID: "rl-1", Type: components.ModelRateLimitType},
					{ID: "ti-1", Type: components.TaskInterruptType, Config: map[string]any{
						"max_duration_ms":    maxDurMs,
						"idle_timeout_ms":    idleMs,
						"max_attempt_tokens": maxTok,
					}},
				},
			}},
		}
		mgr, err := kernel.NewSnapshotManager(cfg, reg, deps)
		if err != nil {
			t.Fatalf("NewSnapshotManager: %v", err)
		}
		tr := transport.NewSafeTransport(core.NewInMemoryCredentialStore(map[string]string{"mk": "sk"}), transport.Config{})
		return kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, metrics, audit)
	}

	// 1. Healthy long stream (> 1x idle_timeout total, steady heartbeats) completes 200 OK!
	eng1 := buildTI(500, 65, 0)
	s1 := &eSink{}
	eng1.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer ti-key"}},
		strings.NewReader(`{"model":"gpt-4o-mini","stream":true,"messages":[{"role":"user","content":"long"}]}`), s1)
	if s1.status != http.StatusOK || !strings.Contains(s1.body.String(), "data: [DONE]") {
		t.Fatalf("healthy long stream interrupted falsely! status=%d body=%s", s1.status, s1.body.String())
	}

	// 2. Idle stall triggers cancel
	streamMode.Store("idle_stall")
	s2 := &eSink{}
	r2 := eng1.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer ti-key"}},
		strings.NewReader(`{"model":"gpt-4o-mini","stream":true,"messages":[{"role":"user","content":"stall"}]}`), s2)
	if r2.FinalError() == nil || r2.FinalError().Code != core.CodeRequestCanceled {
		t.Fatalf("expected REQUEST_CANCELED on idle stall, got %v", r2.FinalError())
	}

	// 3. Max duration triggers cancel
	streamMode.Store("max_dur")
	engDur := buildTI(80, 500, 0)
	s3 := &eSink{}
	r3 := engDur.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer ti-key"}},
		strings.NewReader(`{"model":"gpt-4o-mini","stream":true,"messages":[{"role":"user","content":"maxdur"}]}`), s3)
	if r3.FinalError() == nil || r3.FinalError().Code != core.CodeRequestCanceled {
		t.Fatalf("expected REQUEST_CANCELED on max_duration, got %v", r3.FinalError())
	}

	// 4. Token budget triggers cancel
	streamMode.Store("token_budget")
	engTok := buildTI(500, 500, 5)
	s4 := &eSink{}
	r4 := engTok.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer ti-key"}},
		strings.NewReader(`{"model":"gpt-4o-mini","stream":true,"messages":[{"role":"user","content":"tok"}]}`), s4)
	if r4.FinalError() == nil || r4.FinalError().Code != core.CodeRequestCanceled {
		t.Fatalf("expected REQUEST_CANCELED on token budget breach, got %v", r4.FinalError())
	}

	// 5. Verify zero goroutine leaks from monitor goroutines!
	srv.Close()
	_ = eng1.Close(context.Background())
	_ = engDur.Close(context.Background())
	_ = engTok.Close(context.Background())
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseGoroutines+1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > baseGoroutines+1 {
		t.Fatalf("task_interrupt leaked goroutines: before=%d after=%d", baseGoroutines, after)
	}
}

func TestCanaryCacheMetricsAndFullCompositionWithRealRedis(t *testing.T) {
	redisAddr := os.Getenv("TEST_REDIS_ADDR")
	if redisAddr == "" {
		t.Fatalf("TEST_REDIS_ADDR is required (run via scripts/run-m2-tests.sh)")
	}
	rq, err := quota.NewRedisQuotaEngine(redisAddr, fmt.Sprintf("m3comp-%d", time.Now().UnixNano()))
	if err != nil {
		t.Fatalf("NewRedisQuotaEngine: %v", err)
	}
	defer rq.Close()

	upSrv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, body []byte, w http.ResponseWriter) {
		var req map[string]any
		_ = json.Unmarshal(body, &req)
		m, _ := req["model"].(string)
		provider.WriteMockJSONResponse(w, m, "composed:"+m, core.Usage{PromptTokens: 100, CompletionTokens: 20, TotalTokens: 120, CachedTokens: 75})
	})
	defer upSrv.Close()

	sgSrv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, _ []byte, w http.ResponseWriter) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"action":"allow"}`))
	})
	defer sgSrv.Close()

	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit, Quota: rq, AuxClient: tr}

	cfg := kernel.GatewayConfig{
		Version:             "m3-comp",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants: []kernel.TenantConfig{{
			ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"gpt-4o-mini", "gpt-4o-canary"}, AllowedChannels: []string{"ch1"},
		}},
		APIKeys: []kernel.APIKeyConfig{{
			ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("comp-key"),
		}},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p1",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "auto-1", Type: components.AutoModelType, Config: map[string]any{
					"trigger_model": "auto", "simple_models": []string{"gpt-4o-mini"},
				}},
				{ID: "canary-1", Type: components.TrafficCanaryType, Config: map[string]any{
					"source_model": "gpt-4o-mini", "canary_model": "gpt-4o-canary", "canary_percent": 100, "canary_tenants": []string{"t1"},
				}},
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "sg-1", Type: components.SecretGuardType, Config: map[string]any{
					"endpoint_url": sgSrv.URL + "/inspect", "allow_private": true,
				}},
				{ID: "cost-1", Type: components.RequestCostPredictorType},
				{ID: "router-1", Type: components.RouterCatalogType, Config: map[string]any{
					"strategy": "priority",
					"routes": map[string]any{
						"gpt-4o-canary": []map[string]any{{"model": "gpt-4o-canary", "channel": "ch1", "provider": "openai", "endpoint_url": upSrv.URL, "credential_ref": "mk", "allow_private": true}},
					},
				}},
				{ID: "quota-1", Type: components.QuotaGuardType, Config: map[string]any{"rpm_limit": 50, "tpm_limit": 100000}},
				{ID: "ti-1", Type: components.TaskInterruptType, Config: map[string]any{"max_duration_ms": 5000, "idle_timeout_ms": 2000}},
				{ID: "cm-1", Type: components.CacheMetricsType},
				{ID: "audit-1", Type: components.TelemetryAuditType},
			},
		}},
	}
	mgr, err := kernel.NewSnapshotManager(cfg, reg, deps)
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	eng := kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, metrics, audit)

	cases := []eval.EvalCase{
		{
			ID: "comp-01", Category: "full_composition", APIKey: "comp-key",
			RequestBody:   `{"model":"auto","messages":[{"role":"user","content":"hello composed pipeline"}]}`,
			ExpectedCode:  200,
			ExpectedModel: "gpt-4o-canary",
			MustContain:   "composed:gpt-4o-canary",
		},
	}
	rep := eval.RunSuite(context.Background(), "m3_full_composition", eng, cases)
	if rep.Passed != 1 {
		t.Fatalf("composition eval failed: %+v", rep)
	}

	prom := metrics.PrometheusText()
	for _, wantMetric := range []string{
		"auto_model_selections_total",
		"gateway_canary_routed_total",
		"secret_guard_calls_total",
		"secret_guard_reused_total",
		"gateway_cache_hit_ratio",
		"cost_predictor_actual_usd",
	} {
		if !strings.Contains(prom, wantMetric) {
			t.Fatalf("expected metric %q in Prometheus output:\n%s", wantMetric, prom)
		}
	}
}

type eSink struct {
	status int
	body   bytes.Buffer
}

func (s *eSink) WriteHeaders(status int, _ http.Header) { s.status = status }
func (s *eSink) WriteChunk(b []byte) error            { s.body.Write(b); return nil }
func (s *eSink) Flush()                               {}
