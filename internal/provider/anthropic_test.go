package provider_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/transport"
)

func TestAnthropicProviderEndToEndWithEngine(t *testing.T) {
	// Mock an Anthropic Messages API server on 127.0.0.1 verifying x-api-key header, native request format,
	// JSON response (text + thinking + tool_use + cache_read_input_tokens), and native SSE event stream!
	var capturedAPIKey string
	var capturedBody map[string]any
	srv, beh := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		capturedAPIKey = r.Header.Get("x-api-key")
		_ = json.Unmarshal(body, &capturedBody)

		if attempt == 1 && strings.Contains(string(body), "trigger_529") {
			w.WriteHeader(529)
			_, _ = w.Write([]byte(`{"error":{"type":"overloaded_error","message":"overloaded"}}`))
			return
		}

		if stream, _ := capturedBody["stream"].(bool); stream {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			frames := []string{
				"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"model\":\"claude-3-5-sonnet\",\"usage\":{\"input_tokens\":20,\"cache_read_input_tokens\":10}}}\n\n",
				"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"get_weather\"}}\n\n",
				"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"city\\\":\\\"NYC\\\"}\"}}\n\n",
				"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hello Anthropic\"}}\n\n",
				"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":8}}\n\n",
				"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
			}
			for _, f := range frames {
				_, _ = w.Write([]byte(f))
			}
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{
			"id": "msg_json_1",
			"model": "claude-3-5-sonnet",
			"content": [
				{"type": "thinking", "thinking": "step by step"},
				{"type": "text", "text": "Final answer"},
				{"type": "tool_use", "id": "toolu_99", "name": "lookup", "input": {"k": "v"}}
			],
			"stop_reason": "tool_use",
			"usage": {"input_tokens": 30, "output_tokens": 12, "cache_read_input_tokens": 15}
		}`))
	})
	defer srv.Close()

	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit}

	cfg := kernel.GatewayConfig{
		Version:             "ant-v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		MaxAttempts:         2,
		Tenants: []kernel.TenantConfig{{
			ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"claude-3-5-sonnet"}, AllowedChannels: []string{"ant-ch"},
		}},
		APIKeys: []kernel.APIKeyConfig{{
			ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("demo-key"),
		}},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p1",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "router-1", Type: components.RouterCatalogType, Config: map[string]any{
					"strategy": "priority",
					"routes": map[string]any{
						"claude-3-5-sonnet": []map[string]any{
							{
								"model":          "claude-3-5-sonnet",
								"channel":        "ant-ch",
								"provider":       "anthropic",
								"endpoint_url":   srv.URL + "/v1/messages",
								"credential_ref": "ant-key",
								"allow_private":  true,
							},
						},
					},
				}},
				{ID: "rl-1", Type: components.ModelRateLimitType},
			},
		}},
	}

	mgr, err := kernel.NewSnapshotManager(cfg, reg, deps)
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	creds := core.NewInMemoryCredentialStore(map[string]string{"ant-key": "sk-ant-secret-key"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	eng := kernel.NewEngine(mgr, map[string]provider.Provider{
		"anthropic": provider.NewAnthropicProvider("anthropic", nil),
	}, tr, metrics, audit)

	// 1. Non-streaming JSON with system message, tools, reasoning, cached_tokens, and 529 retry
	sink := &antSink{}
	reqBody := `{
		"model": "claude-3-5-sonnet",
		"messages": [
			{"role": "system", "content": "Be concise."},
			{"role": "user", "content": "trigger_529 please"}
		],
		"tools": [{"type": "function", "function": {"name": "lookup", "description": "lookup", "parameters": {"type": "object"}}}]
	}`
	eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer demo-key"}}, strings.NewReader(reqBody), sink)
	if sink.status != http.StatusOK {
		t.Fatalf("expected 200 after 529 retry, got %d body=%s", sink.status, sink.body.String())
	}
	if beh.AttemptCount() != 2 {
		t.Fatalf("expected 2 attempts (529 then 200), got %d", beh.AttemptCount())
	}
	if capturedAPIKey != "sk-ant-secret-key" {
		t.Fatalf("expected x-api-key header injected by transport, got %q", capturedAPIKey)
	}
	if capturedBody["system"] != "Be concise." {
		t.Fatalf("expected top-level system field in Anthropic payload, got %+v", capturedBody)
	}
	if !strings.Contains(sink.body.String(), "Final answer") || !strings.Contains(sink.body.String(), "toolu_99") || !strings.Contains(sink.body.String(), `"cached_tokens":15`) {
		t.Fatalf("unexpected translated JSON response: %s", sink.body.String())
	}

	// 2. Native Anthropic SSE stream
	sinkSSE := &antSink{}
	sseReq := `{"model":"claude-3-5-sonnet","stream":true,"messages":[{"role":"user","content":"stream"}]}`
	rctx := eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer demo-key"}}, strings.NewReader(sseReq), sinkSSE)
	if sinkSSE.status != http.StatusOK {
		t.Fatalf("expected 200 SSE, got %d body=%s", sinkSSE.status, sinkSSE.body.String())
	}
	sseOut := sinkSSE.body.String()
	if !strings.Contains(sseOut, "toolu_1") || !strings.Contains(sseOut, "Hello Anthropic") || !strings.Contains(sseOut, "data: [DONE]") {
		t.Fatalf("unexpected SSE output: %s", sseOut)
	}
	if rctx.Usage().CachedTokens != 10 || rctx.Usage().TotalTokens != 28 {
		t.Fatalf("expected cached_tokens=10 total=28, got %+v", rctx.Usage())
	}

	// 3. Unsupported response_format json_schema explicitly rejected
	sinkCap := &antSink{}
	capReq := `{"model":"claude-3-5-sonnet","messages":[{"role":"user","content":"json"}],"response_format":{"type":"json_schema"}}`
	eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer demo-key"}}, strings.NewReader(capReq), sinkCap)
	if sinkCap.status != http.StatusBadRequest || !strings.Contains(sinkCap.body.String(), string(core.CodeUnsupportedCap)) {
		t.Fatalf("expected 400 UNSUPPORTED_CAPABILITY, got %d body=%s", sinkCap.status, sinkCap.body.String())
	}
}

type antSink struct {
	status int
	body   bytes.Buffer
}

func (s *antSink) WriteHeaders(status int, _ http.Header) { s.status = status }
func (s *antSink) WriteChunk(b []byte) error            { s.body.Write(b); return nil }
func (s *antSink) Flush()                               {}
