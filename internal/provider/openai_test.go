package provider_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/provider"
)

func TestOpenAIProviderFullAgentCapabilities(t *testing.T) {
	p := provider.NewOpenAIProvider("openai", nil)
	target := core.Target{
		LogicalModel:  "gpt-4o-mini",
		Model:         "gpt-4o-mini",
		Channel:       "openai-primary",
		Provider:      "openai",
		EndpointURL:   "https://api.example.com/v1/chat/completions",
		CredentialRef: "ref-1",
	}

	parallel := true
	req := &core.LogicalRequest{
		Model: "gpt-4o-mini",
		Messages: []core.Message{
			{Role: "user", Content: "call two tools in parallel"},
		},
		Stream:            true,
		ParallelToolCalls: &parallel,
		Tools: []core.ToolDef{
			{Type: "function", Function: map[string]any{"name": "get_weather"}},
			{Type: "function", Function: map[string]any{"name": "get_time"}},
		},
		ResponseFormat: &core.ResponseFormat{
			Type:       "json_schema",
			JSONSchema: map[string]any{"name": "weather_out", "strict": true},
		},
		VendorExtensions: map[string]any{"reasoning_effort": "medium"},
	}

	upReq, err := p.Prepare(context.Background(), req, target)
	if err != nil {
		t.Fatalf("Prepare failed: %v", err)
	}
	var sent map[string]any
	if err := json.Unmarshal(upReq.Body, &sent); err != nil {
		t.Fatalf("unmarshal prepared body: %v", err)
	}
	if sent["parallel_tool_calls"] != true || sent["reasoning_effort"] != "medium" || sent["stream_options"] == nil {
		t.Fatalf("missing expected OpenAI fields in prepared payload: %+v", sent)
	}

	// Test non-streaming ParseResponse with cached_tokens, reasoning_content, and parallel tool_calls
	rawResp := `{
		"id": "chatcmpl-1",
		"model": "gpt-4o-mini",
		"choices": [{
			"index": 0,
			"message": {
				"role": "assistant",
				"content": "",
				"reasoning_content": "thinking...",
				"tool_calls": [
					{"id": "call_a", "type": "function", "function": {"name": "get_weather", "arguments": "{}"}},
					{"id": "call_b", "type": "function", "function": {"name": "get_time", "arguments": "{}"}}
				]
			},
			"finish_reason": "tool_calls"
		}],
		"usage": {
			"prompt_tokens": 100,
			"completion_tokens": 25,
			"total_tokens": 125,
			"prompt_tokens_details": {"cached_tokens": 80}
		}
	}`
	parsed, err := p.ParseResponse(http.StatusOK, http.Header{}, []byte(rawResp))
	if err != nil {
		t.Fatalf("ParseResponse: %v", err)
	}
	if len(parsed.ToolCalls) != 2 || parsed.ToolCalls[0].ID != "call_a" || parsed.ToolCalls[1].ID != "call_b" {
		t.Fatalf("parallel tool_calls lost IDs: %+v", parsed.ToolCalls)
	}
	if parsed.Usage.CachedTokens != 80 || parsed.Reasoning != "thinking..." || parsed.FinishReason != "tool_calls" {
		t.Fatalf("unexpected parsed fields: %+v", parsed)
	}

	// Test ParseStream with incremental tool call deltas & cached_tokens usage
	sseStream := strings.Join([]string{
		`data: {"id":"s1","model":"gpt-4o-mini","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"get_weather","arguments":"{\"c\":"}}]}}]}`,
		``,
		`data: {"id":"s1","model":"gpt-4o-mini","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"SF\"}"}}]},"finish_reason":"tool_calls"}]}`,
		``,
		`data: {"id":"s1","model":"gpt-4o-mini","choices":[],"usage":{"prompt_tokens":50,"completion_tokens":10,"total_tokens":60,"prompt_tokens_details":{"cached_tokens":40}}}`,
		``,
		`data: [DONE]`,
		``,
	}, "\n")
	var events []core.StreamEvent
	if err := p.ParseStream(context.Background(), strings.NewReader(sseStream), func(ev core.StreamEvent) error {
		events = append(events, ev)
		return nil
	}); err != nil {
		t.Fatalf("ParseStream: %v", err)
	}
	if len(events) != 4 || events[0].ToolDeltas[0].ID != "call_1" || events[1].FinishReason != "tool_calls" || events[2].Usage.CachedTokens != 40 || events[3].EventType != "done" {
		t.Fatalf("unexpected stream events: %+v", events)
	}

	// Test unsupported capability explicit rejection
	limited := provider.NewOpenAIProvider("openai-basic", &core.CapabilitySet{ToolCalls: false})
	if _, err := limited.Prepare(context.Background(), req, target); err == nil {
		t.Fatalf("expected UNSUPPORTED_CAPABILITY error")
	}

	// Test 429 & 400 error mapping
	e429 := p.MapError(http.StatusTooManyRequests, []byte(`{"error":{"message":"rate limit sk-secret123456"}}`), "r1")
	if e429.Code != core.CodeRateLimited || !e429.Retryable || strings.Contains(e429.Message, "sk-secret123456") {
		t.Fatalf("bad 429 error mapping: %+v", e429)
	}
}
