package kernel_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/provider"
)

func TestMultiComponentSSEBufferingAndCascadingEOF(t *testing.T) {
	// Upstream emits 4 chunks ("c1", "c2", "c3", "c4") + usage + [DONE] (5 SSE events before [DONE]).
	// buf-a: buffer_size=3, split_factor=2, tag="A"
	//   - c1, c2 -> buffered (0 emitted)
	//   - c3 -> batch of 3! emits 6 events: c1[A#1], c1[A#2], c2[A#1], c2[A#2], c3[A#1], c3[A#2]
	//   - c4, usage -> stay buffered in buf-a until H09 normal EOF!
	// buf-b: buffer_size=4, split_factor=1, tag="B"
	//   - receives 6 events from buf-a: first 4 flush as [B], remaining 2 (c3[A#1], c3[A#2]) stay buffered in buf-b!
	// On normal EOF (H09):
	//   1. buf-a H09 flushes c4[A#1], c4[A#2], usage -> MUST flow into buf-b H08 (NOT buf-a H08!),
	//      so buf-b flushes [c3[A#1], c3[A#2], c4[A#1], c4[A#2]] with [B]!
	//   2. buf-b H09 flushes remaining usage event!
	//   3. H09-only observer runs AFTER buf-a and buf-b finish!
	//   4. data: [DONE] is emitted strictly at the end!
	srv, _ := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		provider.WriteMockSSEResponse(w, "gpt-mock", []string{"c1", "c2", "c3", "c4"}, &core.Usage{
			PromptTokens: 10, CompletionTokens: 12, TotalTokens: 22,
		}, 0)
	})
	defer srv.Close()

	var observerOrder []string
	rec := &hookRecorder{}
	reg, err := newProbeRegistry(rec, func(r *kernel.Registry) error {
		return r.Register("h09_observer", func(id string, _ map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
			return &h09OnlyObserver{id: id, log: &observerOrder}, nil
		}, core.ComponentDescriptor{Type: "h09_observer"})
	})
	if err != nil {
		t.Fatalf("newProbeRegistry: %v", err)
	}

	cfg := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	cfg.Pipelines[0].Components = append(cfg.Pipelines[0].Components,
		kernel.ComponentInstanceConfig{ID: "buf-a", Type: components.SSEBufferFilterType, Config: map[string]any{
			"buffer_size": 3, "split_factor": 2, "tag": "A",
		}},
		kernel.ComponentInstanceConfig{ID: "buf-b", Type: components.SSEBufferFilterType, Config: map[string]any{
			"buffer_size": 4, "split_factor": 1, "tag": "B",
		}},
		kernel.ComponentInstanceConfig{ID: "obs-h09", Type: "h09_observer"},
	)

	eng, _, _, err := buildTestEngine(cfg, reg, nil)
	if err != nil {
		t.Fatalf("buildTestEngine: %v", err)
	}

	sink := newMemoryResponseSink()
	reqHeaders := http.Header{"Authorization": []string{"Bearer secret-client-key-a"}}
	eng.HandleChatCompletion(context.Background(), reqHeaders, strings.NewReader(`{"model":"gpt-mock","stream":true,"messages":[{"role":"user","content":"stream"}]}`), sink)

	if sink.Status() != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", sink.Status(), sink.BodyString())
	}

	out := sink.BodyString()
	expectedContents := []string{
		"c1[A#1][B]",
		"c1[A#2][B]",
		"c2[A#1][B]",
		"c2[A#2][B]",
		"c3[A#1][B]",
		"c3[A#2][B]",
		"c4[A#1][B]",
		"c4[A#2][B]",
	}
	lastIdx := -1
	for _, want := range expectedContents {
		idx := strings.Index(out, want)
		if idx <= lastIdx {
			t.Fatalf("expected %q in order after index %d, full output:\n%s", want, lastIdx, out)
		}
		if strings.Count(out, want) != 1 {
			t.Fatalf("expected %q exactly once (no duplicates/re-entry), count=%d", want, strings.Count(out, want))
		}
		lastIdx = idx
	}
	doneIdx := strings.Index(out, "data: [DONE]")
	if doneIdx <= lastIdx {
		t.Fatalf("expected [DONE] strictly after all H09 flushed chunks, doneIdx=%d lastIdx=%d\n%s", doneIdx, lastIdx, out)
	}
	if len(observerOrder) != 1 || observerOrder[0] != "obs-h09" {
		t.Fatalf("expected h09-only observer to run once, got %v", observerOrder)
	}
}

func TestSSECancelDiscardsUnverifiedBufferAndNoH09EOF(t *testing.T) {
	// buf-a has buffer_size=5, so first 2 events stay buffered (unverified) when cancel occurs!
	ctx, cancel := context.WithCancel(context.Background())

	srv, _ := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		for i := 1; i <= 3; i++ {
			_, _ = fmt.Fprintf(w, "data: {\"id\":\"%d\",\"model\":\"gpt-mock\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"chunk-%d\"}}]}\n\n", i, i)
			flusher.Flush()
			if i == 2 {
				cancel() // Cancel before EOF!
				time.Sleep(50 * time.Millisecond)
			}
		}
	})
	defer srv.Close()

	rec := &hookRecorder{}
	reg, _ := newProbeRegistry(rec, nil)
	cfg := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	cfg.Pipelines[0].Components = append(cfg.Pipelines[0].Components,
		kernel.ComponentInstanceConfig{ID: "buf-a", Type: components.SSEBufferFilterType, Config: map[string]any{
			"buffer_size": 5, "tag": "A",
		}},
	)
	eng, _, _, err := buildTestEngine(cfg, reg, nil)
	if err != nil {
		t.Fatalf("buildTestEngine: %v", err)
	}

	sink := newMemoryResponseSink()
	reqHeaders := http.Header{"Authorization": []string{"Bearer secret-client-key-a"}}
	eng.HandleChatCompletion(ctx, reqHeaders, strings.NewReader(`{"model":"gpt-mock","stream":true,"messages":[{"role":"user","content":"cancel me"}]}`), sink)

	// Unverified buffered chunks MUST NOT be flushed on cancel, and H09 MUST NOT run!
	if strings.Contains(sink.BodyString(), "chunk-1") || strings.Contains(sink.BodyString(), "data: [DONE]") {
		t.Fatalf("canceled stream leaked unverified buffered content: %s", sink.BodyString())
	}
	if rec.CountHook(core.H09OnResponseEnd) != 0 {
		t.Fatalf("H09 normal EOF must NOT run on canceled stream, count=%d", rec.CountHook(core.H09OnResponseEnd))
	}
	if rec.CountHook(core.H06OnUpstreamAttemptEnd) != 1 || rec.CountHook(core.H10OnRequestComplete) != 1 {
		t.Fatalf("expected H06 and H10 cleanup on canceled stream, got H06=%d H10=%d", rec.CountHook(core.H06OnUpstreamAttemptEnd), rec.CountHook(core.H10OnRequestComplete))
	}
}

func TestSSEEOFNoBypassDownstreamGuard(t *testing.T) {
	// buf-a buffers "EVIL_PAYLOAD" (buffer_size=2, 1 chunk arrives) and flushes at H09.
	// buf-b sits downstream of buf-a with block_word="EVIL_PAYLOAD".
	// During H09 EOF, buf-a's flushed event MUST pass through buf-b's H08 and get REJECTED (no bypass!).
	srv, _ := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		provider.WriteMockSSEResponse(w, "gpt-mock", []string{"EVIL_PAYLOAD"}, nil, 0)
	})
	defer srv.Close()

	rec := &hookRecorder{}
	reg, _ := newProbeRegistry(rec, nil)
	cfg := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	cfg.Pipelines[0].Components = append(cfg.Pipelines[0].Components,
		kernel.ComponentInstanceConfig{ID: "buf-a", Type: components.SSEBufferFilterType, Config: map[string]any{"buffer_size": 2, "tag": "A"}},
		kernel.ComponentInstanceConfig{ID: "buf-b", Type: components.SSEBufferFilterType, Config: map[string]any{"buffer_size": 1, "block_word": "EVIL_PAYLOAD"}},
	)
	eng, _, _, err := buildTestEngine(cfg, reg, nil)
	if err != nil {
		t.Fatalf("buildTestEngine: %v", err)
	}

	sink := newMemoryResponseSink()
	eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer secret-client-key-a"}}, strings.NewReader(`{"model":"gpt-mock","stream":true,"messages":[{"role":"user","content":"test"}]}`), sink)

	if strings.Contains(sink.BodyString(), "EVIL_PAYLOAD") {
		t.Fatalf("downstream guard in buf-b was bypassed during H09 EOF! body=%s", sink.BodyString())
	}
	if sink.Status() != http.StatusForbidden {
		t.Fatalf("expected 403 rejection before commit, got %d body=%s", sink.Status(), sink.BodyString())
	}
}

func TestSSEToolDeltasAndOversizedFrameAndCapabilityRejection(t *testing.T) {
	// 1. Tool call deltas (ID + index + name + args) + usage in stream
	srv, _ := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`data: {"id":"tc1","model":"gpt-mock","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_123","type":"function","function":{"name":"get_weather","arguments":"{\"city\":"}}]}}]}` + "\n\n"))
		_, _ = w.Write([]byte(`data: {"id":"tc1","model":"gpt-mock","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"Tokyo\"}"}}]},"finish_reason":"tool_calls"}]}` + "\n\n"))
		_, _ = w.Write([]byte(`data: {"id":"tc1","model":"gpt-mock","choices":[],"usage":{"prompt_tokens":8,"completion_tokens":4,"total_tokens":12}}` + "\n\n"))
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	})
	defer srv.Close()

	rec := &hookRecorder{}
	reg, _ := newProbeRegistry(rec, nil)
	cfg := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	eng, _, _, err := buildTestEngine(cfg, reg, nil)
	if err != nil {
		t.Fatalf("buildTestEngine: %v", err)
	}
	sink := newMemoryResponseSink()
	rctx := eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer secret-client-key-a"}}, strings.NewReader(`{"model":"gpt-mock","stream":true,"messages":[{"role":"user","content":"weather"}]}`), sink)

	if sink.Status() != http.StatusOK || !strings.Contains(sink.BodyString(), "call_123") || !strings.Contains(sink.BodyString(), "get_weather") {
		t.Fatalf("expected tool deltas preserved, got status=%d body=%s", sink.Status(), sink.BodyString())
	}
	if rctx.Usage().TotalTokens != 12 {
		t.Fatalf("expected usage=12, got %+v", rctx.Usage())
	}

	// 2. Malicious oversized SSE frame (>256 KiB) rejected cleanly
	bigSrv, _ := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("data: " + strings.Repeat("A", 300*1024) + "\n\n"))
	})
	defer bigSrv.Close()
	cfgBig := baseGatewayConfig(bigSrv.URL+"/v1/chat/completions", "")
	engBig, _, _, _ := buildTestEngine(cfgBig, reg, nil)
	sinkBig := newMemoryResponseSink()
	engBig.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer secret-client-key-a"}}, strings.NewReader(`{"model":"gpt-mock","stream":true,"messages":[{"role":"user","content":"big"}]}`), sinkBig)
	if sinkBig.Status() == http.StatusOK {
		t.Fatalf("expected oversized SSE frame to fail, got 200")
	}

	// 3. Unsupported capability explicitly rejected (never silently dropped!)
	noMultimodal := &core.CapabilitySet{ToolCalls: true}
	engCap, _, _, _ := buildTestEngine(cfg, reg, noMultimodal)
	sinkCap := newMemoryResponseSink()
	multiReq := `{"model":"gpt-mock","messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}]}`
	engCap.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer secret-client-key-a"}}, strings.NewReader(multiReq), sinkCap)
	if sinkCap.Status() != http.StatusBadRequest {
		t.Fatalf("expected 400 UNSUPPORTED_CAPABILITY, got %d body=%s", sinkCap.Status(), sinkCap.BodyString())
	}
	var errBody map[string]any
	_ = json.Unmarshal([]byte(sinkCap.BodyString()), &errBody)
	if !strings.Contains(sinkCap.BodyString(), string(core.CodeUnsupportedCap)) {
		t.Fatalf("expected UNSUPPORTED_CAPABILITY code, got %s", sinkCap.BodyString())
	}
}

type h09OnlyObserver struct {
	id  string
	log *[]string
}

func (o *h09OnlyObserver) Descriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{Type: "h09_observer", Version: "1.0.0"}
}

func (o *h09OnlyObserver) Register(r kernel.Registrar) {
	r.OnResponseEnd(func(ctx *kernel.StreamContext) ([]core.StreamEvent, kernel.Action) {
		*o.log = append(*o.log, o.id)
		return nil, kernel.Continue()
	})
}
