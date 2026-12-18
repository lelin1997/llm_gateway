package provider

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
)

// CapturedUpstreamRequest records what actually reached the upstream wire.
type CapturedUpstreamRequest struct {
	Method  string
	Path    string
	Headers http.Header
	Body    []byte
}

// MockUpstreamBehavior allows tests to script deterministic upstream responses.
type MockUpstreamBehavior struct {
	mu       sync.Mutex
	Captured []CapturedUpstreamRequest
	Handler  func(attempt int, req *http.Request, body []byte, w http.ResponseWriter)
	attempts atomic.Int64
}

// NewMockUpstreamServer creates an httptest.Server explicitly bound to 127.0.0.1.
func NewMockUpstreamServer(handler func(attempt int, req *http.Request, body []byte, w http.ResponseWriter)) (*httptest.Server, *MockUpstreamBehavior) {
	behavior := &MockUpstreamBehavior{Handler: handler}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(fmt.Sprintf("failed to bind 127.0.0.1 mock upstream: %v", err))
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempt := int(behavior.attempts.Add(1))
		body, _ := io.ReadAll(io.LimitReader(r.Body, 4<<20))
		behavior.mu.Lock()
		behavior.Captured = append(behavior.Captured, CapturedUpstreamRequest{
			Method:  r.Method,
			Path:    r.URL.Path,
			Headers: r.Header.Clone(),
			Body:    append([]byte(nil), body...),
		})
		behavior.mu.Unlock()

		if behavior.Handler != nil {
			behavior.Handler(attempt, r, body, w)
			return
		}
		WriteMockJSONResponse(w, "mock-model", "hello from mock upstream", core.Usage{
			PromptTokens: 10, CompletionTokens: 6, TotalTokens: 16,
		})
	}))
	srv.Listener = ln
	srv.Start()
	return srv, behavior
}

// AttemptCount returns total HTTP requests received by the mock upstream.
func (b *MockUpstreamBehavior) AttemptCount() int {
	return int(b.attempts.Load())
}

// LastRequest returns the latest captured request, if any.
func (b *MockUpstreamBehavior) LastRequest() (CapturedUpstreamRequest, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.Captured) == 0 {
		return CapturedUpstreamRequest{}, false
	}
	return b.Captured[len(b.Captured)-1], true
}

// WriteMockJSONResponse writes an OpenAI-compatible JSON completion response.
func WriteMockJSONResponse(w http.ResponseWriter, model, content string, usage core.Usage) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	payload := map[string]any{
		"id":    "chatcmpl-mock-1",
		"model": model,
		"choices": []map[string]any{
			{
				"index": 0,
				"message": map[string]any{
					"role":    "assistant",
					"content": content,
				},
				"finish_reason": "stop",
			},
		},
		"usage": usage,
	}
	_ = json.NewEncoder(w).Encode(payload)
}

// WriteMockSSEResponse writes an OpenAI-compatible SSE stream chunk by chunk with optional delay.
func WriteMockSSEResponse(w http.ResponseWriter, model string, chunks []string, usage *core.Usage, delay time.Duration) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)

	for i, text := range chunks {
		if delay > 0 {
			time.Sleep(delay)
		}
		var finish any = nil
		if i == len(chunks)-1 && usage == nil {
			finish = "stop"
		}
		frame := map[string]any{
			"id":    "chatcmpl-stream-1",
			"model": model,
			"choices": []map[string]any{
				{
					"index": 0,
					"delta": map[string]any{
						"content": text,
					},
					"finish_reason": finish,
				},
			},
		}
		b, _ := json.Marshal(frame)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
		if flusher != nil {
			flusher.Flush()
		}
	}
	if usage != nil {
		frame := map[string]any{
			"id":      "chatcmpl-stream-1",
			"model":   model,
			"choices": []any{},
			"usage":   usage,
		}
		b, _ := json.Marshal(frame)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
		if flusher != nil {
			flusher.Flush()
		}
	}
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	if flusher != nil {
		flusher.Flush()
	}
}
