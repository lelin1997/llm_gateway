package kernel

import (
	"encoding/json"
	"net/http"
	"sync"
)

// HTTPHandler encapsulates http.ResponseWriter strictly inside Kernel.
// Components NEVER receive access to http.ResponseWriter.
type HTTPHandler struct {
	engine       *Engine
	reloadFunc   func() error
	debugEnabled bool
}

func NewHTTPHandler(engine *Engine, reloadFunc func() error) *HTTPHandler {
	return &HTTPHandler{
		engine:     engine,
		reloadFunc: reloadFunc,
	}
}

// SetDebugEndpointsEnabled toggles /_debug/chains and /_debug/reload (disabled by default).
func (h *HTTPHandler) SetDebugEndpointsEnabled(enabled bool) {
	if h == nil {
		return
	}
	h.debugEnabled = enabled
}

func (h *HTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Default security headers.
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Cache-Control", "no-store")

	switch r.URL.Path {
	case "/healthz":
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))

	case "/_debug/chains":
		if !h.debugEnabled {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		snap := h.engine.Snapshots().Current()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"version":        snap.Version,
			"policy_version": snap.PolicyVersion,
			"chains":         snap.DescribeChains(),
		})

	case "/_debug/reload":
		if !h.debugEnabled {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if h.reloadFunc == nil {
			http.Error(w, "reload not configured", http.StatusNotImplemented)
			return
		}
		if err := h.reloadFunc(); err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":  "reloaded",
			"version": h.engine.Snapshots().Current().Version,
		})

	case "/v1/chat/completions":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		snap := h.engine.Snapshots().Current()
		r.Body = http.MaxBytesReader(w, r.Body, snap.MaxBodyBytes+1024)
		sink := &httpResponseSink{w: w}
		h.engine.HandleChatCompletion(r.Context(), r.Header, r.Body, sink)

	default:
		http.NotFound(w, r)
	}
}

type httpResponseSink struct {
	mu          sync.Mutex
	w           http.ResponseWriter
	wroteHeader bool
}

func (s *httpResponseSink) WriteHeaders(status int, headers http.Header) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.wroteHeader {
		return
	}
	for k, vals := range headers {
		for _, v := range vals {
			s.w.Header().Add(k, v)
		}
	}
	s.w.WriteHeader(status)
	s.wroteHeader = true
}

func (s *httpResponseSink) WriteChunk(data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.w.Write(data)
	return err
}

func (s *httpResponseSink) Flush() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if f, ok := s.w.(http.Flusher); ok {
		f.Flush()
	}
}
