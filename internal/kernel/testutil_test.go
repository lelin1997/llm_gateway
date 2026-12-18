package kernel_test

import (
	"bytes"
	"net/http"
	"sync"

	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/transport"
)

type memoryResponseSink struct {
	mu      sync.Mutex
	status  int
	headers http.Header
	chunks  [][]byte
	body    bytes.Buffer
	flushes int
}

func newMemoryResponseSink() *memoryResponseSink {
	return &memoryResponseSink{headers: make(http.Header)}
}

func (s *memoryResponseSink) WriteHeaders(status int, headers http.Header) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status = status
	s.headers = headers.Clone()
}

func (s *memoryResponseSink) WriteChunk(data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := append([]byte(nil), data...)
	s.chunks = append(s.chunks, cp)
	s.body.Write(cp)
	return nil
}

func (s *memoryResponseSink) Flush() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flushes++
}

func (s *memoryResponseSink) Status() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

func (s *memoryResponseSink) BodyString() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.body.String()
}

// hookRecorder records every hook invocation with exact ordering for test assertions.
type hookRecorder struct {
	mu     sync.Mutex
	events []kernel.HookExecutionRecord
}

func (r *hookRecorder) Add(rec kernel.HookExecutionRecord) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, rec)
}

func (r *hookRecorder) Events() []kernel.HookExecutionRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]kernel.HookExecutionRecord(nil), r.events...)
}

func (r *hookRecorder) CountHook(h core.HookID) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	c := 0
	for _, ev := range r.events {
		if ev.Hook == h {
			c++
		}
	}
	return c
}

// probeComponent mounts ALL 11 hooks to trace exact lifecycle execution.
type probeComponent struct {
	id  string
	rec *hookRecorder
}

func newProbeRegistry(rec *hookRecorder, extraRegister func(reg *kernel.Registry) error) (*kernel.Registry, error) {
	reg := kernel.NewRegistry()
	if err := components.RegisterAll(reg); err != nil {
		return nil, err
	}
	err := reg.Register("hook_probe", func(id string, _ map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
		return &probeComponent{id: id, rec: rec}, nil
	}, core.ComponentDescriptor{
		Type:         "hook_probe",
		Version:      "1.0.0",
		Description:  "Records all 11 hook calls",
		MountedHooks: core.AllHooks,
	})
	if err != nil {
		return nil, err
	}
	if extraRegister != nil {
		if err := extraRegister(reg); err != nil {
			return nil, err
		}
	}
	return reg, nil
}

func (p *probeComponent) Descriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{
		Type:         "hook_probe",
		Version:      "1.0.0",
		Description:  "Records all 11 hook calls",
		MountedHooks: core.AllHooks,
	}
}

func (p *probeComponent) Register(r kernel.Registrar) {
	r.OnRequestHeaders(func(ctx *kernel.RequestContext) kernel.Action {
		p.rec.Add(kernel.HookExecutionRecord{Hook: core.H01OnRequestHeaders, InstanceID: p.id, Action: kernel.ActionContinue})
		return kernel.Continue()
	})
	r.OnRequestReady(func(ctx *kernel.RequestContext) kernel.Action {
		p.rec.Add(kernel.HookExecutionRecord{Hook: core.H02OnRequestReady, InstanceID: p.id, Action: kernel.ActionContinue})
		return kernel.Continue()
	})
	r.BeforeUpstreamAttempt(func(ctx *kernel.AttemptContext) kernel.Action {
		p.rec.Add(kernel.HookExecutionRecord{Hook: core.H03BeforeUpstreamAttempt, InstanceID: p.id, Action: kernel.ActionContinue, AttemptIndex: ctx.AttemptIndex()})
		return kernel.Continue()
	})
	r.OnUpstreamRequestReady(func(ctx *kernel.AttemptContext) kernel.Action {
		p.rec.Add(kernel.HookExecutionRecord{Hook: core.H11OnUpstreamRequestReady, InstanceID: p.id, Action: kernel.ActionContinue, AttemptIndex: ctx.AttemptIndex()})
		return kernel.Continue()
	})
	r.OnUpstreamHeaders(func(ctx *kernel.AttemptContext) kernel.Action {
		p.rec.Add(kernel.HookExecutionRecord{Hook: core.H04OnUpstreamHeaders, InstanceID: p.id, Action: kernel.ActionContinue, AttemptIndex: ctx.AttemptIndex()})
		return kernel.Continue()
	})
	r.OnUpstreamData(func(ctx *kernel.AttemptContext, _ core.StreamEvent) kernel.Action {
		p.rec.Add(kernel.HookExecutionRecord{Hook: core.H05OnUpstreamData, InstanceID: p.id, Action: kernel.ActionContinue, AttemptIndex: ctx.AttemptIndex()})
		return kernel.Continue()
	})
	r.OnUpstreamAttemptEnd(func(ctx *kernel.AttemptContext) kernel.Action {
		p.rec.Add(kernel.HookExecutionRecord{Hook: core.H06OnUpstreamAttemptEnd, InstanceID: p.id, Action: kernel.ActionContinue, AttemptIndex: ctx.AttemptIndex()})
		return kernel.Continue()
	})
	r.OnResponseHeaders(func(ctx *kernel.StreamContext) kernel.Action {
		p.rec.Add(kernel.HookExecutionRecord{Hook: core.H07OnResponseHeaders, InstanceID: p.id, Action: kernel.ActionContinue})
		return kernel.Continue()
	})
	r.OnResponseData(func(ctx *kernel.StreamContext, ev core.StreamEvent) ([]core.StreamEvent, kernel.Action) {
		p.rec.Add(kernel.HookExecutionRecord{Hook: core.H08OnResponseData, InstanceID: p.id, Action: kernel.ActionContinue})
		return []core.StreamEvent{ev}, kernel.Continue()
	})
	r.OnResponseEnd(func(ctx *kernel.StreamContext) ([]core.StreamEvent, kernel.Action) {
		p.rec.Add(kernel.HookExecutionRecord{Hook: core.H09OnResponseEnd, InstanceID: p.id, Action: kernel.ActionContinue})
		return nil, kernel.Continue()
	})
	r.OnRequestComplete(func(ctx *kernel.RequestContext) kernel.Action {
		p.rec.Add(kernel.HookExecutionRecord{Hook: core.H10OnRequestComplete, InstanceID: p.id, Action: kernel.ActionContinue})
		return kernel.Continue()
	})
}

func buildTestEngine(cfg kernel.GatewayConfig, reg *kernel.Registry, provCaps *core.CapabilitySet) (*kernel.Engine, *core.InMemoryMetrics, *core.InMemoryAudit, error) {
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit}
	mgr, err := kernel.NewSnapshotManager(cfg, reg, deps)
	if err != nil {
		return nil, nil, nil, err
	}
	creds := core.NewInMemoryCredentialStore(map[string]string{
		"mock-key": "sk-upstream-super-secret-token",
	})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	providers := map[string]provider.Provider{
		"mock-openai": provider.NewMockProvider("mock-openai", provCaps),
	}
	eng := kernel.NewEngine(mgr, providers, tr, metrics, audit)
	return eng, metrics, audit, nil
}

func baseGatewayConfig(upstreamURL, fallbackURL string) kernel.GatewayConfig {
	return kernel.GatewayConfig{
		Version:             "test-v1",
		PolicyVersion:       "v1",
		MaxBodyBytes:        1 << 20,
		MaxAttempts:         2,
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants: []kernel.TenantConfig{
			{
				ID:                "tenant-a",
				DefaultPipelineID: "pipe-main",
				AllowedPipelines:  []string{"pipe-main", "pipe-alt"},
				AllowedModels:     []string{"gpt-mock", "gpt-fallback"},
				AllowedChannels:   []string{"primary", "fallback"},
			},
		},
		APIKeys: []kernel.APIKeyConfig{
			{
				ID:        "key-a",
				TenantID:  "tenant-a",
				SubjectID: "sub-a",
				Role:      core.RoleCaller,
				KeySHA256: kernel.HashAPIKey("secret-client-key-a"),
			},
			{
				ID:        "key-revoked",
				TenantID:  "tenant-a",
				SubjectID: "sub-rev",
				Role:      core.RoleCaller,
				KeySHA256: kernel.HashAPIKey("revoked-key"),
				Revoked:   true,
			},
		},
		Pipelines: []kernel.PipelineConfig{
			{
				ID: "pipe-main",
				Components: []kernel.ComponentInstanceConfig{
					{ID: "guard-1", Type: components.MandatoryGuardType},
					{ID: "cache-1", Type: components.CacheMockType},
					{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{
						"model":                 "gpt-mock",
						"channel":               "primary",
						"provider":              "mock-openai",
						"endpoint_url":          upstreamURL,
						"credential_ref":        "mock-key",
						"allow_private":         true,
						"fallback_endpoint_url": fallbackURL,
						"fallback_channel":      "fallback",
						"fallback_model":        "gpt-fallback",
					}},
					{ID: "rl-1", Type: components.ModelRateLimitType},
					{ID: "probe-1", Type: "hook_probe"},
					{ID: "audit-1", Type: components.TelemetryAuditType},
				},
			},
		},
	}
}
