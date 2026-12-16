package components

import (
	"fmt"
	"sync"

	"llm-gateway/internal/core"
	"llm-gateway/internal/kernel"
)

const ModelRateLimitType = "model_ratelimit"

// ModelRateLimit enforces per-model request limits and fails closed if no target is selected.
type ModelRateLimit struct {
	id          string
	maxRequests int
	mu          sync.Mutex
	counts      map[string]int
}

func ModelRateLimitDescriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{
		Type:           ModelRateLimitType,
		Version:        "1.0.0",
		Description:    "Per-model request rate limiter failing closed when target is absent",
		RequiresBefore: []string{RouterBasicType + "|" + RouterCatalogType},
		Schema: core.ConfigSchema{
			Fields: []core.FieldSchema{
				{Name: "max_requests", Type: core.FieldInt, Default: 1000, Min: core.PtrFloat64(1), Max: core.PtrFloat64(1000000), Description: "Maximum requests allowed per model"},
			},
		},
		MountedHooks: []core.HookID{core.H03BeforeUpstreamAttempt},
	}
}

func NewModelRateLimit(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
	maxReq, _ := cfg["max_requests"].(int)
	if maxReq <= 0 {
		maxReq = 1000
	}
	return &ModelRateLimit{
		id:          id,
		maxRequests: maxReq,
		counts:      make(map[string]int),
	}, nil
}

func (m *ModelRateLimit) Descriptor() core.ComponentDescriptor {
	return ModelRateLimitDescriptor()
}

func (m *ModelRateLimit) Register(r kernel.Registrar) {
	r.BeforeUpstreamAttempt(m.beforeAttempt)
}

func (m *ModelRateLimit) beforeAttempt(actx *kernel.AttemptContext) kernel.Action {
	target, ok := actx.Target()
	if !ok || target.Model == "" {
		// Fail closed: model rate limit without a resolved target MUST reject!
		return kernel.Reject(core.NewError(core.CodeTargetMissing, core.SourceComponent, "model_ratelimit requires selected target (fail closed)", false))
	}

	key := actx.Request().Identity().TenantID + ":" + target.Model
	m.mu.Lock()
	cur := m.counts[key]
	if cur >= m.maxRequests {
		m.mu.Unlock()
		return kernel.Reject(core.NewError(core.CodeRateLimited, core.SourceComponent, fmt.Sprintf("model %q rate limit exceeded", target.Model), false))
	}
	m.counts[key] = cur + 1
	m.mu.Unlock()

	actx.MarkQuotaReserved()
	return kernel.Continue()
}
