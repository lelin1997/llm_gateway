package components

import (
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
)

const CacheMetricsType = "cache_metrics"

// CacheMetrics records provider-reported prompt/cached token usage and cache hit ratios (never reuses historical answers).
type CacheMetrics struct {
	id   string
	deps kernel.ComponentDeps
}

func CacheMetricsDescriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{
		Type:         CacheMetricsType,
		Version:      "1.0.0",
		Description:  "缓存命中统计器，记录上游返回的 Prompt 缓存命中 Token 数与缓存命中率",
		Schema:       core.ConfigSchema{},
		MountedHooks: []core.HookID{core.H06OnUpstreamAttemptEnd, core.H10OnRequestComplete},
	}
}

func NewCacheMetrics(id string, _ map[string]any, deps kernel.ComponentDeps) (kernel.Component, error) {
	return &CacheMetrics{id: id, deps: deps}, nil
}

func (c *CacheMetrics) Descriptor() core.ComponentDescriptor {
	return CacheMetricsDescriptor()
}

func (c *CacheMetrics) Register(r kernel.Registrar) {
	r.OnUpstreamAttemptEnd(c.onAttemptEnd)
	r.OnRequestComplete(c.onRequestComplete)
}

func (c *CacheMetrics) onAttemptEnd(actx *kernel.AttemptContext) kernel.Action {
	if c.deps.Metrics == nil {
		return kernel.Continue()
	}
	u := actx.AttemptUsage()
	target, _ := actx.Target()
	labels := map[string]string{
		"tenant": actx.Request().Identity().TenantID,
		"model":  target.Model,
	}
	if u.PromptTokens > 0 {
		c.deps.Metrics.IncCounter("gateway_prompt_tokens_total", labels, float64(u.PromptTokens))
		c.deps.Metrics.IncCounter("gateway_cached_tokens_total", labels, float64(u.CachedTokens))
		ratio := float64(u.CachedTokens) / float64(u.PromptTokens)
		c.deps.Metrics.ObserveHistogram("gateway_cache_hit_ratio", labels, ratio)
	}
	return kernel.Continue()
}

func (c *CacheMetrics) onRequestComplete(_ *kernel.RequestContext) kernel.Action {
	return kernel.Continue()
}
