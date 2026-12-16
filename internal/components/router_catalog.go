package components

import (
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"llm-gateway/internal/core"
	"llm-gateway/internal/kernel"
)

const RouterCatalogType = "router_catalog"

// CatalogCandidate defines one model->channel->endpoint mapping entry.
type CatalogCandidate struct {
	Model            string  `json:"model"`
	Channel          string  `json:"channel"`
	Provider         string  `json:"provider"`
	EndpointURL      string  `json:"endpoint_url"`
	CredentialRef    string  `json:"credential_ref"`
	AllowPrivate     bool    `json:"allow_private"`
	Priority         int     `json:"priority"`          // lower is higher priority
	Weight           int     `json:"weight"`            // >= 1
	CostPer1KTokens  float64 `json:"cost_per_1k_tokens"`
}

// RouterCatalog implements multi-model, multi-channel routing with priority, round_robin, weighted, lowest_cost, and passive health cooldown.
type RouterCatalog struct {
	id         string
	strategy   string
	cooldown   time.Duration
	routes     map[string][]CatalogCandidate
	rrCounter  atomic.Uint64
	weightTick atomic.Uint64

	healthMu    sync.RWMutex
	cooldownMap map[string]time.Time
}

func RouterCatalogDescriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{
		Type:        RouterCatalogType,
		Version:     "1.0.0",
		Description: "Logical-model to channel/endpoint catalog router with priority, round_robin, weighted, and lowest_cost strategies",
		Schema: core.ConfigSchema{
			Fields: []core.FieldSchema{
				{
					Name:        "strategy",
					Type:        core.FieldString,
					Default:     "priority",
					Enum:        []string{"priority", "round_robin", "weighted", "lowest_cost"},
					Description: "Candidate selection strategy",
				},
				{
					Name:        "cooldown_seconds",
					Type:        core.FieldInt,
					Default:     10,
					Min:         core.PtrFloat64(1),
					Max:         core.PtrFloat64(3600),
					Description: "Passive unhealthy cooldown duration in seconds",
				},
				{
					Name:        "routes",
					Type:        core.FieldObject,
					Required:    true,
					Description: "Map of logical_model -> []CatalogCandidate",
				},
			},
		},
		MountedHooks: []core.HookID{core.H03BeforeUpstreamAttempt, core.H06OnUpstreamAttemptEnd},
	}
}

func NewRouterCatalog(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
	strategy, _ := cfg["strategy"].(string)
	cooldownSec, _ := cfg["cooldown_seconds"].(int)
	if cooldownSec <= 0 {
		cooldownSec = 10
	}
	rawRoutes, _ := cfg["routes"].(map[string]any)
	routesBytes, err := json.Marshal(rawRoutes)
	if err != nil {
		return nil, fmt.Errorf("marshal routes: %w", err)
	}
	var routes map[string][]CatalogCandidate
	if err := json.Unmarshal(routesBytes, &routes); err != nil {
		return nil, fmt.Errorf("parse routes: %w", err)
	}
	if len(routes) == 0 {
		return nil, fmt.Errorf("router_catalog requires at least one logical model route")
	}
	for lm, list := range routes {
		if len(list) == 0 {
			return nil, fmt.Errorf("route %q has no candidates", lm)
		}
		for i := range list {
			if list[i].Provider == "" {
				list[i].Provider = "openai"
			}
			if list[i].Weight <= 0 {
				list[i].Weight = 1
			}
			if list[i].EndpointURL == "" || list[i].Model == "" || list[i].Channel == "" {
				return nil, fmt.Errorf("route %q candidate %d requires model, channel, and endpoint_url", lm, i)
			}
		}
		routes[lm] = list
	}

	return &RouterCatalog{
		id:          id,
		strategy:    strategy,
		cooldown:    time.Duration(cooldownSec) * time.Second,
		routes:      routes,
		cooldownMap: make(map[string]time.Time),
	}, nil
}

func (rc *RouterCatalog) Descriptor() core.ComponentDescriptor {
	return RouterCatalogDescriptor()
}

func (rc *RouterCatalog) Register(r kernel.Registrar) {
	r.BeforeUpstreamAttempt(rc.beforeAttempt)
	r.OnUpstreamAttemptEnd(rc.onAttemptEnd)
}

func (rc *RouterCatalog) beforeAttempt(actx *kernel.AttemptContext) kernel.Action {
	req := actx.Request().LogicalRequest()
	if req == nil {
		return kernel.Reject(core.NewError(core.CodeInvalidRequest, core.SourceComponent, "missing logical request", false))
	}

	candidates, ok := rc.routes[req.Model]
	if !ok {
		candidates, ok = rc.routes["*"]
	}
	if !ok || len(candidates) == 0 {
		return kernel.Reject(core.NewError(core.CodeTargetMissing, core.SourceComponent, fmt.Sprintf("no route found for logical model %q", req.Model), false))
	}

	id := actx.Request().Identity()
	st := actx.Request().ComponentState(rc.id)
	tried, _ := st["tried_channels"].(map[string]bool)
	if tried == nil {
		tried = make(map[string]bool)
		st["tried_channels"] = tried
	}

	// Filter by identity authorization and untried channels first.
	var authorized []CatalogCandidate
	var healthy []CatalogCandidate
	now := time.Now()
	for _, c := range candidates {
		if !id.AllowsModel(c.Model) || !id.AllowsChannel(c.Channel) {
			continue
		}
		authorized = append(authorized, c)
		if !tried[c.Channel] && !rc.isCoolingDown(c.Channel, now) {
			healthy = append(healthy, c)
		}
	}

	if len(authorized) == 0 {
		return kernel.Reject(core.NewError(core.CodeModelUnauthorized, core.SourceComponent, fmt.Sprintf("tenant %q not authorized for any candidate of %q", id.TenantID, req.Model), false))
	}

	pool := healthy
	if len(pool) == 0 {
		// Fall back to any untried authorized candidate (even if cooling down), then all authorized.
		for _, c := range authorized {
			if !tried[c.Channel] {
				pool = append(pool, c)
			}
		}
		if len(pool) == 0 {
			pool = authorized
		}
	}

	chosen := rc.selectCandidate(pool)
	tried[chosen.Channel] = true

	target := core.Target{
		LogicalModel:           req.Model,
		Model:                  chosen.Model,
		Channel:                chosen.Channel,
		Provider:               chosen.Provider,
		EndpointURL:            chosen.EndpointURL,
		AllowPrivateAuthorized: chosen.AllowPrivate,
		CredentialRef:          chosen.CredentialRef,
	}
	if err := actx.SetTarget(target); err != nil {
		return kernel.Reject(err)
	}
	actx.MarkTargetAuthorized()
	return kernel.Continue()
}

func (rc *RouterCatalog) selectCandidate(pool []CatalogCandidate) CatalogCandidate {
	sorted := append([]CatalogCandidate(nil), pool...)
	switch rc.strategy {
	case "lowest_cost":
		sort.SliceStable(sorted, func(i, j int) bool {
			if sorted[i].CostPer1KTokens == sorted[j].CostPer1KTokens {
				return sorted[i].Priority < sorted[j].Priority
			}
			return sorted[i].CostPer1KTokens < sorted[j].CostPer1KTokens
		})
		return sorted[0]
	case "round_robin":
		idx := int(rc.rrCounter.Add(1)-1) % len(sorted)
		return sorted[idx]
	case "weighted":
		totalWeight := 0
		for _, c := range sorted {
			w := c.Weight
			if w <= 0 {
				w = 1
			}
			totalWeight += w
		}
		slot := int(rc.weightTick.Add(1)-1) % totalWeight
		acc := 0
		for _, c := range sorted {
			w := c.Weight
			if w <= 0 {
				w = 1
			}
			acc += w
			if slot < acc {
				return c
			}
		}
		return sorted[0]
	default: // "priority"
		sort.SliceStable(sorted, func(i, j int) bool {
			return sorted[i].Priority < sorted[j].Priority
		})
		return sorted[0]
	}
}

func (rc *RouterCatalog) onAttemptEnd(actx *kernel.AttemptContext) kernel.Action {
	target, ok := actx.Target()
	if !ok {
		return kernel.Continue()
	}
	if actx.Outcome() == core.AttemptSuccess {
		rc.healthMu.Lock()
		delete(rc.cooldownMap, target.Channel)
		rc.healthMu.Unlock()
		return kernel.Continue()
	}

	err := actx.Error()
	if err != nil && err.Retryable {
		rc.healthMu.Lock()
		rc.cooldownMap[target.Channel] = time.Now().Add(rc.cooldown)
		rc.healthMu.Unlock()
		return kernel.SuggestRetry("retryable upstream error; catalog router suggests fallback")
	}
	return kernel.Continue()
}

func (rc *RouterCatalog) isCoolingDown(channel string, now time.Time) bool {
	rc.healthMu.RLock()
	until, ok := rc.cooldownMap[channel]
	rc.healthMu.RUnlock()
	if !ok {
		return false
	}
	return now.Before(until)
}
