package components

import (
	"encoding/json"
	"fmt"
	"sort"
	"sync/atomic"
	"time"

	"llm-gateway/internal/core"
	"llm-gateway/internal/health"
	"llm-gateway/internal/kernel"
)

const RouterCatalogType = "router_catalog"

// CatalogCandidate defines one model->channel->endpoint mapping entry.
type CatalogCandidate struct {
	Model           string  `json:"model"`
	Channel         string  `json:"channel"`
	Provider        string  `json:"provider"`
	EndpointURL     string  `json:"endpoint_url"`
	CredentialRef   string  `json:"credential_ref"`
	AuthHeader      string  `json:"auth_header,omitempty"`
	AuthPrefix      string  `json:"auth_prefix,omitempty"`
	AllowPrivate    bool    `json:"allow_private"`
	Priority        int     `json:"priority"` // lower is higher priority
	Weight          int     `json:"weight"`   // >= 1
	CostPer1KTokens float64 `json:"cost_per_1k_tokens"`
}

// RouterCatalog implements multi-model, multi-channel routing with priority, round_robin, weighted, lowest_cost, and CircuitBreaker health tracking.
type RouterCatalog struct {
	id          string
	strategy    string
	localRoutes map[string][]CatalogCandidate
	rrCounter   atomic.Uint64
	weightTick  atomic.Uint64
	breaker     *health.CircuitBreaker
}

func RouterCatalogDescriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{
		Type:        RouterCatalogType,
		Version:     "1.1.0",
		Description: "Logical-model to channel/endpoint catalog router with priority, round_robin, weighted, lowest_cost, and circuit breaker",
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
					Description: "Circuit breaker open cooldown duration in seconds",
				},
				{
					Name:        "failure_threshold",
					Type:        core.FieldInt,
					Default:     2,
					Min:         core.PtrFloat64(1),
					Max:         core.PtrFloat64(100),
					Description: "Consecutive failures before opening circuit breaker",
				},
				{
					Name:        "half_open_probes",
					Type:        core.FieldInt,
					Default:     1,
					Min:         core.PtrFloat64(1),
					Max:         core.PtrFloat64(10),
					Description: "Concurrent probe requests allowed in half-open state",
				},
				{
					Name:        "routes",
					Type:        core.FieldObject,
					Required:    false,
					Description: "Optional pipeline-local overrides (map of logical_model -> []CatalogCandidate); global model_catalog entries are loaded automatically",
				},
			},
		},
		MountedHooks: []core.HookID{core.H03BeforeUpstreamAttempt, core.H06OnUpstreamAttemptEnd},
	}
}

func NewRouterCatalog(id string, cfg map[string]any, deps kernel.ComponentDeps) (kernel.Component, error) {
	strategy, _ := cfg["strategy"].(string)
	cooldownSec, _ := cfg["cooldown_seconds"].(int)
	if cooldownSec <= 0 {
		cooldownSec = 10
	}
	failThresh, _ := cfg["failure_threshold"].(int)
	if failThresh <= 0 {
		failThresh = 2
	}
	halfOpenProbes, _ := cfg["half_open_probes"].(int)
	if halfOpenProbes <= 0 {
		halfOpenProbes = 1
	}

	localRoutes := make(map[string][]CatalogCandidate)
	if rawRoutes, ok := cfg["routes"].(map[string]any); ok && len(rawRoutes) > 0 {
		routesBytes, err := json.Marshal(rawRoutes)
		if err != nil {
			return nil, fmt.Errorf("marshal routes: %w", err)
		}
		var parsed map[string][]CatalogCandidate
		if err := json.Unmarshal(routesBytes, &parsed); err != nil {
			return nil, fmt.Errorf("parse routes: %w", err)
		}
		for lm, list := range parsed {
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
					return nil, fmt.Errorf("route %q candidate requires model, channel, and endpoint_url", lm)
				}
			}
			localRoutes[lm] = list
		}
	}

	if len(localRoutes) == 0 && len(deps.ModelCatalog) == 0 {
		return nil, fmt.Errorf("router_catalog requires global model_catalog entries or local routes")
	}

	return &RouterCatalog{
		id:          id,
		strategy:    strategy,
		localRoutes: localRoutes,
		breaker:     health.NewCircuitBreaker(failThresh, time.Duration(cooldownSec)*time.Second, halfOpenProbes),
	}, nil
}

func (rc *RouterCatalog) Descriptor() core.ComponentDescriptor {
	return RouterCatalogDescriptor()
}

func (rc *RouterCatalog) Register(r kernel.Registrar) {
	r.BeforeUpstreamAttempt(rc.beforeAttempt)
	r.OnUpstreamAttemptEnd(rc.onAttemptEnd)
}

func (rc *RouterCatalog) candidatesForModel(actx *kernel.AttemptContext, logicalModel string) []CatalogCandidate {
	var merged []CatalogCandidate
	for _, entry := range actx.ModelCatalog() {
		if entry.LogicalModel != logicalModel {
			continue
		}
		cand := CatalogCandidate{
			Model:           entry.Model,
			Channel:         entry.Channel,
			Provider:        entry.Provider,
			EndpointURL:     entry.EndpointURL,
			CredentialRef:   entry.CredentialRef,
			AuthHeader:      entry.AuthHeader,
			AuthPrefix:      entry.AuthPrefix,
			AllowPrivate:    entry.AllowPrivate,
			Priority:        entry.Priority,
			Weight:          entry.Weight,
			CostPer1KTokens: entry.CostPer1KTokens,
		}
		if cand.Provider == "" {
			cand.Provider = "openai"
		}
		if cand.Weight <= 0 {
			cand.Weight = 1
		}
		merged = append(merged, cand)
	}
	for _, cand := range rc.localRoutes[logicalModel] {
		replaced := false
		for i := range merged {
			if merged[i].Model == cand.Model && merged[i].Channel == cand.Channel {
				merged[i] = cand
				replaced = true
				break
			}
		}
		if !replaced {
			merged = append(merged, cand)
		}
	}
	return merged
}

func (rc *RouterCatalog) beforeAttempt(actx *kernel.AttemptContext) kernel.Action {
	req := actx.Request().LogicalRequest()
	if req == nil {
		return kernel.Reject(core.NewError(core.CodeInvalidRequest, core.SourceComponent, "missing logical request", false))
	}

	candidates := rc.candidatesForModel(actx, req.Model)
	if len(candidates) == 0 && req.Model != "*" {
		candidates = rc.candidatesForModel(actx, "*")
	}
	if len(candidates) == 0 {
		return kernel.Reject(core.NewError(core.CodeTargetMissing, core.SourceComponent, fmt.Sprintf("no route found for logical model %q", req.Model), false))
	}

	id := actx.Request().Identity()
	st := actx.Request().ComponentState(rc.id)
	tried, _ := st["tried_channels"].(map[string]bool)
	if tried == nil {
		tried = make(map[string]bool)
		st["tried_channels"] = tried
	}

	var authorized []CatalogCandidate
	var healthy []CatalogCandidate
	for _, c := range candidates {
		if !id.AllowsModel(c.Model) || !id.AllowsChannel(c.Channel) {
			continue
		}
		authorized = append(authorized, c)
		if !tried[c.Channel] && rc.breaker.Allow(c.Channel) {
			healthy = append(healthy, c)
		}
	}

	if len(authorized) == 0 {
		return kernel.Reject(core.NewError(core.CodeModelUnauthorized, core.SourceComponent, fmt.Sprintf("tenant %q not authorized for any candidate of %q", id.TenantID, req.Model), false))
	}

	pool := healthy
	if len(pool) == 0 {
		// Fall back to already-tried channels only if their circuit is not Open (allows retrying a single-channel route).
		for _, c := range authorized {
			if rc.breaker.State(c.Channel) != health.StateOpen {
				pool = append(pool, c)
			}
		}
		if len(pool) == 0 {
			return kernel.Reject(core.NewError(core.CodeServiceUnavailable, core.SourceComponent, "all upstream channels exhausted or circuit open", true))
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
		AuthHeader:             chosen.AuthHeader,
		AuthPrefix:             chosen.AuthPrefix,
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
		rc.breaker.RecordSuccess(target.Channel)
		return kernel.Continue()
	}

	err := actx.Error()
	if err != nil && err.Retryable {
		rc.breaker.RecordFailure(target.Channel)
		return kernel.SuggestRetry("retryable upstream error; catalog router suggests fallback")
	}
	return kernel.Continue()
}
