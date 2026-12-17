package main

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	sdk "llm-gateway/pkg/componentsdk"
)

type canaryConfig struct {
	mode                     string
	strategy                 string
	sourceModel              string
	baselineTarget           string
	canaryTarget             string
	canaryPercent            float64
	rolloutState             string
	managedByController      bool
	releaseID                string
	requiredRequests         int
	stateSyncInterval        time.Duration
	excludeTenants           map[string]bool
	excludeGroups            map[string]bool
	excludeUsers             map[string]bool
	excludeKeys              map[string]bool
	targetTenants            map[string]bool
	targetGroups             map[string]bool
	targetUsers              map[string]bool
	targetKeys               map[string]bool
	trustedCanaryHeader      string
	trustedCanaryHeaderValue string
	trustedCanaryRoles       map[string]bool
	stickyBy                 string
	stickyHeader             string
}

type canaryRouter struct {
	mu           sync.RWMutex
	cfg          canaryConfig
	totalHit     atomic.Int64
	canary       atomic.Int64
	lastSyncNs   atomic.Int64
	syncInFlight atomic.Bool
}

func parseStringSet(raw any, defaults ...string) map[string]bool {
	out := make(map[string]bool)
	switch v := raw.(type) {
	case []any:
		for _, item := range v {
			if s := strings.TrimSpace(fmt.Sprint(item)); s != "" {
				out[s] = true
			}
		}
	case []string:
		for _, item := range v {
			if s := strings.TrimSpace(item); s != "" {
				out[s] = true
			}
		}
	}
	if len(out) == 0 && len(defaults) > 0 {
		for _, d := range defaults {
			if s := strings.TrimSpace(d); s != "" {
				out[s] = true
			}
		}
	}
	return out
}

func strOr(m map[string]any, k, def string) string {
	if m == nil {
		return def
	}
	if v, ok := m[k].(string); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return def
}

func floatOr(m map[string]any, k string, def float64) float64 {
	if m == nil {
		return def
	}
	switch v := m[k].(type) {
	case float64:
		return v
	case float32:
		return float64(v)
	case int:
		return float64(v)
	case int64:
		return float64(v)
	}
	return def
}

func intOr(m map[string]any, k string, def int) int {
	return int(math.Round(floatOr(m, k, float64(def))))
}

func boolOr(m map[string]any, k string, def bool) bool {
	if m == nil {
		return def
	}
	if b, ok := m[k].(bool); ok {
		return b
	}
	return def
}

func newCanaryRouter(instanceID string, rawCfg map[string]any) (sdk.Component, error) {
	mode := strOr(rawCfg, "mode", "model")
	if mode != "model" && mode != "channel" {
		return nil, fmt.Errorf("invalid canary mode %q", mode)
	}
	pct := floatOr(rawCfg, "canary_percent", 20)
	if pct < 0 {
		pct = 0
	}
	if pct > 100 {
		pct = 100
	}
	reqReqs := intOr(rawCfg, "required_requests", 50)
	if reqReqs < 1 {
		reqReqs = 50
	}
	syncMs := intOr(rawCfg, "state_sync_interval_ms", 1000)
	if syncMs < 100 {
		syncMs = 100
	}
	exTenants := parseStringSet(rawCfg["exclude_tenants"])
	exGroups := parseStringSet(rawCfg["exclude_groups"])
	exUsers := parseStringSet(rawCfg["exclude_users"])
	exKeys := parseStringSet(rawCfg["exclude_keys"])
	tgTenants := parseStringSet(rawCfg["target_tenants"])
	tgGroups := parseStringSet(rawCfg["target_groups"])
	tgUsers := parseStringSet(rawCfg["target_users"])
	tgKeys := parseStringSet(rawCfg["target_keys"])
	hdrName := strOr(rawCfg, "trusted_canary_header", "")

	// Backward compatibility: if strategy is omitted on older configs, infer hybrid when targeting/header configured, else percentage.
	strategy := strOr(rawCfg, "strategy", "")
	if strategy == "" {
		if len(tgTenants)+len(tgGroups)+len(tgUsers)+len(tgKeys) > 0 || hdrName != "" {
			strategy = "hybrid"
		} else {
			strategy = "percentage"
		}
	}
	switch strategy {
	case "percentage", "audience", "header", "hybrid":
	default:
		return nil, fmt.Errorf("invalid canary strategy %q", strategy)
	}

	return &canaryRouter{
		cfg: canaryConfig{
			mode:                     mode,
			strategy:                 strategy,
			sourceModel:              strOr(rawCfg, "source_model", ""),
			baselineTarget:           strOr(rawCfg, "baseline_target", "gpt-4o-mini"),
			canaryTarget:             strOr(rawCfg, "canary_target", "gpt-4o-canary"),
			canaryPercent:            pct,
			rolloutState:             strOr(rawCfg, "rollout_state", "validating"),
			managedByController:      boolOr(rawCfg, "managed_by_controller", false),
			releaseID:                strOr(rawCfg, "release_id", "rel-canary-001"),
			requiredRequests:         reqReqs,
			stateSyncInterval:        time.Duration(syncMs) * time.Millisecond,
			excludeTenants:           exTenants,
			excludeGroups:            exGroups,
			excludeUsers:             exUsers,
			excludeKeys:              exKeys,
			targetTenants:            tgTenants,
			targetGroups:             tgGroups,
			targetUsers:              tgUsers,
			targetKeys:               tgKeys,
			trustedCanaryHeader:      hdrName,
			trustedCanaryHeaderValue: strOr(rawCfg, "trusted_canary_header_value", "true"),
			trustedCanaryRoles:       parseStringSet(rawCfg["trusted_canary_roles"], "platform_admin", "tenant_admin"),
			stickyBy:                 strOr(rawCfg, "sticky_by", "session"),
			stickyHeader:             strOr(rawCfg, "sticky_header", "X-Session-Id"),
		},
	}, nil
}

func (c *canaryRouter) matchesSourceModel(logicalModel string) bool {
	c.mu.RLock()
	src := c.cfg.sourceModel
	c.mu.RUnlock()
	return src == "" || src == "*" || src == logicalModel
}

func (c *canaryRouter) evaluate(ctx *sdk.HookContext) (cohort, outcome, chosenTarget, reason string) {
	id := ctx.Identity()
	c.mu.RLock()
	cfg := c.cfg
	c.mu.RUnlock()

	// Semantic distinction: rolled_back forces 0% baseline; completed forces 100% canary;
	// paused freezes weight progression while continuing to serve the active canary_percent!
	if cfg.rolloutState == "rolled_back" {
		return "baseline", "rollback_fallback", cfg.baselineTarget, "rollout_rolled_back"
	}
	if cfg.rolloutState == "completed" {
		return "canary", "routed", cfg.canaryTarget, "rollout_completed"
	}

	outOutcome := "routed"
	if cfg.rolloutState == "paused" {
		outOutcome = "paused_hold"
	}

	// 1. Exclude rules (Pinned Baseline; applies to percentage, audience, hybrid)
	if cfg.strategy != "header" {
		if (id.TenantID != "" && cfg.excludeTenants[id.TenantID]) ||
			(id.SubjectID != "" && cfg.excludeUsers[id.SubjectID]) ||
			(id.APIKeyID != "" && cfg.excludeKeys[id.APIKeyID]) {
			return "baseline", "excluded", cfg.baselineTarget, "exclude_rule"
		}
		for _, g := range id.GroupIDs {
			if cfg.excludeGroups[g] {
				return "baseline", "excluded", cfg.baselineTarget, "exclude_group:" + g
			}
		}
	}

	// 2. Allowlist targeting (Pinned Canary; active ONLY for audience & hybrid strategies)
	if cfg.strategy == "audience" || cfg.strategy == "hybrid" {
		if (id.TenantID != "" && cfg.targetTenants[id.TenantID]) ||
			(id.SubjectID != "" && cfg.targetUsers[id.SubjectID]) ||
			(id.APIKeyID != "" && cfg.targetKeys[id.APIKeyID]) {
			return "canary", outOutcome, cfg.canaryTarget, "target_rule"
		}
		for _, g := range id.GroupIDs {
			if cfg.targetGroups[g] {
				return "canary", outOutcome, cfg.canaryTarget, "target_group:" + g
			}
		}
	}

	// 3. Trusted Header routing (strictly role-gated; active ONLY for header & hybrid strategies)
	if (cfg.strategy == "header" || cfg.strategy == "hybrid") && cfg.trustedCanaryHeader != "" && cfg.trustedCanaryRoles[id.Role] {
		hv, _ := ctx.GetRequestState("trusted_header_val")
		if s, _ := hv.(string); s != "" {
			if strings.EqualFold(s, cfg.trustedCanaryHeaderValue) {
				return "canary", outOutcome, cfg.canaryTarget, "trusted_header"
			}
		} else if ctx.Hook() == sdk.H02OnRequestReady {
			s := strings.TrimSpace(ctx.RequestHeaders().Get(cfg.trustedCanaryHeader))
			if s != "" && strings.EqualFold(s, cfg.trustedCanaryHeaderValue) {
				return "canary", outOutcome, cfg.canaryTarget, "trusted_header"
			}
		}
	}

	// Pure audience or pure header modes do NOT fall through to percentage split
	if cfg.strategy == "audience" || cfg.strategy == "header" {
		return "baseline", outOutcome, cfg.baselineTarget, "strategy_" + cfg.strategy + "_miss"
	}

	// 4. Basis-point monotonic deterministic hash [0, 10000) -> supports 0.01% increments (percentage & hybrid)
	seed := ctx.RequestID()
	switch cfg.stickyBy {
	case "user":
		if id.SubjectID != "" {
			seed = id.TenantID + ":" + id.SubjectID
		}
	case "session":
		if sid, ok := ctx.GetRequestState("session_id"); ok {
			if s, _ := sid.(string); strings.TrimSpace(s) != "" {
				seed = id.TenantID + ":" + strings.TrimSpace(s)
				break
			}
		}
		if ctx.Hook() == sdk.H02OnRequestReady {
			if sid := strings.TrimSpace(ctx.RequestHeaders().Get(cfg.stickyHeader)); sid != "" {
				seed = id.TenantID + ":" + sid
				break
			}
		}
		if id.SubjectID != "" {
			seed = id.TenantID + ":" + id.SubjectID
		}
	}
	sum := sha256.Sum256([]byte(seed))
	bucket := int(binary.BigEndian.Uint64(sum[:8]) % 10000)
	threshold := int(math.Round(cfg.canaryPercent * 100))
	if bucket < threshold {
		return "canary", outOutcome, cfg.canaryTarget, fmt.Sprintf("hash_bps_%d_lt_%d", bucket, threshold)
	}
	return "baseline", outOutcome, cfg.baselineTarget, fmt.Sprintf("hash_bps_%d_ge_%d", bucket, threshold)
}

func (c *canaryRouter) recordRoutingTelemetry(ctx *sdk.HookContext, cohort, outcome, target, reason string) {
	tot := c.totalHit.Add(1)
	var can int64
	if cohort == "canary" {
		can = c.canary.Add(1)
	} else {
		can = c.canary.Load()
	}
	obsPct := 0.0
	if tot > 0 {
		obsPct = (float64(can) / float64(tot)) * 100.0
	}
	ctx.Metrics.Counter("canary_requests_total").With("cohort", cohort, "outcome", outcome).Add(1)
	ctx.Metrics.Gauge("observed_canary_percent").Set(obsPct)
	ctx.SetRequestState("matched", true)
	ctx.SetRequestState("cohort", cohort)
	ctx.Log.Info("canary routing decision", "cohort", cohort, "outcome", outcome, "target", target, "reason", reason)
}

func (c *canaryRouter) maybeSyncState(ctx *sdk.HookContext, force bool) {
	c.mu.RLock()
	cfg := c.cfg
	c.mu.RUnlock()
	if cfg.managedByController {
		return
	}
	nowNs := time.Now().UnixNano()
	last := c.lastSyncNs.Load()
	if !force && last > 0 && time.Duration(nowNs-last) < cfg.stateSyncInterval {
		return
	}
	if !c.syncInFlight.CompareAndSwap(false, true) {
		return
	}
	defer c.syncInFlight.Store(false)

	tot := c.totalHit.Load()
	can := c.canary.Load()
	status := cfg.rolloutState
	if status == "validating" && int(tot) >= cfg.requiredRequests {
		status = "completed"
	}
	s1, s2, s3 := "succeeded", "running", "pending"
	switch status {
	case "completed":
		s2, s3 = "succeeded", "succeeded"
	case "paused":
		s2 = "pending"
	case "rolled_back":
		s2, s3 = "failed", "skipped"
	}
	payload := map[string]any{
		"status": status,
		"validation_progress": map[string]any{
			"current": float64(tot),
			"total":   float64(cfg.requiredRequests),
			"unit":    "req",
		},
		"steps": []map[string]any{
			{"id": "step_config", "label": "配置策略校验与定向规则对齐", "status": s1},
			{"id": "step_validate", "label": fmt.Sprintf("灰度流量放量验证 (%.2f%%)", cfg.canaryPercent), "status": s2},
			{"id": "step_promote", "label": "全量切流 / 完成发布", "status": s3},
		},
		"canary_hits":    float64(can),
		"total_hits":     float64(tot),
		"guardrail_note": "worker throttled local sync active",
	}

	for attempt := 0; attempt < 2; attempt++ {
		snap, err := ctx.State.Get("release_view")
		if err != nil {
			return
		}
		_, cerr := ctx.State.CompareAndSet("release_view", snap.Revision, cfg.releaseID, "v1", payload)
		if cerr == nil {
			c.lastSyncNs.Store(time.Now().UnixNano())
			return
		}
		if !errors.Is(cerr, sdk.ErrStateRevisionConflict) {
			return
		}
	}
}

func (c *canaryRouter) Register(r sdk.Registrar) {
	// H02 (OnRequestReady): Always cache sticky/trusted headers for H03 channel mode, and rewrite LogicalModel when mode=="model".
	r.OnRequestReadyWith(func(ctx *sdk.HookContext) sdk.Action {
		if !c.matchesSourceModel(ctx.LogicalModel()) {
			return sdk.Continue()
		}
		c.mu.RLock()
		cfg := c.cfg
		c.mu.RUnlock()

		hdrs := ctx.RequestHeaders()
		if sid := strings.TrimSpace(hdrs.Get(cfg.stickyHeader)); sid != "" {
			ctx.SetRequestState("session_id", sid)
		}
		if cfg.trustedCanaryHeader != "" {
			if tv := strings.TrimSpace(hdrs.Get(cfg.trustedCanaryHeader)); tv != "" {
				ctx.SetRequestState("trusted_header_val", tv)
			}
		}
		if cfg.mode != "model" {
			return sdk.Continue()
		}

		sp := ctx.Trace.Start("canary.evaluate_model", "mode", "model")
		cohort, outcome, target, reason := c.evaluate(ctx)
		ctx.SetLogicalModel(target)
		sp.SetAttr("cohort", cohort)
		sp.SetAttr("reason", reason)
		sp.End()

		c.recordRoutingTelemetry(ctx, cohort, outcome, target, reason)
		return sdk.Continue()
	}, sdk.WithFields(sdk.FieldRequestHeaders, sdk.FieldLogicalModel))

	// H03 (BeforeUpstreamAttempt): Channel-mode routing resolves strictly through Master ModelCatalog.
	r.BeforeUpstreamAttemptWith(func(ctx *sdk.HookContext) sdk.Action {
		if !c.matchesSourceModel(ctx.LogicalModel()) {
			return sdk.Continue()
		}
		c.mu.RLock()
		mode := c.cfg.mode
		c.mu.RUnlock()
		if mode != "channel" {
			return sdk.Continue()
		}

		sp := ctx.Trace.Start("canary.evaluate_channel", "mode", "channel")
		cohort, outcome, channelTarget, reason := c.evaluate(ctx)
		cur, _ := ctx.Target()
		model := ctx.LogicalModel()
		if cur != nil && cur.LogicalModel != "" {
			model = cur.LogicalModel
		}
		ctx.SetTarget(sdk.Target{LogicalModel: model, Channel: channelTarget})
		sp.SetAttr("cohort", cohort)
		sp.SetAttr("channel", channelTarget)
		sp.End()

		c.recordRoutingTelemetry(ctx, cohort, outcome, channelTarget, reason)
		return sdk.Continue()
	}, sdk.WithFields(sdk.FieldLogicalModel, sdk.FieldTarget))

	// H06 (OnUpstreamAttemptEnd): Observe real upstream outcome, latency, tokens, and throttled State sync.
	r.OnUpstreamAttemptEndWith(func(ctx *sdk.HookContext) sdk.Action {
		if matched, _ := ctx.GetRequestState("matched"); matched != true {
			return sdk.Continue()
		}
		cohortAny, _ := ctx.GetRequestState("cohort")
		cohort, _ := cohortAny.(string)
		if cohort == "" {
			cohort = "baseline"
		}

		outcome := "ok"
		if ctx.AttemptErrorCode() != "" || (ctx.AttemptOutcome() != "" && ctx.AttemptOutcome() != "success" && ctx.AttemptOutcome() != "ok") {
			outcome = "error"
		}
		sp := ctx.Trace.Start("canary.upstream_observe", "cohort", cohort, "outcome", outcome)
		ctx.Metrics.Counter("canary_upstream_requests_total").With("cohort", cohort, "outcome", outcome).Add(1)
		elapsed := float64(ctx.ElapsedMillis())
		if elapsed < 0 {
			elapsed = 0
		}
		ctx.Metrics.Histogram("canary_upstream_latency_ms", 10, 50, 100, 250, 500, 1000, 2500, 5000).With("cohort", cohort).Observe(elapsed)
		if u := ctx.AttemptUsage(); u != nil {
			if u.PromptTokens > 0 {
				ctx.Metrics.Counter("canary_tokens_total").With("cohort", cohort, "kind", "prompt").Add(float64(u.PromptTokens))
			}
			if u.CompletionTokens > 0 {
				ctx.Metrics.Counter("canary_tokens_total").With("cohort", cohort, "kind", "completion").Add(float64(u.CompletionTokens))
			}
		}
		sp.End()

		// Only trigger synchronous CAS outside hot loop: first request or threshold crossing, else interval-throttled.
		tot := c.totalHit.Load()
		c.mu.RLock()
		reqReqs := int64(c.cfg.requiredRequests)
		c.mu.RUnlock()
		force := tot == 1 || tot == reqReqs
		c.maybeSyncState(ctx, force)
		return sdk.Continue()
	}, sdk.WithFields(sdk.FieldAttemptOutcome, sdk.FieldAttemptUsage, sdk.FieldElapsedTime))
}

var componentVersion = "1.0.0"

func main() {
	sdk.Serve(sdk.ComponentSpec{
		ID:                   "canary_router_worker",
		Version:              componentVersion,
		Description:          "Production model/channel canary rollout router powered by v1.4/v1.5 SDK",
		Services:             []string{"inc_metric", "telemetry_batch", "scoped_state"},
		RequiredCapabilities: []string{"telemetry_batch@1", "scoped_state@1"},
		Factory:              newCanaryRouter,
	})
}
