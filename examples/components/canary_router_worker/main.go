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

	sdk "github.com/lelin1997/llm_gateway/pkg/componentsdk"
)

type canaryRule struct {
	ruleID                   string
	mode                     string
	strategy                 string
	sourceModel              string
	baselineTarget           string // Empty for rules[] -> pass-through default route; populated only for legacy flat configs.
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

	totalHit atomic.Int64
	canary   atomic.Int64
}

type canaryRouter struct {
	mu           sync.RWMutex
	rules        []*canaryRule
	exactRules   map[string]*canaryRule
	wildcardRule *canaryRule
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

func parseRule(rawCfg map[string]any, idx int, legacyRoot bool) (*canaryRule, error) {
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

	// Backward compatibility: infer hybrid when targeting/header configured and strategy omitted.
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

	sourceModel := strOr(rawCfg, "source_model", "")
	ruleID := strOr(rawCfg, "id", "")
	if ruleID == "" {
		if sourceModel != "" && sourceModel != "*" {
			ruleID = sourceModel
		} else {
			ruleID = fmt.Sprintf("rule-%d", idx+1)
		}
	}

	defaultBaseline := ""
	if legacyRoot {
		defaultBaseline = "gpt-4o-mini"
	}

	return &canaryRule{
		ruleID:                   ruleID,
		mode:                     mode,
		strategy:                 strategy,
		sourceModel:              sourceModel,
		baselineTarget:           strOr(rawCfg, "baseline_target", defaultBaseline),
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
	}, nil
}

func newCanaryRouter(instanceID string, rawCfg map[string]any) (sdk.Component, error) {
	var parsed []*canaryRule
	exact := make(map[string]*canaryRule)
	var wildcard *canaryRule

	if rawRules, ok := rawCfg["rules"].([]any); ok && len(rawRules) > 0 {
		for i, item := range rawRules {
			rm, ok := item.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("rules[%d]: expected object", i)
			}
			r, err := parseRule(rm, i, false)
			if err != nil {
				return nil, fmt.Errorf("rules[%d]: %w", i, err)
			}
			parsed = append(parsed, r)
			if r.sourceModel == "" || r.sourceModel == "*" {
				if wildcard == nil {
					wildcard = r
				}
			} else if _, dup := exact[r.sourceModel]; !dup {
				exact[r.sourceModel] = r
			}
		}
	} else {
		// Legacy flat single-rule configuration support.
		r, err := parseRule(rawCfg, 0, true)
		if err != nil {
			return nil, err
		}
		parsed = []*canaryRule{r}
		if r.sourceModel == "" || r.sourceModel == "*" {
			wildcard = r
		} else {
			exact[r.sourceModel] = r
		}
	}

	return &canaryRouter{
		rules:        parsed,
		exactRules:   exact,
		wildcardRule: wildcard,
	}, nil
}

func (c *canaryRouter) matchRule(logicalModel string) *canaryRule {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if r, ok := c.exactRules[logicalModel]; ok {
		return r
	}
	return c.wildcardRule
}

func (c *canaryRouter) ruleByID(ruleID string) *canaryRule {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, r := range c.rules {
		if r.ruleID == ruleID {
			return r
		}
	}
	if len(c.rules) > 0 {
		return c.rules[0]
	}
	return nil
}

func evaluateRule(ctx *sdk.HookContext, rule *canaryRule) (cohort, outcome, chosenTarget, reason string) {
	id := ctx.Identity()

	// rolled_back -> 0% baseline; completed -> 100% canary; paused -> freezes rollout progression while honoring canaryPercent.
	if rule.rolloutState == "rolled_back" {
		return "baseline", "rollback_fallback", rule.baselineTarget, "rollout_rolled_back"
	}
	if rule.rolloutState == "completed" {
		return "canary", "routed", rule.canaryTarget, "rollout_completed"
	}

	outOutcome := "routed"
	if rule.rolloutState == "paused" {
		outOutcome = "paused_hold"
	}

	// 1. Exclude rules (Pinned Baseline/Default; applies to percentage, audience, hybrid)
	if rule.strategy != "header" {
		if (id.TenantID != "" && rule.excludeTenants[id.TenantID]) ||
			(id.SubjectID != "" && rule.excludeUsers[id.SubjectID]) ||
			(id.APIKeyID != "" && rule.excludeKeys[id.APIKeyID]) {
			return "baseline", "excluded", rule.baselineTarget, "exclude_rule"
		}
		for _, g := range id.GroupIDs {
			if rule.excludeGroups[g] {
				return "baseline", "excluded", rule.baselineTarget, "exclude_group:" + g
			}
		}
	}

	// 2. Allowlist targeting (Pinned Canary; active ONLY for audience & hybrid)
	if rule.strategy == "audience" || rule.strategy == "hybrid" {
		if (id.TenantID != "" && rule.targetTenants[id.TenantID]) ||
			(id.SubjectID != "" && rule.targetUsers[id.SubjectID]) ||
			(id.APIKeyID != "" && rule.targetKeys[id.APIKeyID]) {
			return "canary", outOutcome, rule.canaryTarget, "target_rule"
		}
		for _, g := range id.GroupIDs {
			if rule.targetGroups[g] {
				return "canary", outOutcome, rule.canaryTarget, "target_group:" + g
			}
		}
	}

	// 3. Trusted Header routing (strictly role-gated; active ONLY for header & hybrid)
	if (rule.strategy == "header" || rule.strategy == "hybrid") && rule.trustedCanaryHeader != "" && rule.trustedCanaryRoles[id.Role] {
		hv, _ := ctx.GetRequestState("trusted_header_val")
		if s, _ := hv.(string); s != "" {
			if strings.EqualFold(s, rule.trustedCanaryHeaderValue) {
				return "canary", outOutcome, rule.canaryTarget, "trusted_header"
			}
		} else if ctx.Hook() == sdk.H02OnRequestReady {
			s := strings.TrimSpace(ctx.RequestHeaders().Get(rule.trustedCanaryHeader))
			if s != "" && strings.EqualFold(s, rule.trustedCanaryHeaderValue) {
				return "canary", outOutcome, rule.canaryTarget, "trusted_header"
			}
		}
	}

	// Pure audience or pure header modes do NOT fall through to percentage split
	if rule.strategy == "audience" || rule.strategy == "header" {
		return "baseline", outOutcome, rule.baselineTarget, "strategy_" + rule.strategy + "_miss"
	}

	// 4. Basis-point monotonic deterministic hash [0, 10000) scoped per ruleID + sticky seed
	seed := ctx.RequestID()
	switch rule.stickyBy {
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
			if sid := strings.TrimSpace(ctx.RequestHeaders().Get(rule.stickyHeader)); sid != "" {
				seed = id.TenantID + ":" + sid
				break
			}
		}
		if id.SubjectID != "" {
			seed = id.TenantID + ":" + id.SubjectID
		}
	}
	sum := sha256.Sum256([]byte(rule.ruleID + ":" + seed))
	bucket := int(binary.BigEndian.Uint64(sum[:8]) % 10000)
	threshold := int(math.Round(rule.canaryPercent * 100))
	if bucket < threshold {
		return "canary", outOutcome, rule.canaryTarget, fmt.Sprintf("hash_bps_%d_lt_%d", bucket, threshold)
	}
	return "baseline", outOutcome, rule.baselineTarget, fmt.Sprintf("hash_bps_%d_ge_%d", bucket, threshold)
}

func (c *canaryRouter) recordRoutingTelemetry(ctx *sdk.HookContext, rule *canaryRule, cohort, outcome, target, reason string) {
	tot := c.totalHit.Add(1)
	var can int64
	if cohort == "canary" {
		can = c.canary.Add(1)
		rule.canary.Add(1)
	} else {
		can = c.canary.Load()
	}
	rule.totalHit.Add(1)

	obsPct := 0.0
	if tot > 0 {
		obsPct = (float64(can) / float64(tot)) * 100.0
	}
	ctx.Metrics.Counter("canary_requests_total").With("rule", rule.ruleID, "cohort", cohort, "outcome", outcome).Add(1)
	ctx.Metrics.Gauge("observed_canary_percent").Set(obsPct)
	ctx.SetRequestState("matched", true)
	ctx.SetRequestState("rule_id", rule.ruleID)
	ctx.SetRequestState("cohort", cohort)
	targetDesc := target
	if targetDesc == "" {
		targetDesc = "pass_through_default"
	}
	ctx.Log.Info("canary routing decision", "rule", rule.ruleID, "cohort", cohort, "outcome", outcome, "target", targetDesc, "reason", reason)
}

func (c *canaryRouter) maybeSyncState(ctx *sdk.HookContext, rule *canaryRule, force bool) {
	if rule == nil || rule.managedByController {
		return
	}
	nowNs := time.Now().UnixNano()
	last := c.lastSyncNs.Load()
	if !force && last > 0 && time.Duration(nowNs-last) < rule.stateSyncInterval {
		return
	}
	if !c.syncInFlight.CompareAndSwap(false, true) {
		return
	}
	defer c.syncInFlight.Store(false)

	tot := rule.totalHit.Load()
	can := rule.canary.Load()
	status := rule.rolloutState
	if status == "validating" && int(tot) >= rule.requiredRequests {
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
			"total":   float64(rule.requiredRequests),
			"unit":    "req",
		},
		"steps": []map[string]any{
			{"id": "step_config", "label": fmt.Sprintf("策略校验 (%s)", rule.ruleID), "status": s1},
			{"id": "step_validate", "label": fmt.Sprintf("灰度流量放量验证 (%.2f%%)", rule.canaryPercent), "status": s2},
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
		_, cerr := ctx.State.CompareAndSet("release_view", snap.Revision, rule.releaseID, "v1", payload)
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
	// H02 (OnRequestReady): Cache headers & rewrite LogicalModel on match when mode=="model" and target!="" (pass-through otherwise).
	r.OnRequestReadyWith(func(ctx *sdk.HookContext) sdk.Action {
		rule := c.matchRule(ctx.LogicalModel())
		if rule == nil {
			return sdk.Continue()
		}

		hdrs := ctx.RequestHeaders()
		if sid := strings.TrimSpace(hdrs.Get(rule.stickyHeader)); sid != "" {
			ctx.SetRequestState("session_id", sid)
		}
		if rule.trustedCanaryHeader != "" {
			if tv := strings.TrimSpace(hdrs.Get(rule.trustedCanaryHeader)); tv != "" {
				ctx.SetRequestState("trusted_header_val", tv)
			}
		}
		if rule.mode != "model" {
			return sdk.Continue()
		}

		sp := ctx.Trace.Start("canary.evaluate_model", "mode", "model", "rule", rule.ruleID)
		cohort, outcome, target, reason := evaluateRule(ctx, rule)
		if target != "" {
			ctx.SetLogicalModel(target)
		}
		sp.SetAttr("cohort", cohort)
		sp.SetAttr("reason", reason)
		sp.End()

		c.recordRoutingTelemetry(ctx, rule, cohort, outcome, target, reason)
		return sdk.Continue()
	}, sdk.WithFields(sdk.FieldRequestHeaders, sdk.FieldLogicalModel))

	// H03 (BeforeUpstreamAttempt): Channel-mode routing overrides Target.Channel ONLY when target != "" (pass-through otherwise).
	r.BeforeUpstreamAttemptWith(func(ctx *sdk.HookContext) sdk.Action {
		rule := c.matchRule(ctx.LogicalModel())
		if rule == nil || rule.mode != "channel" {
			return sdk.Continue()
		}

		sp := ctx.Trace.Start("canary.evaluate_channel", "mode", "channel", "rule", rule.ruleID)
		cohort, outcome, channelTarget, reason := evaluateRule(ctx, rule)
		if channelTarget != "" {
			cur, _ := ctx.Target()
			model := ctx.LogicalModel()
			if cur != nil && cur.LogicalModel != "" {
				model = cur.LogicalModel
			}
			ctx.SetTarget(sdk.Target{LogicalModel: model, Channel: channelTarget})
		}
		sp.SetAttr("cohort", cohort)
		if channelTarget != "" {
			sp.SetAttr("channel", channelTarget)
		}
		sp.End()

		c.recordRoutingTelemetry(ctx, rule, cohort, outcome, channelTarget, reason)
		return sdk.Continue()
	}, sdk.WithFields(sdk.FieldLogicalModel, sdk.FieldTarget))

	// H06 (OnUpstreamAttemptEnd): Observe real upstream outcome, latency, tokens, and throttled State sync scoped per rule.
	r.OnUpstreamAttemptEndWith(func(ctx *sdk.HookContext) sdk.Action {
		if matched, _ := ctx.GetRequestState("matched"); matched != true {
			return sdk.Continue()
		}
		ruleIDAny, _ := ctx.GetRequestState("rule_id")
		ruleID, _ := ruleIDAny.(string)
		rule := c.ruleByID(ruleID)
		if ruleID == "" && rule != nil {
			ruleID = rule.ruleID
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
		sp := ctx.Trace.Start("canary.upstream_observe", "rule", ruleID, "cohort", cohort, "outcome", outcome)
		ctx.Metrics.Counter("canary_upstream_requests_total").With("rule", ruleID, "cohort", cohort, "outcome", outcome).Add(1)
		elapsed := float64(ctx.ElapsedMillis())
		if elapsed < 0 {
			elapsed = 0
		}
		ctx.Metrics.Histogram("canary_upstream_latency_ms", 10, 50, 100, 250, 500, 1000, 2500, 5000).With("rule", ruleID, "cohort", cohort).Observe(elapsed)
		if u := ctx.AttemptUsage(); u != nil {
			if u.PromptTokens > 0 {
				ctx.Metrics.Counter("canary_tokens_total").With("rule", ruleID, "cohort", cohort, "kind", "prompt").Add(float64(u.PromptTokens))
			}
			if u.CompletionTokens > 0 {
				ctx.Metrics.Counter("canary_tokens_total").With("rule", ruleID, "cohort", cohort, "kind", "completion").Add(float64(u.CompletionTokens))
			}
		}
		sp.End()

		if rule != nil {
			tot := rule.totalHit.Load()
			force := tot == 1 || tot == int64(rule.requiredRequests)
			c.maybeSyncState(ctx, rule, force)
		}
		return sdk.Continue()
	}, sdk.WithFields(sdk.FieldAttemptOutcome, sdk.FieldAttemptUsage, sdk.FieldElapsedTime))
}

var componentVersion = "1.0.0"

func main() {
	sdk.Serve(sdk.ComponentSpec{
		ID:                   "canary_router_worker",
		Version:              componentVersion,
		Description:          "多模型渐进灰度路由组件：支持按模型集中配置多条规则、未命中透传默认路由、白名单/染色/粘性哈希分流及自动熔断回滚",
		Services:             []string{"inc_metric", "telemetry_batch", "scoped_state"},
		RequiredCapabilities: []string{"telemetry_batch@1", "scoped_state@1"},
		Factory:              newCanaryRouter,
	})
}
