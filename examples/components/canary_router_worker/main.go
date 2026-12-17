package main

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	sdk "llm-gateway/pkg/componentsdk"
)

type canaryConfig struct {
	mode             string
	baselineTarget   string
	canaryTarget     string
	canaryPercent    int
	rolloutState     string
	releaseID        string
	requiredRequests int
	targetGroups     map[string]bool
	targetUsers      map[string]bool
	excludeUsers     map[string]bool
	stickyBy         string
}

type canaryRouter struct {
	mu       sync.RWMutex
	cfg      canaryConfig
	totalHit atomic.Int64
	canary   atomic.Int64
}

func parseStringSet(raw any) map[string]bool {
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

func intOr(m map[string]any, k string, def int) int {
	if m == nil {
		return def
	}
	switch v := m[k].(type) {
	case int:
		return v
	case int64:
		return int(v)
	case float64:
		return int(v)
	}
	return def
}

func newCanaryRouter(instanceID string, rawCfg map[string]any) (sdk.Component, error) {
	mode := strOr(rawCfg, "mode", "model")
	if mode != "model" && mode != "channel" {
		return nil, fmt.Errorf("invalid canary mode %q", mode)
	}
	pct := intOr(rawCfg, "canary_percent", 20)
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
	return &canaryRouter{
		cfg: canaryConfig{
			mode:             mode,
			baselineTarget:   strOr(rawCfg, "baseline_target", "gpt-4o-mini"),
			canaryTarget:     strOr(rawCfg, "canary_target", "gpt-4o-canary"),
			canaryPercent:    pct,
			rolloutState:     strOr(rawCfg, "rollout_state", "validating"),
			releaseID:        strOr(rawCfg, "release_id", "rel-canary-001"),
			requiredRequests: reqReqs,
			targetGroups:     parseStringSet(rawCfg["target_groups"]),
			targetUsers:      parseStringSet(rawCfg["target_users"]),
			excludeUsers:     parseStringSet(rawCfg["exclude_users"]),
			stickyBy:         strOr(rawCfg, "sticky_by", "session"),
		},
	}, nil
}

func (c *canaryRouter) evaluate(ctx *sdk.HookContext) (cohort, outcome, chosenTarget, reason string) {
	id := ctx.Identity()
	c.mu.RLock()
	cfg := c.cfg
	c.mu.RUnlock()

	if cfg.rolloutState == "paused" || cfg.rolloutState == "rolled_back" {
		return "baseline", "paused_fallback", cfg.baselineTarget, "rollout_" + cfg.rolloutState
	}
	if cfg.rolloutState == "completed" {
		return "canary", "routed", cfg.canaryTarget, "rollout_completed"
	}
	if id.SubjectID != "" && cfg.excludeUsers[id.SubjectID] {
		return "baseline", "excluded", cfg.baselineTarget, "exclude_user"
	}
	if id.SubjectID != "" && cfg.targetUsers[id.SubjectID] {
		return "canary", "routed", cfg.canaryTarget, "target_user"
	}
	for _, g := range id.GroupIDs {
		if cfg.targetGroups[g] {
			return "canary", "routed", cfg.canaryTarget, "target_group:" + g
		}
	}

	// Deterministic sticky hash split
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
		hdrs := ctx.RequestHeaders()
		if sid := strings.TrimSpace(hdrs.Get("X-Session-Id")); sid != "" {
			seed = id.TenantID + ":" + sid
		} else if id.SubjectID != "" {
			seed = id.TenantID + ":" + id.SubjectID
		}
	}
	sum := sha256.Sum256([]byte(seed))
	bucket := int(binary.BigEndian.Uint64(sum[:8]) % 100)
	if bucket < cfg.canaryPercent {
		return "canary", "routed", cfg.canaryTarget, fmt.Sprintf("hash_bucket_%d_lt_%d", bucket, cfg.canaryPercent)
	}
	return "baseline", "routed", cfg.baselineTarget, fmt.Sprintf("hash_bucket_%d_ge_%d", bucket, cfg.canaryPercent)
}

func (c *canaryRouter) syncState(ctx *sdk.HookContext, hitCanary bool) {
	c.mu.RLock()
	cfg := c.cfg
	c.mu.RUnlock()

	for attempt := 0; attempt < 3; attempt++ {
		snap, err := ctx.State.Get("release_view")
		if err != nil {
			ctx.Log.Warn("canary release_view get failed", "err", err.Error())
			return
		}
		var curTotal, curCanary float64
		if snap.Found && snap.Payload != nil {
			if v, ok := snap.Payload["total_hits"].(float64); ok {
				curTotal = v
			}
			if v, ok := snap.Payload["canary_hits"].(float64); ok {
				curCanary = v
			}
		}
		curTotal += 1
		if hitCanary {
			curCanary += 1
		}

		status := cfg.rolloutState
		if status == "validating" && int(curTotal) >= cfg.requiredRequests {
			status = "completed"
		}
		s1 := "succeeded"
		s2 := "running"
		s3 := "pending"
		switch status {
		case "completed":
			s2 = "succeeded"
			s3 = "succeeded"
		case "paused":
			s2 = "pending"
		case "rolled_back":
			s2 = "failed"
			s3 = "skipped"
		}
		payload := map[string]any{
			"status": status,
			"validation_progress": map[string]any{
				"current": curTotal,
				"total":   float64(cfg.requiredRequests),
				"unit":    "req",
			},
			"steps": []map[string]any{
				{"id": "step_config", "label": "配置策略校验与 Group 对齐", "status": s1},
				{"id": "step_validate", "label": fmt.Sprintf("灰度流量放量验证 (%d%%)", cfg.canaryPercent), "status": s2},
				{"id": "step_promote", "label": "全量切流 / 完成发布", "status": s3},
			},
			"canary_hits": curCanary,
			"total_hits":  curTotal,
		}
		_, cerr := ctx.State.CompareAndSet("release_view", snap.Revision, cfg.releaseID, "v1", payload)
		if cerr == nil {
			return
		}
		if !errors.Is(cerr, sdk.ErrStateRevisionConflict) {
			ctx.Log.Warn("canary CompareAndSet failed", "err", cerr.Error())
			return
		}
	}
}

func (c *canaryRouter) Register(r sdk.Registrar) {
	// H02 (OnRequestReady): Model-level canary rewrite uses zero-body SetLogicalModel + logs/trace/metrics/state
	// In channel mode, safely extract X-Session-Id in H02 (where request_headers are allowed) into bounded RequestState.
	r.OnRequestReadyWith(func(ctx *sdk.HookContext) sdk.Action {
		if sid := strings.TrimSpace(ctx.RequestHeaders().Get("X-Session-Id")); sid != "" {
			ctx.SetRequestState("session_id", sid)
		}
		c.mu.RLock()
		mode := c.cfg.mode
		c.mu.RUnlock()
		if mode != "model" {
			return sdk.Continue()
		}
		t0 := time.Now()
		sp := ctx.Trace.Start("canary.evaluate_model", "mode", "model")
		cohort, outcome, target, reason := c.evaluate(ctx)
		ctx.SetLogicalModel(target)
		sp.SetAttr("cohort", cohort)
		sp.SetAttr("reason", reason)

		syncSp := ctx.Trace.Start("canary.state_sync")
		c.syncState(ctx, cohort == "canary")
		syncSp.End()
		sp.End()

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
		elapsedMs := float64(time.Since(t0).Microseconds()) / 1000.0
		ctx.Metrics.Counter("canary_requests_total").With("cohort", cohort, "outcome", outcome).Add(1)
		ctx.Metrics.Gauge("observed_canary_percent").Set(obsPct)
		ctx.Metrics.Histogram("canary_decision_latency_ms", 0.5, 1, 5, 10, 25, 50).Observe(elapsedMs)
		ctx.Log.Info("canary model decision", "cohort", cohort, "target", target, "reason", reason)
		return sdk.Continue()
	}, sdk.WithFields(sdk.FieldRequestHeaders, sdk.FieldLogicalModel))

	// H03 (BeforeUpstreamAttempt): Channel-level canary routing resolves strictly through Master ModelCatalog
	r.BeforeUpstreamAttemptWith(func(ctx *sdk.HookContext) sdk.Action {
		c.mu.RLock()
		mode := c.cfg.mode
		c.mu.RUnlock()
		if mode != "channel" {
			return sdk.Continue()
		}
		t0 := time.Now()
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

		syncSp := ctx.Trace.Start("canary.state_sync")
		c.syncState(ctx, cohort == "canary")
		syncSp.End()
		sp.End()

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
		elapsedMs := float64(time.Since(t0).Microseconds()) / 1000.0
		ctx.Metrics.Counter("canary_requests_total").With("cohort", cohort, "outcome", outcome).Add(1)
		ctx.Metrics.Gauge("observed_canary_percent").Set(obsPct)
		ctx.Metrics.Histogram("canary_decision_latency_ms", 0.5, 1, 5, 10, 25, 50).Observe(elapsedMs)
		ctx.Log.Info("canary channel decision", "cohort", cohort, "channel", channelTarget, "reason", reason)
		return sdk.Continue()
	}, sdk.WithFields(sdk.FieldLogicalModel, sdk.FieldTarget))
}

var componentVersion = "1.0.0"

func main() {
	sdk.Serve(sdk.ComponentSpec{
		ID:                   "canary_router_worker",
		Version:              componentVersion,
		Description:          "Model/Channel canary rollout router powered by v1.4/v1.5 SDK",
		Services:             []string{"inc_metric", "telemetry_batch", "scoped_state"},
		RequiredCapabilities: []string{"telemetry_batch@1", "scoped_state@1"},
		Factory:              newCanaryRouter,
	})
}
