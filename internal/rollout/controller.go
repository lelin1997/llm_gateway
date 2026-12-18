package rollout

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lelin1997/llm_gateway/internal/telemetry"
)

// ConfigPatcher atomically updates target Component's Config inside a Pipeline via SnapshotManager.Reload (0 Worker restarts).
type ConfigPatcher func(ctx context.Context, pipelineID, instanceID string, patch map[string]any, actor, reason string) (string, error)

type MetricsSnapshot struct {
	CanaryRequests            int64   `json:"canary_requests"`
	CanaryErrors              int64   `json:"canary_errors"`
	CanaryErrorRate           float64 `json:"canary_error_rate"`
	BaselineRequests          int64   `json:"baseline_requests"`
	BaselineErrors            int64   `json:"baseline_errors"`
	BaselineErrorRate         float64 `json:"baseline_error_rate"`
	P99LatencyMs              float64 `json:"p99_latency_ms"`
	CanaryAvgCompletionTokens float64 `json:"canary_avg_completion_tokens"`
}

// Controller manages Route B progressive canary rollouts, SLA guardrails, and ScopedState views.
type Controller struct {
	store        Store
	telStore     telemetry.Store
	patcher      ConfigPatcher
	replicaID    string
	pollInterval time.Duration

	mu      sync.Mutex
	running bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

func NewController(store Store, telStore telemetry.Store, patcher ConfigPatcher, replicaID string, pollInterval time.Duration) *Controller {
	if pollInterval <= 0 {
		pollInterval = 2 * time.Second
	}
	if replicaID == "" {
		replicaID = "controller-1"
	}
	return &Controller{
		store:        store,
		telStore:     telStore,
		patcher:      patcher,
		replicaID:    replicaID,
		pollInterval: pollInterval,
	}
}

func (c *Controller) Start(ctx context.Context) {
	c.mu.Lock()
	if c.running {
		c.mu.Unlock()
		return
	}
	lctx, cancel := context.WithCancel(ctx)
	c.cancel = cancel
	c.running = true
	c.wg.Add(1)
	c.mu.Unlock()

	go func() {
		defer c.wg.Done()
		tk := time.NewTicker(c.pollInterval)
		defer tk.Stop()
		for {
			select {
			case <-lctx.Done():
				return
			case <-tk.C:
				_ = c.EvaluateOnce(lctx)
			}
		}
	}()
}

func (c *Controller) Stop() {
	c.mu.Lock()
	if !c.running {
		c.mu.Unlock()
		return
	}
	cancel := c.cancel
	c.running = false
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	c.wg.Wait()
}

func newID(prefix string) string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%d-%s", prefix, time.Now().UTC().UnixMilli(), hex.EncodeToString(b[:]))
}

type CreateRolloutInput struct {
	ID          string          `json:"id,omitempty"`
	PipelineID  string          `json:"pipeline_id"`
	InstanceID  string          `json:"instance_id"`
	ComponentID string          `json:"component_id,omitempty"`
	RuleID      string          `json:"rule_id,omitempty"`
	SourceModel string          `json:"source_model,omitempty"`
	ReleaseID   string          `json:"release_id,omitempty"`
	Steps       []RolloutStep   `json:"steps,omitempty"`
	Guardrails  GuardrailPolicy `json:"guardrails,omitempty"`
	AutoStart   bool            `json:"auto_start,omitempty"`
}

func validateRolloutInput(in *CreateRolloutInput) error {
	if in.PipelineID == "" || in.InstanceID == "" {
		return fmt.Errorf("pipeline_id and instance_id are required")
	}
	if in.ComponentID == "" {
		in.ComponentID = "canary_router_worker"
	}
	if len(in.Steps) == 0 {
		in.Steps = []RolloutStep{
			{Percent: 10, SoakSeconds: 60, MinSamples: 20},
			{Percent: 50, SoakSeconds: 120, MinSamples: 50},
			{Percent: 100, SoakSeconds: 0, MinSamples: 0},
		}
	}
	for i := range in.Steps {
		if in.Steps[i].Percent < 0 || in.Steps[i].Percent > 100 {
			return fmt.Errorf("steps[%d].percent must be within 0..100", i)
		}
		if in.Steps[i].SoakSeconds < 0 || in.Steps[i].MinSamples < 0 {
			return fmt.Errorf("steps[%d] soak_seconds and min_samples must be non-negative", i)
		}
	}
	if in.Guardrails.ConsecutiveFailures <= 0 {
		in.Guardrails.ConsecutiveFailures = 1
	}
	if in.ID == "" {
		in.ID = newID("ro")
	}
	if in.ReleaseID == "" {
		in.ReleaseID = in.ID
	}
	return nil
}

func (c *Controller) CreateRollout(ctx context.Context, in CreateRolloutInput, actor string) (RolloutRecord, error) {
	if err := validateRolloutInput(&in); err != nil {
		return RolloutRecord{}, err
	}
	now := time.Now().UTC()
	rec := RolloutRecord{
		ID:             in.ID,
		PipelineID:     in.PipelineID,
		InstanceID:     in.InstanceID,
		ComponentID:    in.ComponentID,
		RuleID:         in.RuleID,
		SourceModel:    in.SourceModel,
		ReleaseID:      in.ReleaseID,
		Status:         StatusDraft,
		CurrentStep:    0,
		CurrentPercent: 0,
		Steps:          in.Steps,
		Guardrails:     in.Guardrails,
		StepStartedAt:  now,
		CreatedBy:      actor,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	created, err := c.store.Create(ctx, rec)
	if err != nil {
		return RolloutRecord{}, err
	}
	_ = c.store.AppendEvent(ctx, RolloutEvent{
		ID: newID("revt"), RolloutID: created.ID, Action: "create", Actor: actor,
		FromStep: 0, ToStep: 0, FromPct: 0, ToPct: 0, Reason: "created", ReplicaID: c.replicaID,
	})
	if in.AutoStart {
		return c.StartRollout(ctx, created.ID, actor)
	}
	return created, nil
}

func (c *Controller) StartRollout(ctx context.Context, id, actor string) (RolloutRecord, error) {
	rec, ok, err := c.store.Get(ctx, id)
	if err != nil || !ok {
		if err != nil {
			return RolloutRecord{}, err
		}
		return RolloutRecord{}, ErrNotFound
	}
	if rec.Status != StatusDraft {
		return RolloutRecord{}, fmt.Errorf("cannot start rollout in status %q", rec.Status)
	}
	targetPct := rec.Steps[0].Percent
	targetState := "validating"
	nextStatus := StatusRunning
	if len(rec.Steps) == 1 && targetPct >= 100 {
		nextStatus = StatusCompleted
		targetState = "completed"
	}
	if err := c.pushComponentPatch(ctx, rec, targetPct, targetState, actor, "start rollout"); err != nil {
		return RolloutRecord{}, err
	}
	now := time.Now().UTC()
	rec.Status = nextStatus
	rec.CurrentStep = 0
	rec.CurrentPercent = targetPct
	rec.FailureStreak = 0
	rec.StepStartedAt = now
	rec.LastReason = "started"
	updated, err := c.store.UpdateCAS(ctx, rec.Revision, rec)
	if err != nil {
		return RolloutRecord{}, err
	}
	_ = c.store.AppendEvent(ctx, RolloutEvent{
		ID: newID("revt"), RolloutID: updated.ID, Action: "start", Actor: actor,
		FromStep: 0, ToStep: 0, FromPct: 0, ToPct: targetPct, Reason: "started", ReplicaID: c.replicaID,
	})
	c.syncDashboardState(ctx, updated, MetricsSnapshot{})
	return updated, nil
}

func (c *Controller) PauseRollout(ctx context.Context, id, actor, reason string) (RolloutRecord, error) {
	rec, ok, err := c.store.Get(ctx, id)
	if err != nil || !ok {
		if err != nil {
			return RolloutRecord{}, err
		}
		return RolloutRecord{}, ErrNotFound
	}
	if rec.Status != StatusRunning {
		return RolloutRecord{}, fmt.Errorf("only running rollout can be paused (got %q)", rec.Status)
	}
	if reason == "" {
		reason = "manual pause"
	}
	// Preserve CurrentPercent while signaling paused state!
	if err := c.pushComponentPatch(ctx, rec, rec.CurrentPercent, "paused", actor, reason); err != nil {
		return RolloutRecord{}, err
	}
	rec.Status = StatusPaused
	rec.LastReason = reason
	updated, err := c.store.UpdateCAS(ctx, rec.Revision, rec)
	if err != nil {
		return RolloutRecord{}, err
	}
	_ = c.store.AppendEvent(ctx, RolloutEvent{
		ID: newID("revt"), RolloutID: updated.ID, Action: "pause", Actor: actor,
		FromStep: rec.CurrentStep, ToStep: rec.CurrentStep, FromPct: rec.CurrentPercent, ToPct: rec.CurrentPercent,
		Reason: reason, ReplicaID: c.replicaID,
	})
	m, _ := c.readMetricsSince(ctx, updated)
	c.syncDashboardState(ctx, updated, m)
	return updated, nil
}

func (c *Controller) ResumeRollout(ctx context.Context, id, actor, reason string) (RolloutRecord, error) {
	rec, ok, err := c.store.Get(ctx, id)
	if err != nil || !ok {
		if err != nil {
			return RolloutRecord{}, err
		}
		return RolloutRecord{}, ErrNotFound
	}
	if rec.Status != StatusPaused {
		return RolloutRecord{}, fmt.Errorf("only paused rollout can be resumed (got %q)", rec.Status)
	}
	if reason == "" {
		reason = "manual resume"
	}
	if err := c.pushComponentPatch(ctx, rec, rec.CurrentPercent, "validating", actor, reason); err != nil {
		return RolloutRecord{}, err
	}
	rec.Status = StatusRunning
	rec.FailureStreak = 0
	rec.LastReason = reason
	// If paused on a ManualGate after meeting current step, caller can promote or let next eval advance
	updated, err := c.store.UpdateCAS(ctx, rec.Revision, rec)
	if err != nil {
		return RolloutRecord{}, err
	}
	_ = c.store.AppendEvent(ctx, RolloutEvent{
		ID: newID("revt"), RolloutID: updated.ID, Action: "resume", Actor: actor,
		FromStep: rec.CurrentStep, ToStep: rec.CurrentStep, FromPct: rec.CurrentPercent, ToPct: rec.CurrentPercent,
		Reason: reason, ReplicaID: c.replicaID,
	})
	m, _ := c.readMetricsSince(ctx, updated)
	c.syncDashboardState(ctx, updated, m)
	return updated, nil
}

func (c *Controller) PromoteRollout(ctx context.Context, id string, toFull bool, actor, reason string) (RolloutRecord, error) {
	rec, ok, err := c.store.Get(ctx, id)
	if err != nil || !ok {
		if err != nil {
			return RolloutRecord{}, err
		}
		return RolloutRecord{}, ErrNotFound
	}
	if rec.Status != StatusRunning && rec.Status != StatusPaused {
		return RolloutRecord{}, fmt.Errorf("cannot promote rollout in status %q", rec.Status)
	}
	fromStep, fromPct := rec.CurrentStep, rec.CurrentPercent
	nextStep := rec.CurrentStep + 1
	if toFull || nextStep >= len(rec.Steps)-1 {
		if toFull {
			nextStep = len(rec.Steps) - 1
		}
	}
	if nextStep >= len(rec.Steps) {
		nextStep = len(rec.Steps) - 1
	}
	toPct := rec.Steps[nextStep].Percent
	nextStatus := StatusRunning
	compState := "validating"
	if toFull || (nextStep == len(rec.Steps)-1 && toPct >= 100) {
		nextStatus = StatusCompleted
		compState = "completed"
		if toFull {
			toPct = 100
		}
	}
	if reason == "" {
		reason = "manual promote"
	}
	if err := c.pushComponentPatch(ctx, rec, toPct, compState, actor, reason); err != nil {
		return RolloutRecord{}, err
	}
	rec.Status = nextStatus
	rec.CurrentStep = nextStep
	rec.CurrentPercent = toPct
	rec.FailureStreak = 0
	rec.StepStartedAt = time.Now().UTC()
	rec.LastReason = reason
	updated, err := c.store.UpdateCAS(ctx, rec.Revision, rec)
	if err != nil {
		return RolloutRecord{}, err
	}
	_ = c.store.AppendEvent(ctx, RolloutEvent{
		ID: newID("revt"), RolloutID: updated.ID, Action: "promote", Actor: actor,
		FromStep: fromStep, ToStep: nextStep, FromPct: fromPct, ToPct: toPct, Reason: reason, ReplicaID: c.replicaID,
	})
	m, _ := c.readMetricsSince(ctx, updated)
	c.syncDashboardState(ctx, updated, m)
	return updated, nil
}

func (c *Controller) RollbackRollout(ctx context.Context, id, actor, reason string) (RolloutRecord, error) {
	rec, ok, err := c.store.Get(ctx, id)
	if err != nil || !ok {
		if err != nil {
			return RolloutRecord{}, err
		}
		return RolloutRecord{}, ErrNotFound
	}
	if rec.Status == StatusRolledBack {
		return rec, nil
	}
	if reason == "" {
		reason = "manual rollback"
	}
	fromStep, fromPct := rec.CurrentStep, rec.CurrentPercent
	if err := c.pushComponentPatch(ctx, rec, 0, "rolled_back", actor, reason); err != nil {
		return RolloutRecord{}, err
	}
	rec.Status = StatusRolledBack
	rec.CurrentPercent = 0
	rec.LastReason = reason
	updated, err := c.store.UpdateCAS(ctx, rec.Revision, rec)
	if err != nil {
		return RolloutRecord{}, err
	}
	_ = c.store.AppendEvent(ctx, RolloutEvent{
		ID: newID("revt"), RolloutID: updated.ID, Action: "rollback", Actor: actor,
		FromStep: fromStep, ToStep: fromStep, FromPct: fromPct, ToPct: 0, Reason: reason, ReplicaID: c.replicaID,
	})
	m, _ := c.readMetricsSince(ctx, updated)
	c.syncDashboardState(ctx, updated, m)
	return updated, nil
}

func (c *Controller) SetWeight(ctx context.Context, id string, pct float64, actor, reason string) (RolloutRecord, error) {
	if pct < 0 || pct > 100 {
		return RolloutRecord{}, fmt.Errorf("percent must be 0..100")
	}
	rec, ok, err := c.store.Get(ctx, id)
	if err != nil || !ok {
		if err != nil {
			return RolloutRecord{}, err
		}
		return RolloutRecord{}, ErrNotFound
	}
	compState := "validating"
	if rec.Status == StatusPaused {
		compState = "paused"
	} else if rec.Status == StatusCompleted || pct == 100 {
		compState = "completed"
	} else if pct == 0 && rec.Status == StatusRolledBack {
		compState = "rolled_back"
	}
	if reason == "" {
		reason = fmt.Sprintf("manual weight=%.2f%%", pct)
	}
	if err := c.pushComponentPatch(ctx, rec, pct, compState, actor, reason); err != nil {
		return RolloutRecord{}, err
	}
	fromPct := rec.CurrentPercent
	rec.CurrentPercent = pct
	rec.StepStartedAt = time.Now().UTC()
	rec.LastReason = reason
	updated, err := c.store.UpdateCAS(ctx, rec.Revision, rec)
	if err != nil {
		return RolloutRecord{}, err
	}
	_ = c.store.AppendEvent(ctx, RolloutEvent{
		ID: newID("revt"), RolloutID: updated.ID, Action: "weight", Actor: actor,
		FromStep: rec.CurrentStep, ToStep: rec.CurrentStep, FromPct: fromPct, ToPct: pct, Reason: reason, ReplicaID: c.replicaID,
	})
	m, _ := c.readMetricsSince(ctx, updated)
	c.syncDashboardState(ctx, updated, m)
	return updated, nil
}

func (c *Controller) GetWithMetrics(ctx context.Context, id string) (RolloutRecord, MetricsSnapshot, []RolloutEvent, error) {
	rec, ok, err := c.store.Get(ctx, id)
	if err != nil {
		return RolloutRecord{}, MetricsSnapshot{}, nil, err
	}
	if !ok {
		return RolloutRecord{}, MetricsSnapshot{}, nil, ErrNotFound
	}
	m, _ := c.readMetricsSince(ctx, rec)
	evs, _ := c.store.ListEvents(ctx, id, 50)
	return rec, m, evs, nil
}

func (c *Controller) List(ctx context.Context, pipelineID, instanceID string) ([]RolloutRecord, error) {
	return c.store.List(ctx, pipelineID, instanceID)
}

func cfgFloat(m map[string]any, k string, def float64) float64 {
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

func cfgBool(m map[string]any, k string, def bool) bool {
	if m == nil {
		return def
	}
	if b, ok := m[k].(bool); ok {
		return b
	}
	return def
}

func cfgStr(m map[string]any, k, def string) string {
	if m == nil {
		return def
	}
	if s, ok := m[k].(string); ok && strings.TrimSpace(s) != "" {
		return strings.TrimSpace(s)
	}
	return def
}

func parseCommaPercents(raw string) ([]float64, error) {
	parts := strings.Split(raw, ",")
	var out []float64
	for _, p := range parts {
		s := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(p), "%"))
		if s == "" {
			continue
		}
		v, err := strconv.ParseFloat(s, 64)
		if err != nil || v < 0 || v > 100 {
			return nil, fmt.Errorf("invalid custom step percent %q", p)
		}
		out = append(out, math.Round(v*100)/100)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("custom_steps_percent must contain at least one percentage")
	}
	return out, nil
}

func parseStepPercents(speed, customRaw string) ([]float64, error) {
	switch speed {
	case "conservative":
		return []float64{1, 5, 20, 50, 100}, nil
	case "", "standard":
		return []float64{10, 30, 60, 100}, nil
	case "fast":
		return []float64{25, 50, 100}, nil
	case "custom":
		return parseCommaPercents(customRaw)
	default:
		return nil, fmt.Errorf("unknown rollout_speed %q", speed)
	}
}

func parsePacingSteps(cfg map[string]any) ([]RolloutStep, error) {
	pacing := cfgStr(cfg, "pacing_mode", "")
	minSamples := int64(cfgFloat(cfg, "min_samples_per_step", 20))
	if minSamples < 0 {
		minSamples = 0
	}

	switch pacing {
	case "step_interval":
		start := cfgFloat(cfg, "start_percent", 5)
		if start < 0 {
			start = 0
		}
		if start > 100 {
			start = 100
		}
		inc := cfgFloat(cfg, "step_increment", 15)
		if inc <= 0 {
			inc = 15
		}
		soakSec := int(cfgFloat(cfg, "step_interval_seconds", 60))
		if soakSec < 0 {
			soakSec = 0
		}
		var steps []RolloutStep
		cur := math.Round(start*100) / 100
		for i := 0; i < 100; i++ {
			if cur >= 100 {
				steps = append(steps, RolloutStep{Percent: 100, SoakSeconds: 0, MinSamples: 0})
				break
			}
			steps = append(steps, RolloutStep{Percent: cur, SoakSeconds: soakSec, MinSamples: minSamples})
			next := math.Round((cur+inc)*100) / 100
			if next <= cur {
				next = cur + 1
			}
			cur = next
		}
		if len(steps) == 0 || steps[len(steps)-1].Percent < 100 {
			steps = append(steps, RolloutStep{Percent: 100, SoakSeconds: 0, MinSamples: 0})
		}
		return steps, nil

	case "custom_steps":
		raw := cfgStr(cfg, "custom_steps_percent", "")
		if raw == "" {
			raw = cfgStr(cfg, "steps_percent", "5,20,50,100")
		}
		pcts, err := parseCommaPercents(raw)
		if err != nil {
			return nil, err
		}
		soakSec := int(cfgFloat(cfg, "step_interval_seconds", 60))
		if soakSec < 0 {
			soakSec = 0
		}
		steps := make([]RolloutStep, len(pcts))
		for i, p := range pcts {
			if i == len(pcts)-1 && p >= 100 {
				steps[i] = RolloutStep{Percent: p, SoakSeconds: 0, MinSamples: 0}
			} else {
				steps[i] = RolloutStep{Percent: p, SoakSeconds: soakSec, MinSamples: minSamples}
			}
		}
		return steps, nil

	case "linear_duration":
		start := cfgFloat(cfg, "start_percent", 5)
		if start < 0 {
			start = 0
		}
		if start > 100 {
			start = 100
		}
		totalMin := cfgFloat(cfg, "total_duration_minutes", 30)
		if totalMin <= 0 {
			totalMin = 1
		}
		slices := int(cfgFloat(cfg, "linear_slices", 10))
		if slices < 2 {
			slices = 2
		}
		if slices > 100 {
			slices = 100
		}
		sliceSoak := int(math.Round((totalMin * 60.0) / float64(slices-1)))
		if sliceSoak < 1 {
			sliceSoak = 1
		}
		steps := make([]RolloutStep, slices)
		for i := 0; i < slices; i++ {
			if i == slices-1 {
				steps[i] = RolloutStep{Percent: 100, SoakSeconds: 0, MinSamples: 0}
				continue
			}
			frac := float64(i) / float64(slices-1)
			pct := math.Round((start+(100.0-start)*frac)*100) / 100
			steps[i] = RolloutStep{Percent: pct, SoakSeconds: sliceSoak, MinSamples: minSamples}
		}
		return steps, nil
	}

	// Legacy rollout_speed fallback (conservative / standard / fast / custom)
	speed := cfgStr(cfg, "rollout_speed", "standard")
	pcts, err := parseStepPercents(speed, cfgStr(cfg, "custom_steps_percent", ""))
	if err != nil {
		return nil, err
	}
	soakSec := int(cfgFloat(cfg, "step_interval_seconds", 300))
	if soakSec < 0 {
		soakSec = 0
	}
	manualGate := cfgBool(cfg, "manual_approval_gate", true)
	steps := make([]RolloutStep, len(pcts))
	for i, p := range pcts {
		isLast := i == len(pcts)-1
		sSec, mSamp, gate := soakSec, minSamples, false
		if isLast && p >= 100 {
			sSec, mSamp = 0, 0
		}
		if manualGate && len(pcts) >= 2 && i == len(pcts)-2 {
			gate = true
		}
		steps[i] = RolloutStep{
			Percent:     p,
			SoakSeconds: sSec,
			MinSamples:  mSamp,
			ManualGate:  gate,
		}
	}
	return steps, nil
}

// SyncFromComponentConfig translates progressive rollout UI fields inside a rule (or flat legacy Component Config)
// into an active Route B RolloutRecord, idempotently updating only when steps or guardrails changed.
func (c *Controller) SyncFromComponentConfig(ctx context.Context, pipelineID, instanceID, componentID, ruleID, sourceModel string, cfg map[string]any, actor string) (*RolloutRecord, error) {
	if c == nil || cfg == nil {
		return nil, nil
	}
	managed := cfgBool(cfg, "managed_by_controller", false)
	mode := cfgStr(cfg, "rollout_mode", "manual")
	if !managed && mode != "progressive" {
		return nil, nil
	}
	strategy := cfgStr(cfg, "strategy", "percentage")
	if strategy != "percentage" && strategy != "hybrid" {
		return nil, nil
	}

	steps, err := parsePacingSteps(cfg)
	if err != nil {
		return nil, err
	}

	var maxErrRate float64
	if _, ok := cfg["max_error_rate"]; ok {
		maxErrRate = cfgFloat(cfg, "max_error_rate", 0.1)
	} else {
		maxErrRate = cfgFloat(cfg, "guardrail_max_error_percent", 5) / 100.0
	}
	if maxErrRate < 0 {
		maxErrRate = 0
	}
	var maxP99 float64
	if _, ok := cfg["max_p95_latency_ms"]; ok {
		maxP99 = cfgFloat(cfg, "max_p95_latency_ms", 5000)
	} else {
		maxP99 = cfgFloat(cfg, "guardrail_max_p99_ms", 2000)
	}
	if maxP99 < 0 {
		maxP99 = 0
	}
	consec := int(cfgFloat(cfg, "guardrail_consecutive_failures", 1))
	if _, ok := cfg["guardrail_max_error_percent"]; ok && cfg["guardrail_consecutive_failures"] == nil {
		consec = 2
	}
	if consec < 1 {
		consec = 1
	}
	guardrails := GuardrailPolicy{
		MaxErrorRate:        maxErrRate,
		MaxP99LatencyMs:     maxP99,
		ConsecutiveFailures: consec,
	}

	existing, err := c.store.List(ctx, pipelineID, instanceID)
	if err != nil {
		return nil, err
	}
	for _, old := range existing {
		if old.RuleID != ruleID {
			continue
		}
		if old.Status == StatusRunning || old.Status == StatusPaused || old.Status == StatusDraft {
			if reflect.DeepEqual(old.Steps, steps) && reflect.DeepEqual(old.Guardrails, guardrails) {
				cp := old
				return &cp, nil
			}
			// Mark superseded rollout closed before starting the newly saved progressive plan
			old.Status = StatusCompleted
			old.LastReason = "superseded by updated component configuration"
			_, _ = c.store.UpdateCAS(ctx, old.Revision, old)
		}
	}

	rec, err := c.CreateRollout(ctx, CreateRolloutInput{
		PipelineID:  pipelineID,
		InstanceID:  instanceID,
		ComponentID: componentID,
		RuleID:      ruleID,
		SourceModel: sourceModel,
		Steps:       steps,
		Guardrails:  guardrails,
		AutoStart:   true,
	}, actor)
	if err != nil {
		return nil, err
	}
	return &rec, nil
}

func (c *Controller) EvaluateOnce(ctx context.Context) error {
	list, err := c.store.List(ctx, "", "")
	if err != nil {
		return err
	}
	for _, rec := range list {
		if rec.Status != StatusRunning && rec.Status != StatusPaused {
			continue
		}
		c.evaluateOne(ctx, rec)
	}
	return nil
}

func (c *Controller) evaluateOne(ctx context.Context, rec RolloutRecord) {
	m, err := c.readMetricsSince(ctx, rec)
	if err != nil {
		return
	}
	summary := fmt.Sprintf("canary=%d(err=%.1f%%) baseline=%d(err=%.1f%%) p99=%.1fms tok=%.0f",
		m.CanaryRequests, m.CanaryErrorRate*100, m.BaselineRequests, m.BaselineErrorRate*100, m.P99LatencyMs, m.CanaryAvgCompletionTokens)
	rec.LastEvalSummary = summary

	// 1. Check SLA Guardrails for BOTH running & paused rollouts
	if breachReason := checkGuardrails(rec.Guardrails, m); breachReason != "" {
		rec.FailureStreak++
		_ = c.store.AppendEvent(ctx, RolloutEvent{
			ID: newID("revt"), RolloutID: rec.ID, Action: "guardrail_breach", Actor: "rollout-controller",
			FromStep: rec.CurrentStep, ToStep: rec.CurrentStep, FromPct: rec.CurrentPercent, ToPct: rec.CurrentPercent,
			Reason: fmt.Sprintf("%s (streak %d/%d)", breachReason, rec.FailureStreak, maxInt(1, rec.Guardrails.ConsecutiveFailures)),
			ReplicaID: c.replicaID,
		})
		if rec.FailureStreak >= maxInt(1, rec.Guardrails.ConsecutiveFailures) {
			rec.LastReason = "auto-rollback: " + breachReason
			if updated, uerr := c.store.UpdateCAS(ctx, rec.Revision, rec); uerr == nil {
				_, _ = c.RollbackRollout(ctx, updated.ID, "rollout-controller", "auto-rollback: "+breachReason)
			}
			return
		}
		if updated, uerr := c.store.UpdateCAS(ctx, rec.Revision, rec); uerr == nil {
			c.syncDashboardState(ctx, updated, m)
		}
		return
	}
	rec.FailureStreak = 0

	// Paused rollouts stay at frozen weight after passing health checks
	if rec.Status != StatusRunning || rec.CurrentStep < 0 || rec.CurrentStep >= len(rec.Steps) {
		if updated, uerr := c.store.UpdateCAS(ctx, rec.Revision, rec); uerr == nil {
			c.syncDashboardState(ctx, updated, m)
		}
		return
	}

	// 2. Check soak duration & min samples before advancing step
	curStep := rec.Steps[rec.CurrentStep]
	soakDone := time.Since(rec.StepStartedAt) >= time.Duration(curStep.SoakSeconds)*time.Second
	samplesDone := m.CanaryRequests >= curStep.MinSamples
	if !soakDone || !samplesDone {
		if updated, uerr := c.store.UpdateCAS(ctx, rec.Revision, rec); uerr == nil {
			c.syncDashboardState(ctx, updated, m)
		}
		return
	}

	if curStep.ManualGate {
		_ = c.pushComponentPatch(ctx, rec, rec.CurrentPercent, "paused", "rollout-controller", "manual gate reached")
		rec.Status = StatusPaused
		rec.LastReason = "等待人工审批推进"
		if updated, uerr := c.store.UpdateCAS(ctx, rec.Revision, rec); uerr == nil {
			_ = c.store.AppendEvent(ctx, RolloutEvent{
				ID: newID("revt"), RolloutID: updated.ID, Action: "pause", Actor: "rollout-controller",
				FromStep: rec.CurrentStep, ToStep: rec.CurrentStep, FromPct: rec.CurrentPercent, ToPct: rec.CurrentPercent,
				Reason: "manual gate reached", ReplicaID: c.replicaID,
			})
			c.syncDashboardState(ctx, updated, m)
		}
		return
	}

	nextStep := rec.CurrentStep + 1
	if nextStep >= len(rec.Steps) {
		// Current step already completed
		_ = c.pushComponentPatch(ctx, rec, rec.CurrentPercent, "completed", "rollout-controller", "all steps completed")
		rec.Status = StatusCompleted
		rec.LastReason = "已完成全量放量"
		if updated, uerr := c.store.UpdateCAS(ctx, rec.Revision, rec); uerr == nil {
			c.syncDashboardState(ctx, updated, m)
		}
		return
	}

	toPct := rec.Steps[nextStep].Percent
	nextStatus := StatusRunning
	compState := "validating"
	if nextStep == len(rec.Steps)-1 && toPct >= 100 && rec.Steps[nextStep].SoakSeconds == 0 && rec.Steps[nextStep].MinSamples == 0 {
		nextStatus = StatusCompleted
		compState = "completed"
	}
	reason := fmt.Sprintf("auto advance step %d->%d (%.2f%%)", rec.CurrentStep+1, nextStep+1, toPct)
	if err := c.pushComponentPatch(ctx, rec, toPct, compState, "rollout-controller", reason); err != nil {
		rec.LastReason = "patch failed: " + err.Error()
		_, _ = c.store.UpdateCAS(ctx, rec.Revision, rec)
		return
	}
	fromStep, fromPct := rec.CurrentStep, rec.CurrentPercent
	rec.Status = nextStatus
	rec.CurrentStep = nextStep
	rec.CurrentPercent = toPct
	rec.StepStartedAt = time.Now().UTC()
	rec.LastReason = reason
	if updated, uerr := c.store.UpdateCAS(ctx, rec.Revision, rec); uerr == nil {
		_ = c.store.AppendEvent(ctx, RolloutEvent{
			ID: newID("revt"), RolloutID: updated.ID, Action: "step_advance", Actor: "rollout-controller",
			FromStep: fromStep, ToStep: nextStep, FromPct: fromPct, ToPct: toPct, Reason: reason, ReplicaID: c.replicaID,
		})
		c.syncDashboardState(ctx, updated, m)
	}
}

func checkGuardrails(g GuardrailPolicy, m MetricsSnapshot) string {
	if m.CanaryRequests == 0 {
		return ""
	}
	if g.MaxErrorRate > 0 && m.CanaryErrorRate > g.MaxErrorRate {
		return fmt.Sprintf("canary error rate %.2f%% > max %.2f%%", m.CanaryErrorRate*100, g.MaxErrorRate*100)
	}
	if g.MaxErrorRateMultiplier > 0 && m.BaselineErrorRate > 0 && m.CanaryErrorRate > m.BaselineErrorRate*g.MaxErrorRateMultiplier {
		return fmt.Sprintf("canary error rate %.2f%% > %.1fx baseline %.2f%%", m.CanaryErrorRate*100, g.MaxErrorRateMultiplier, m.BaselineErrorRate*100)
	}
	if g.MaxP99LatencyMs > 0 && m.P99LatencyMs > g.MaxP99LatencyMs {
		return fmt.Sprintf("p99 latency %.1fms > max %.1fms", m.P99LatencyMs, g.MaxP99LatencyMs)
	}
	if g.MaxAvgCompletionTokens > 0 && m.CanaryAvgCompletionTokens > g.MaxAvgCompletionTokens {
		return fmt.Sprintf("canary avg completion tokens %.1f > max %.1f", m.CanaryAvgCompletionTokens, g.MaxAvgCompletionTokens)
	}
	return ""
}

func (c *Controller) pushComponentPatch(ctx context.Context, rec RolloutRecord, pct float64, compState, actor, reason string) error {
	if c.patcher == nil {
		return nil
	}
	reqTarget := int64(0)
	if rec.CurrentStep >= 0 && rec.CurrentStep < len(rec.Steps) {
		reqTarget = rec.Steps[rec.CurrentStep].MinSamples
	}
	if reqTarget < 1 {
		reqTarget = 100
	}
	patch := map[string]any{
		"canary_percent":        pct,
		"rollout_state":         compState,
		"release_id":            rec.ReleaseID,
		"required_requests":     reqTarget,
		"managed_by_controller": true,
	}
	if rec.RuleID != "" {
		patch["_rule_id"] = rec.RuleID
	}
	_, err := c.patcher(ctx, rec.PipelineID, rec.InstanceID, patch, actor, reason)
	return err
}

func (c *Controller) readMetricsSince(ctx context.Context, rec RolloutRecord) (MetricsSnapshot, error) {
	var snap MetricsSnapshot
	if c.telStore == nil {
		return snap, nil
	}
	since := rec.StepStartedAt
	if since.IsZero() {
		since = time.Now().UTC().Add(-15 * time.Minute)
	} else {
		// Align to metric bucket floor so points recorded in the step's first second are never dropped by minute truncation
		since = since.UTC().Truncate(time.Minute)
	}
	res, err := c.telStore.QueryComponentMetrics(ctx, telemetry.MetricQuery{
		ComponentID:   rec.ComponentID,
		InstanceID:    rec.InstanceID,
		AllowPlatform: true,
		Since:         since,
	})
	if err != nil {
		return snap, err
	}
	var canaryCompTok float64
	for _, r := range res {
		switch r.MetricName {
		case "canary_upstream_requests_total":
			for _, d := range r.Distribution {
				if rec.RuleID != "" && d.Dimensions["rule"] != rec.RuleID {
					continue
				}
				cohort := d.Dimensions["cohort"]
				outcome := d.Dimensions["outcome"]
				cnt := int64(d.Value)
				if cohort == "canary" {
					snap.CanaryRequests += cnt
					if outcome == "error" {
						snap.CanaryErrors += cnt
					}
				} else if cohort == "baseline" {
					snap.BaselineRequests += cnt
					if outcome == "error" {
						snap.BaselineErrors += cnt
					}
				}
			}
		case "canary_upstream_latency_ms":
			if r.Histogram != nil {
				snap.P99LatencyMs = r.Histogram.ApproxP99
			}
		case "canary_tokens_total":
			for _, d := range r.Distribution {
				if rec.RuleID != "" && d.Dimensions["rule"] != rec.RuleID {
					continue
				}
				if d.Dimensions["cohort"] == "canary" && d.Dimensions["kind"] == "completion" {
					canaryCompTok += d.Value
				}
			}
		}
	}
	if snap.CanaryRequests > 0 {
		snap.CanaryErrorRate = float64(snap.CanaryErrors) / float64(snap.CanaryRequests)
		snap.CanaryAvgCompletionTokens = canaryCompTok / float64(snap.CanaryRequests)
	}
	if snap.BaselineRequests > 0 {
		snap.BaselineErrorRate = float64(snap.BaselineErrors) / float64(snap.BaselineRequests)
	}
	return snap, nil
}

func (c *Controller) syncDashboardState(ctx context.Context, rec RolloutRecord, m MetricsSnapshot) {
	if c.telStore == nil {
		return
	}
	viewStatus := string(rec.Status)
	if viewStatus == "running" {
		viewStatus = "validating"
	}
	var minTarget int64 = 1
	if rec.CurrentStep >= 0 && rec.CurrentStep < len(rec.Steps) && rec.Steps[rec.CurrentStep].MinSamples > 0 {
		minTarget = rec.Steps[rec.CurrentStep].MinSamples
	}
	stepsOut := make([]any, 0, len(rec.Steps))
	for i, st := range rec.Steps {
		sStatus := "pending"
		if rec.Status == StatusCompleted || i < rec.CurrentStep {
			sStatus = "succeeded"
		} else if i == rec.CurrentStep {
			switch rec.Status {
			case StatusRolledBack:
				sStatus = "failed"
			case StatusPaused:
				sStatus = "pending"
			case StatusRunning:
				sStatus = "running"
			}
		} else if rec.Status == StatusRolledBack {
			sStatus = "skipped"
		}
		gateNote := ""
		if st.ManualGate {
			gateNote = " [人工门禁]"
		}
		stepsOut = append(stepsOut, map[string]any{
			"id":     fmt.Sprintf("step_%d", i+1),
			"label":  fmt.Sprintf("阶梯 %d: %.2f%% (最小样本 %d / 浸泡 %ds)%s", i+1, st.Percent, st.MinSamples, st.SoakSeconds, gateNote),
			"status": sStatus,
		})
	}
	payload := map[string]any{
		"status": viewStatus,
		"validation_progress": map[string]any{
			"current": float64(m.CanaryRequests),
			"total":   float64(minTarget),
			"unit":    "req",
		},
		"steps":          stepsOut,
		"canary_hits":    float64(m.CanaryRequests),
		"total_hits":     float64(m.CanaryRequests + m.BaselineRequests),
		"guardrail_note": rec.LastEvalSummary,
	}

	for attempt := 0; attempt < 3; attempt++ {
		cur, ok, err := c.telStore.GetState(ctx, rec.ComponentID, rec.InstanceID, "", "release_view")
		if err != nil {
			return
		}
		var rev int64
		if ok {
			rev = cur.Revision
		}
		_, cerr := c.telStore.CompareAndSetState(ctx, rev, telemetry.ScopedStateRecord{
			ComponentID:      rec.ComponentID,
			InstanceID:       rec.InstanceID,
			TenantScope:      "",
			StateKey:         "release_view",
			ReleaseID:        rec.ReleaseID,
			SchemaVersion:    "v1",
			Payload:          payload,
			UpdatedByReplica: c.replicaID,
		})
		if cerr == nil || !errors.Is(cerr, telemetry.ErrStateRevisionConflict) {
			return
		}
	}
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
