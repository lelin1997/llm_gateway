package rollout_test

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/lelin1997/llm_gateway/internal/rollout"
	"github.com/lelin1997/llm_gateway/internal/telemetry"
)

func TestRolloutControllerProgressionPausePromoteAndAutoRollback(t *testing.T) {
	ctx := context.Background()
	st := rollout.NewMemoryStore()
	tStore := telemetry.NewMemoryStore()

	var mu sync.Mutex
	var patches []map[string]any
	patcher := func(_ context.Context, pid, iid string, patch map[string]any, actor, reason string) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		cp := make(map[string]any, len(patch)+2)
		for k, v := range patch {
			cp[k] = v
		}
		cp["_actor"] = actor
		cp["_reason"] = reason
		patches = append(patches, cp)
		return "cfg-patched", nil
	}

	ctrl := rollout.NewController(st, tStore, patcher, "rep-test", 100*time.Millisecond)
	ro, err := ctrl.CreateRollout(ctx, rollout.CreateRolloutInput{
		ID:          "ro-test-1",
		PipelineID:  "p1",
		InstanceID:  "canary-1",
		ComponentID: "canary_router_worker",
		Steps: []rollout.RolloutStep{
			{Percent: 10, SoakSeconds: 0, MinSamples: 5},
			{Percent: 50, SoakSeconds: 0, MinSamples: 5, ManualGate: true},
			{Percent: 100, SoakSeconds: 0, MinSamples: 0},
		},
		Guardrails: rollout.GuardrailPolicy{
			MaxErrorRate:        0.20,
			ConsecutiveFailures: 2,
		},
		AutoStart: true,
	}, "padmin")
	if err != nil {
		t.Fatalf("CreateRollout: %v", err)
	}
	if ro.Status != rollout.StatusRunning || ro.CurrentPercent != 10 {
		t.Fatalf("started rollout = %+v", ro)
	}

	now := time.Now().UTC()
	// Emit 5 healthy canary samples -> triggers automatic step advance to 50% (ManualGate step)
	_, err = tStore.IngestBatch(ctx, telemetry.TelemetryBatch{
		BatchID: "b-step1", ComponentID: "canary_router_worker", InstanceID: "canary-1", ComponentVersion: "1.0.0", ReplicaID: "rep-test",
		Metrics: []telemetry.MetricPointRecord{
			{ComponentID: "canary_router_worker", InstanceID: "canary-1", ComponentVersion: "1.0.0", ReplicaID: "rep-test", MetricName: "canary_upstream_requests_total", MetricType: "counter", Dimensions: map[string]string{"cohort": "canary", "outcome": "ok"}, Value: 5, Count: 5, BucketStart: now},
			{ComponentID: "canary_router_worker", InstanceID: "canary-1", ComponentVersion: "1.0.0", ReplicaID: "rep-test", MetricName: "canary_upstream_latency_ms", MetricType: "histogram", Value: 50, Count: 5, HistBounds: []float64{10, 50, 100}, HistCounts: []int64{1, 5, 5, 5}, BucketStart: now},
		},
	})
	if err != nil {
		t.Fatalf("IngestBatch step1: %v", err)
	}
	if err := ctrl.EvaluateOnce(ctx); err != nil {
		t.Fatalf("EvaluateOnce 1: %v", err)
	}
	got, _, _ := st.Get(ctx, "ro-test-1")
	if got.CurrentStep != 1 || got.CurrentPercent != 50 || got.Status != rollout.StatusRunning {
		t.Fatalf("expected auto step 1 (50%%), got %+v", got)
	}

	// Pause keeps 50% intact
	paused, err := ctrl.PauseRollout(ctx, "ro-test-1", "padmin", "verify pause preserves weight")
	if err != nil || paused.Status != rollout.StatusPaused || paused.CurrentPercent != 50 {
		t.Fatalf("PauseRollout = %+v, err=%v", paused, err)
	}
	mu.Lock()
	lastPatch := patches[len(patches)-1]
	mu.Unlock()
	if lastPatch["rollout_state"] != "paused" || lastPatch["canary_percent"] != float64(50) {
		t.Fatalf("pause patch must preserve canary_percent=50: %+v", lastPatch)
	}

	// Inject error spike EVEN WHILE PAUSED -> ConsecutiveFailures=2 triggers automatic rollback to 0%!
	_, _ = tStore.IngestBatch(ctx, telemetry.TelemetryBatch{
		BatchID: "b-err", ComponentID: "canary_router_worker", InstanceID: "canary-1", ComponentVersion: "1.0.0", ReplicaID: "rep-test",
		Metrics: []telemetry.MetricPointRecord{
			{ComponentID: "canary_router_worker", InstanceID: "canary-1", ComponentVersion: "1.0.0", ReplicaID: "rep-test", MetricName: "canary_upstream_requests_total", MetricType: "counter", Dimensions: map[string]string{"cohort": "canary", "outcome": "error"}, Value: 10, Count: 10, BucketStart: now},
		},
	})
	_ = ctrl.EvaluateOnce(ctx)
	mid, _, _ := st.Get(ctx, "ro-test-1")
	if mid.FailureStreak != 1 || mid.Status != rollout.StatusPaused {
		t.Fatalf("expected streak=1 before rollback, got %+v", mid)
	}
	_ = ctrl.EvaluateOnce(ctx)
	rb, _, _ := st.Get(ctx, "ro-test-1")
	if rb.Status != rollout.StatusRolledBack || rb.CurrentPercent != 0 {
		t.Fatalf("expected automatic rollback to 0%% on streak 2, got %+v", rb)
	}

	// Verify ScopedState release_view synced cleanly for v1.5 generic dashboard
	sv, ok, err := tStore.GetState(ctx, "canary_router_worker", "canary-1", "", "release_view")
	if err != nil || !ok || sv.Payload["status"] != "rolled_back" {
		t.Fatalf("expected ScopedState release_view status=rolled_back, got ok=%v payload=%+v err=%v", ok, sv.Payload, err)
	}

	// Manual promote flow on a fresh rollout
	ro2, err := ctrl.CreateRollout(ctx, rollout.CreateRolloutInput{
		ID: "ro-manual", PipelineID: "p1", InstanceID: "canary-1", AutoStart: true,
		Steps: []rollout.RolloutStep{{Percent: 20}, {Percent: 100}},
	}, "padmin")
	if err != nil || ro2.CurrentPercent != 20 {
		t.Fatalf("ro2 create: %+v, err=%v", ro2, err)
	}
	full, err := ctrl.PromoteRollout(ctx, "ro-manual", true, "padmin", "go 100%")
	if err != nil || full.Status != rollout.StatusCompleted || full.CurrentPercent != 100 {
		t.Fatalf("PromoteRollout full = %+v, err=%v", full, err)
	}
}

func TestRolloutPGStoreIfConfigured(t *testing.T) {
	dsn := os.Getenv("TEST_PG_DSN")
	if dsn == "" {
		t.Log("TEST_PG_DSN unset; PG rollout store tested via ./scripts/run-m2-tests.sh")
		return
	}
	ctx := context.Background()
	pg, err := rollout.NewPGStore(ctx, dsn)
	if err != nil {
		t.Fatalf("NewPGStore: %v", err)
	}
	defer pg.Close()

	id := "ro-pg-" + time.Now().Format("150405.000")
	rec, err := pg.Create(ctx, rollout.RolloutRecord{
		ID: id, PipelineID: "p1", InstanceID: "c1", ComponentID: "canary_router_worker",
		Status: rollout.StatusRunning, CurrentPercent: 10, Steps: []rollout.RolloutStep{{Percent: 10}, {Percent: 100}},
		StepStartedAt: time.Now().UTC(), CreatedBy: "pgtest",
	})
	if err != nil || rec.Revision != 1 {
		t.Fatalf("pg.Create = %+v, err=%v", rec, err)
	}
	if _, err := pg.UpdateCAS(ctx, 999, rec); !errors.Is(err, rollout.ErrRevisionConflict) {
		t.Fatalf("expected ErrRevisionConflict, got %v", err)
	}
	rec.CurrentPercent = 100
	rec.Status = rollout.StatusCompleted
	up, err := pg.UpdateCAS(ctx, 1, rec)
	if err != nil || up.Revision != 2 {
		t.Fatalf("pg.UpdateCAS = %+v, err=%v", up, err)
	}
	_ = pg.AppendEvent(ctx, rollout.RolloutEvent{
		ID: "ev-" + id, RolloutID: id, Action: "promote", Actor: "pgtest", ToPct: 100,
	})
	evs, err := pg.ListEvents(ctx, id, 10)
	if err != nil || len(evs) != 1 {
		t.Fatalf("pg.ListEvents = %+v, err=%v", evs, err)
	}
}

func TestSyncFromComponentConfigSpeedPresetsAndIdempotency(t *testing.T) {
	ctx := context.Background()
	st := rollout.NewMemoryStore()
	tStore := telemetry.NewMemoryStore()
	var patchCalls int
	ctrl := rollout.NewController(st, tStore, func(_ context.Context, pid, iid string, patch map[string]any, _, _ string) (string, error) {
		patchCalls++
		return "patched", nil
	}, "rep-sync", time.Second)

	// 1. manual mode -> returns nil without creating rollout
	if ro, err := ctrl.SyncFromComponentConfig(ctx, "p1", "c1", "canary_router_worker", "", "", map[string]any{
		"strategy": "percentage", "rollout_mode": "manual",
	}, "padmin"); err != nil || ro != nil {
		t.Fatalf("manual mode must not create rollout: ro=%+v err=%v", ro, err)
	}

	// 2. progressive fast preset -> creates [25, 50 (ManualGate), 100] and starts at 25%
	fastCfg := map[string]any{
		"strategy":                      "percentage",
		"rollout_mode":                  "progressive",
		"rollout_speed":                 "fast",
		"step_interval_seconds":         120,
		"min_samples_per_step":          15,
		"manual_approval_gate":          true,
		"guardrail_max_error_percent":   3.5,
		"guardrail_max_p99_ms":          1500.0,
		"guardrail_consecutive_failures": 3,
	}
	ro, err := ctrl.SyncFromComponentConfig(ctx, "p1", "c1", "canary_router_worker", "", "", fastCfg, "padmin")
	if err != nil || ro == nil {
		t.Fatalf("SyncFromComponentConfig fast: %v", err)
	}
	if len(ro.Steps) != 3 || ro.Steps[0].Percent != 25 || !ro.Steps[1].ManualGate || ro.Steps[2].Percent != 100 || ro.CurrentPercent != 25 {
		t.Fatalf("unexpected fast steps: %+v", ro)
	}
	if ro.Guardrails.MaxErrorRate != 0.035 || ro.Guardrails.MaxP99LatencyMs != 1500 || ro.Guardrails.ConsecutiveFailures != 3 {
		t.Fatalf("unexpected guardrails: %+v", ro.Guardrails)
	}

	// 3. Repeating identical config is idempotent (no duplicate rollout or patch)
	prevCalls := patchCalls
	roSame, err := ctrl.SyncFromComponentConfig(ctx, "p1", "c1", "canary_router_worker", "", "", fastCfg, "padmin")
	if err != nil || roSame.ID != ro.ID || patchCalls != prevCalls {
		t.Fatalf("expected idempotent reuse, got %s vs %s, patchCalls=%d/%d", roSame.ID, ro.ID, patchCalls, prevCalls)
	}

	// 4. Changing to custom steps supersedes old rollout and starts new one
	customCfg := map[string]any{
		"strategy":             "hybrid",
		"rollout_mode":         "progressive",
		"rollout_speed":        "custom",
		"custom_steps_percent": "5, 40, 100",
		"manual_approval_gate": false,
	}
	roCust, err := ctrl.SyncFromComponentConfig(ctx, "p1", "c1", "canary_router_worker", "", "", customCfg, "padmin")
	if err != nil || roCust.ID == ro.ID || len(roCust.Steps) != 3 || roCust.Steps[0].Percent != 5 || roCust.Steps[1].ManualGate {
		t.Fatalf("unexpected custom rollout: %+v", roCust)
	}
}

func TestSyncPacingModesAndPerRuleIsolation(t *testing.T) {
	ctx := context.Background()
	st := rollout.NewMemoryStore()
	tStore := telemetry.NewMemoryStore()
	var mu sync.Mutex
	var patches []map[string]any
	ctrl := rollout.NewController(st, tStore, func(_ context.Context, pid, iid string, patch map[string]any, _, _ string) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		patches = append(patches, patch)
		return "patched", nil
	}, "rep-pacing", time.Second)

	// 1. step_interval: 10% -> 40% -> 70% -> 100%
	roStep, err := ctrl.SyncFromComponentConfig(ctx, "p1", "c1", "canary_router_worker", "gpt-4o-mini", "gpt-4o-mini", map[string]any{
		"strategy":              "percentage",
		"managed_by_controller": true,
		"pacing_mode":           "step_interval",
		"start_percent":         10.0,
		"step_increment":        30.0,
		"step_interval_seconds": 30,
		"min_samples_per_step":  5,
		"max_error_rate":        0.10,
	}, "padmin")
	if err != nil || roStep == nil {
		t.Fatalf("step_interval sync: %v", err)
	}
	if len(roStep.Steps) != 4 || roStep.Steps[0].Percent != 10 || roStep.Steps[1].Percent != 40 || roStep.Steps[2].Percent != 70 || roStep.Steps[3].Percent != 100 {
		t.Fatalf("unexpected step_interval steps: %+v", roStep.Steps)
	}
	if roStep.RuleID != "gpt-4o-mini" || roStep.SourceModel != "gpt-4o-mini" {
		t.Fatalf("unexpected rule metadata: %+v", roStep)
	}

	// 2. linear_duration for a SECOND rule on the SAME instance -> does not supersede rule 1!
	roLin, err := ctrl.SyncFromComponentConfig(ctx, "p1", "c1", "canary_router_worker", "gpt-mock", "gpt-mock", map[string]any{
		"strategy":               "hybrid",
		"managed_by_controller":  true,
		"pacing_mode":            "linear_duration",
		"start_percent":          0.0,
		"total_duration_minutes": 10,
		"linear_slices":          5,
		"min_samples_per_step":   4,
	}, "padmin")
	if err != nil || roLin == nil {
		t.Fatalf("linear_duration sync: %v", err)
	}
	if len(roLin.Steps) != 5 || roLin.Steps[0].Percent != 0 || roLin.Steps[2].Percent != 50 || roLin.Steps[4].Percent != 100 || roLin.Steps[0].SoakSeconds != 150 {
		t.Fatalf("unexpected linear_duration steps: %+v", roLin.Steps)
	}
	// Rule 1 must still be StatusRunning!
	checkR1, _, _ := st.Get(ctx, roStep.ID)
	if checkR1.Status != rollout.StatusRunning {
		t.Fatalf("rule 1 must remain running independently, got %s", checkR1.Status)
	}

	// 3. custom_steps mode for a THIRD rule
	roCust, err := ctrl.SyncFromComponentConfig(ctx, "p1", "c1", "canary_router_worker", "claude-3-5", "claude-3-5", map[string]any{
		"strategy":              "percentage",
		"managed_by_controller": true,
		"pacing_mode":           "custom_steps",
		"custom_steps_percent":  "2, 15, 60, 100",
		"step_interval_seconds": 0,
		"min_samples_per_step":  1,
	}, "padmin")
	if err != nil || roCust == nil || len(roCust.Steps) != 4 || roCust.Steps[1].Percent != 15 {
		t.Fatalf("unexpected custom_steps rollout: %+v err=%v", roCust, err)
	}

	// Verify patches included _rule_id
	mu.Lock()
	nPatches := len(patches)
	var lastPatch map[string]any
	if nPatches > 0 {
		lastPatch = patches[nPatches-1]
	}
	mu.Unlock()
	if nPatches < 3 || lastPatch["_rule_id"] != "claude-3-5" {
		t.Fatalf("expected _rule_id in controller patch, got %+v", lastPatch)
	}

	// 4. Error spike scoped to rule "gpt-4o-mini" must auto-rollback ONLY "gpt-4o-mini", NOT "gpt-mock"!
	now := time.Now().UTC()
	_, err = tStore.IngestBatch(ctx, telemetry.TelemetryBatch{
		BatchID: "b-iso", ComponentID: "canary_router_worker", InstanceID: "c1", ComponentVersion: "1.0.0", ReplicaID: "rep-pacing",
		Metrics: []telemetry.MetricPointRecord{
			{ComponentID: "canary_router_worker", InstanceID: "c1", ComponentVersion: "1.0.0", ReplicaID: "rep-pacing", MetricName: "canary_upstream_requests_total", MetricType: "counter", Dimensions: map[string]string{"rule": "gpt-4o-mini", "cohort": "canary", "outcome": "error"}, Value: 10, Count: 10, BucketStart: now},
			{ComponentID: "canary_router_worker", InstanceID: "c1", ComponentVersion: "1.0.0", ReplicaID: "rep-pacing", MetricName: "canary_upstream_requests_total", MetricType: "counter", Dimensions: map[string]string{"rule": "gpt-mock", "cohort": "canary", "outcome": "ok"}, Value: 2, Count: 2, BucketStart: now},
		},
	})
	if err != nil {
		t.Fatalf("IngestBatch iso: %v", err)
	}
	if err := ctrl.EvaluateOnce(ctx); err != nil {
		t.Fatalf("EvaluateOnce iso: %v", err)
	}
	afterR1, _, _ := st.Get(ctx, roStep.ID)
	afterLin, _, _ := st.Get(ctx, roLin.ID)
	if afterR1.Status != rollout.StatusRolledBack {
		t.Fatalf("expected rule gpt-4o-mini rolled back, got %s", afterR1.Status)
	}
	if afterLin.Status != rollout.StatusRunning {
		t.Fatalf("expected rule gpt-mock unaffected & running, got %s", afterLin.Status)
	}
}
