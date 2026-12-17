package rollout_test

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"llm-gateway/internal/rollout"
	"llm-gateway/internal/telemetry"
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
