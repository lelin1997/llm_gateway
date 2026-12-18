package telemetry_test

import (
	"context"
	"errors"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/telemetry"
)

func TestValidateComponentDescriptorsSecurityAndSchemaGates(t *testing.T) {
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"target_percent": map[string]any{"type": "number"},
			"api_secret_ref": map[string]any{"type": "string", "x-secret-ref": true},
		},
	}
	obs := &core.ObservabilitySpec{
		Metrics: []core.MetricDescriptor{
			{
				Name: "gray_requests", Title: "灰度请求数", Type: "counter", Unit: "count", Category: "business",
				Dimensions: []core.DimensionSpec{{Name: "cohort", AllowedValues: []string{"stable", "canary"}}},
			},
			{
				Name: "channel_latency", Title: "渠道延迟", Type: "histogram", Unit: "ms",
				Buckets: []float64{10, 50, 200},
			},
		},
	}
	states := []core.StateViewSpec{
		{
			Name: "release_view",
			Fields: []core.StateFieldSpec{
				{Name: "status", Type: "status"},
				{Name: "steps", Type: "steps"},
				{Name: "validation", Type: "progress"},
				{Name: "internal_token", Type: "string", Secret: true},
			},
		},
	}

	// Valid dashboard with all 7 generic widget types passes
	goodDash := &core.DashboardSpec{
		Version: 1,
		Widgets: []core.DashboardWidgetSpec{
			{ID: "w1", Title: "目标比例", Type: "progress", Source: core.DashboardSourceSpec{Kind: "config", Ref: "target_percent"}, Max: core.PtrFloat64(100)},
			{ID: "w2", Title: "流量计数", Type: "number", Source: core.DashboardSourceSpec{Kind: "metric", Ref: "gray_requests"}},
			{ID: "w3", Title: "趋势", Type: "timeseries", Source: core.DashboardSourceSpec{Kind: "metric", Ref: "gray_requests"}},
			{ID: "w4", Title: "分布", Type: "distribution", Source: core.DashboardSourceSpec{Kind: "metric", Ref: "gray_requests"}},
			{ID: "w5", Title: "明细表", Type: "table", Source: core.DashboardSourceSpec{Kind: "metric", Ref: "channel_latency"}},
			{ID: "w6", Title: "状态", Type: "status", Source: core.DashboardSourceSpec{Kind: "state", Ref: "release_view", Field: "status"}},
			{ID: "w7", Title: "步骤", Type: "steps", Source: core.DashboardSourceSpec{Kind: "state", Ref: "release_view", Field: "steps"}},
		},
	}
	if err := core.ValidateComponentDescriptors(
		[]core.CapabilityDecl{{Name: "telemetry_batch", Version: "1", Required: true}, {Name: "scoped_state", Version: "1", Required: true}},
		obs, states, goodDash, schema,
	); err != nil {
		t.Fatalf("expected valid descriptor to pass, got: %v", err)
	}

	// Reject XSS in title
	xssDash := &core.DashboardSpec{
		Version: 1,
		Widgets: []core.DashboardWidgetSpec{{ID: "w1", Title: "<script>alert(1)</script>", Type: "number", Source: core.DashboardSourceSpec{Kind: "metric", Ref: "gray_requests"}}},
	}
	if err := core.ValidateComponentDescriptors(nil, obs, states, xssDash, schema); err == nil {
		t.Fatal("expected XSS title rejection")
	}

	// Reject config x-secret-ref
	secDash := &core.DashboardSpec{
		Version: 1,
		Widgets: []core.DashboardWidgetSpec{{ID: "w1", Title: "Secret", Type: "status", Source: core.DashboardSourceSpec{Kind: "config", Ref: "api_secret_ref"}}},
	}
	if err := core.ValidateComponentDescriptors(nil, obs, states, secDash, schema); err == nil {
		t.Fatal("expected x-secret-ref widget rejection")
	}

	// Reject secret state field
	secStateDash := &core.DashboardSpec{
		Version: 1,
		Widgets: []core.DashboardWidgetSpec{{ID: "w1", Title: "SecretState", Type: "status", Source: core.DashboardSourceSpec{Kind: "state", Ref: "release_view", Field: "internal_token"}}},
	}
	if err := core.ValidateComponentDescriptors(nil, obs, states, secStateDash, schema); err == nil {
		t.Fatal("expected secret state field rejection")
	}

	// Reject unknown required capability
	if err := core.ValidateComponentDescriptors([]core.CapabilityDecl{{Name: "raw_sql_exec", Version: "1", Required: true}}, obs, states, goodDash, schema); err == nil {
		t.Fatal("expected unknown required capability rejection")
	}

	// Reject forbidden high-cardinality metric dimension
	badObs := &core.ObservabilitySpec{
		Metrics: []core.MetricDescriptor{{
			Name: "bad_m", Type: "counter",
			Dimensions: []core.DimensionSpec{{Name: "request_id"}},
		}},
	}
	if err := core.ValidateComponentDescriptors(nil, badObs, nil, nil, schema); err == nil {
		t.Fatal("expected forbidden dimension request_id rejection")
	}
}

func runStoreAcceptanceChecks(t *testing.T, store telemetry.Store) {
	t.Helper()
	ctx := context.Background()

	// 1. Descriptor snapshot immutability across versions
	d1 := telemetry.PackageDescriptorSnapshot{
		ComponentID: "comp-x", Version: "1.0.0", PackageDigest: "sha-v1",
		Observability: &core.ObservabilitySpec{
			Metrics: []core.MetricDescriptor{
				{
					Name: "hits", Type: "counter", Unit: "count", SemanticVersion: "1",
					Dimensions: []core.DimensionSpec{{Name: "cohort", AllowedValues: []string{"stable", "canary"}}},
				},
				{Name: "active_pct", Type: "gauge", Unit: "%", Aggregation: "avg", SemanticVersion: "1"},
				{Name: "lat", Type: "histogram", Unit: "ms", Buckets: []float64{10, 100}, SemanticVersion: "1"},
			},
		},
	}
	if err := store.SaveDescriptor(ctx, d1); err != nil {
		t.Fatalf("SaveDescriptor: %v", err)
	}
	gotD1, ok, err := store.GetDescriptor(ctx, "comp-x", "1.0.0")
	if err != nil || !ok || gotD1.PackageDigest != "sha-v1" {
		t.Fatalf("GetDescriptor failed: ok=%v err=%v", ok, err)
	}

	// 2. Scoped State CAS + Stale Revision Conflict (D81, D83)
	s0 := telemetry.ScopedStateRecord{
		ComponentID: "comp-x", InstanceID: "inst-1", TenantScope: "tenant-1", StateKey: "release_view",
		ReleaseID: "rel-1", SchemaVersion: "1", Payload: map[string]any{"status": "validating"}, UpdatedByReplica: "rep-a",
	}
	s1, err := store.CompareAndSetState(ctx, 0, s0)
	if err != nil || s1.Revision != 1 {
		t.Fatalf("initial CAS 0->1 failed: %+v err=%v", s1, err)
	}
	if _, err := store.CompareAndSetState(ctx, 0, s0); !errors.Is(err, telemetry.ErrStateRevisionConflict) {
		t.Fatalf("expected ErrStateRevisionConflict on stale expectedRev=0, got %v", err)
	}
	s2Input := s1
	s2Input.Payload = map[string]any{"status": "expanded"}
	s2, err := store.CompareAndSetState(ctx, 1, s2Input)
	if err != nil || s2.Revision != 2 || s2.Payload["status"] != "expanded" {
		t.Fatalf("CAS 1->2 failed: %+v err=%v", s2, err)
	}

	// 3. Telemetry Batch Dedup, Replica Gauge Avg, Merged Histogram Quantiles & Security Sanitization
	ing := telemetry.NewIngester(store, 64, 24*time.Hour)
	defer func() { _ = ing.Close(context.Background()) }()

	nowBucket := time.Now().UTC().Truncate(time.Minute)
	batch := telemetry.TelemetryBatch{
		BatchID: "batch-dedup-1", ComponentID: "comp-x", InstanceID: "inst-1", ComponentVersion: "1.0.0",
		Logs: []telemetry.ComponentLogRecord{
			{ID: "log-1", Source: "component", ComponentID: "comp-x", InstanceID: "inst-1", ComponentVersion: "1.0.0", ReplicaID: "rep-a", TenantScope: "tenant-1", RequestID: "req-1", TraceID: "tr-1", Level: "info", Message: "Bearer sk-1234567890abcdef leaked check", Timestamp: nowBucket},
			{ID: "log-sys", Source: "worker_stdio", ComponentID: "comp-x", ComponentVersion: "1.0.0", ReplicaID: "rep-a", TenantScope: "", Level: "warn", Message: "stderr boot notice", Timestamp: nowBucket},
		},
		Spans: []telemetry.ComponentSpanRecord{
			{SpanID: "sp-1", Name: "detect", ComponentID: "comp-x", InstanceID: "inst-1", ComponentVersion: "1.0.0", ReplicaID: "rep-a", TenantScope: "tenant-1", RequestID: "req-1", TraceID: "tr-1", InvocationID: "inv-1", StartTime: nowBucket, DurationMicros: 420, Status: "ok"},
		},
		Metrics: []telemetry.MetricPointRecord{
			{ComponentID: "comp-x", InstanceID: "inst-1", ComponentVersion: "1.0.0", SemanticVersion: "1", ReplicaID: "rep-a", TenantScope: "tenant-1", MetricName: "hits", MetricType: "counter", BucketStart: nowBucket, Dimensions: map[string]string{"cohort": "canary"}, Count: 3, Value: 3},
			{ComponentID: "comp-x", InstanceID: "inst-1", ComponentVersion: "1.0.0", SemanticVersion: "1", ReplicaID: "rep-a", TenantScope: "tenant-1", MetricName: "active_pct", MetricType: "gauge", Aggregation: "avg", BucketStart: nowBucket, Count: 1, Value: 20},
			{ComponentID: "comp-x", InstanceID: "inst-1", ComponentVersion: "1.0.0", SemanticVersion: "1", ReplicaID: "rep-b", TenantScope: "tenant-1", MetricName: "active_pct", MetricType: "gauge", Aggregation: "avg", BucketStart: nowBucket.Add(time.Second), Count: 1, Value: 40},
			{ComponentID: "comp-x", InstanceID: "inst-1", ComponentVersion: "1.0.0", SemanticVersion: "1", ReplicaID: "rep-a", TenantScope: "tenant-1", MetricName: "lat", MetricType: "histogram", BucketStart: nowBucket, Count: 4, Value: 120, HistBounds: []float64{10, 100}, HistCounts: []int64{2, 2, 0}},
			// Invalid entries that MUST be rejected by governance:
			{ComponentID: "comp-x", InstanceID: "inst-1", ComponentVersion: "1.0.0", ReplicaID: "rep-a", TenantScope: "tenant-1", MetricName: "hits", MetricType: "counter", BucketStart: nowBucket, Count: 1, Value: -5},         // negative counter
			{ComponentID: "comp-x", InstanceID: "inst-1", ComponentVersion: "1.0.0", ReplicaID: "rep-a", TenantScope: "tenant-1", MetricName: "hits", MetricType: "counter", BucketStart: nowBucket, Count: 1, Value: math.NaN()}, // NaN
			{ComponentID: "comp-x", InstanceID: "inst-1", ComponentVersion: "1.0.0", ReplicaID: "rep-a", TenantScope: "tenant-1", MetricName: "undeclared_metric", MetricType: "counter", BucketStart: nowBucket, Count: 1, Value: 1},
			{ComponentID: "comp-x", InstanceID: "inst-1", ComponentVersion: "1.0.0", ReplicaID: "rep-a", TenantScope: "tenant-1", MetricName: "hits", MetricType: "counter", BucketStart: nowBucket, Dimensions: map[string]string{"cohort": "hacked_val"}, Count: 1, Value: 1},
		},
	}

	ing.Enqueue(batch, &d1)
	ing.Enqueue(batch, &d1) // duplicate batch_id!
	_ = ing.FlushNow(ctx)

	diag := ing.Diagnostics()
	if diag.DuplicateBatches != 1 || diag.InvalidEvents != 8 {
		t.Fatalf("expected DuplicateBatches=1 InvalidEvents=8, got %+v", diag)
	}

	// Verify log secret redaction & tenant scoping
	t1Logs, _, err := store.QueryComponentLogs(ctx, telemetry.LogQuery{ComponentID: "comp-x", TenantScope: "tenant-1"})
	if err != nil || len(t1Logs) != 1 || strings.Contains(t1Logs[0].Message, "sk-1234567890abcdef") {
		t.Fatalf("expected 1 redacted tenant-1 log, got err=%v logs=%+v", err, t1Logs)
	}
	// Cross-tenant query MUST NOT see tenant-1 or platform stdio logs!
	t2Logs, _, _ := store.QueryComponentLogs(ctx, telemetry.LogQuery{ComponentID: "comp-x", TenantScope: "tenant-2"})
	if len(t2Logs) != 0 {
		t.Fatalf("cross-tenant leak: tenant-2 saw %+v", t2Logs)
	}
	// Platform admin sees tenantless worker_stdio
	platLogs, _, _ := store.QueryComponentLogs(ctx, telemetry.LogQuery{ComponentID: "comp-x", AllowPlatform: true})
	if len(platLogs) != 2 {
		t.Fatalf("platform admin expected 2 logs (tenant-1 + stdio), got %d", len(platLogs))
	}

	// Verify metric aggregations: hits==3 (not 6!), active_pct avg==(20+40)/2=30 (not summed 60!), histogram p50~10
	aggs, err := store.QueryComponentMetrics(ctx, telemetry.MetricQuery{ComponentID: "comp-x", TenantScope: "tenant-1"})
	if err != nil {
		t.Fatalf("QueryComponentMetrics: %v", err)
	}
	aggByName := map[string]telemetry.MetricAggregateResult{}
	for _, a := range aggs {
		aggByName[a.MetricName] = a
	}
	if aggByName["hits"].Scalar == nil || *aggByName["hits"].Scalar != 3 {
		t.Fatalf("expected hits=3 (deduped), got %+v", aggByName["hits"])
	}
	if aggByName["active_pct"].Scalar == nil || *aggByName["active_pct"].Scalar != 30 {
		t.Fatalf("expected gauge avg=30 across 2 replicas, got %+v", aggByName["active_pct"])
	}
	if aggByName["lat"].Histogram == nil || aggByName["lat"].Histogram.Count != 4 {
		t.Fatalf("expected histogram count=4, got %+v", aggByName["lat"])
	}

	// 4. Fault Injection on Flush MUST NOT crash & MUST record FlushErrors + Dropped
	ing.SetFlushFaultHook(func() error { return errors.New("pg down") })
	ing.Enqueue(telemetry.TelemetryBatch{
		BatchID: "batch-fault-1", ComponentID: "comp-x", InstanceID: "inst-1", ComponentVersion: "1.0.0",
		Logs: []telemetry.ComponentLogRecord{{ID: "log-drop", Source: "component", ComponentID: "comp-x", Message: "lost", Timestamp: nowBucket}},
	}, &d1)
	_ = ing.FlushNow(ctx)
	if fdiag := ing.Diagnostics(); fdiag.FlushErrors == 0 || fdiag.DroppedLogs == 0 {
		t.Fatalf("expected flush error & drop counter after fault injection, got %+v", fdiag)
	}
	ing.SetFlushFaultHook(nil)
}

func TestMemoryStoreAndIngester(t *testing.T) {
	st := telemetry.NewMemoryStore()
	defer st.Close()
	runStoreAcceptanceChecks(t, st)
}

func TestPGStoreIfConfigured(t *testing.T) {
	dsn := os.Getenv("TEST_PG_DSN")
	if dsn == "" {
		dsn = os.Getenv("GATEWAY_PG_DSN")
	}
	if dsn == "" {
		t.Log("TEST_PG_DSN/GATEWAY_PG_DSN unset; PGStore exercised via ./scripts/run-m2-tests.sh")
		return
	}
	st, err := telemetry.NewPGStore(context.Background(), dsn)
	if err != nil {
		t.Fatalf("NewPGStore: %v", err)
	}
	defer st.Close()
	runStoreAcceptanceChecks(t, st)
}
