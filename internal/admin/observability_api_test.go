package admin_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelin1997/llm_gateway/internal/admin"
	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/metering"
	"github.com/lelin1997/llm_gateway/internal/telemetry"
)

type noopCanaryComp struct{ desc core.ComponentDescriptor }

func (n *noopCanaryComp) Descriptor() core.ComponentDescriptor { return n.desc }
func (n *noopCanaryComp) Register(kernel.Registrar)            {}

func TestAdminObservabilityRBACTenantIsolationAndDashboardWidgets(t *testing.T) {
	ctx := context.Background()
	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	testCompType := "test_canary_component"
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"target_percent": map[string]any{"type": "integer"},
			"api_secret_ref": map[string]any{"type": "string", "x-secret-ref": true},
		},
	}
	desc := core.ComponentDescriptor{
		Type:    testCompType,
		Version: "1.0.0",
		Schema: core.ConfigSchema{Fields: []core.FieldSchema{
			{Name: "target_percent", Type: "int"},
			{Name: "api_secret_ref", Type: "string"},
		}},
		JSONSchema: schema,
	}
	if err := reg.Register(testCompType, func(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
		return &noopCanaryComp{desc: desc}, nil
	}, desc); err != nil {
		t.Fatalf("Register testCompType: %v", err)
	}
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit}
	ledger, err := metering.NewFileLedger(filepath.Join(t.TempDir(), "obs-ledger.jsonl"))
	if err != nil {
		t.Fatalf("NewFileLedger: %v", err)
	}

	cfg := kernel.GatewayConfig{
		Version:             "cfg-obs-v1",
		PolicyVersion:       "v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants: []kernel.TenantConfig{
			{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}},
			{ID: "t2", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}},
		},
		APIKeys: []kernel.APIKeyConfig{
			{ID: "k-caller", TenantID: "t1", SubjectID: "caller-1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("caller-secret")},
			{ID: "k-t1admin", TenantID: "t1", SubjectID: "tadmin-1", Role: core.RoleTenantAdmin, KeySHA256: kernel.HashAPIKey("t1admin-secret")},
			{ID: "k-padmin", TenantID: "t1", SubjectID: "padmin-1", Role: core.RolePlatformAdmin, KeySHA256: kernel.HashAPIKey("padmin-secret")},
		},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p1",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{
					ID:      "canary-1",
					Type:    testCompType,
					Version: "1.0.0",
					Config: map[string]any{
						"target_percent": 25,
						"api_secret_ref": "super-secret-do-not-leak",
					},
				},
			},
		}},
	}

	mgr, err := kernel.NewSnapshotManager(cfg, reg, deps)
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}

	tStore := telemetry.NewMemoryStore()
	ing := telemetry.NewIngester(tStore, 64, 50*time.Millisecond)
	defer func() { _ = ing.Close(context.Background()) }()

	now := time.Now().UTC()
	if err := tStore.SaveGatewayTrace(ctx, telemetry.GatewayTraceRecord{
		RequestID: "req-t1", TraceID: "trace-t1", TenantID: "t1", PipelineID: "p1", SnapshotVersion: "cfg-obs-v1",
		Outcome: "ok", Attempts: 1, DurationMs: 42, TTFTMs: 12, Sampled: true, CreatedAt: now,
	}); err != nil {
		t.Fatalf("SaveGatewayTrace t1: %v", err)
	}
	if err := tStore.SaveGatewayTrace(ctx, telemetry.GatewayTraceRecord{
		RequestID: "req-t2", TraceID: "trace-t2", TenantID: "t2", PipelineID: "p1", SnapshotVersion: "cfg-obs-v1",
		Outcome: "ok", Attempts: 1, DurationMs: 55, Sampled: true, CreatedAt: now,
	}); err != nil {
		t.Fatalf("SaveGatewayTrace t2: %v", err)
	}

	if _, err := tStore.IngestBatch(ctx, telemetry.TelemetryBatch{
		BatchID: "b1", ComponentID: testCompType, InstanceID: "canary-1", ComponentVersion: "1.0.0", ReplicaID: "rep-1",
		Logs: []telemetry.ComponentLogRecord{
			{ID: "l-t1", Source: "component", ComponentID: testCompType, InstanceID: "canary-1", ComponentVersion: "1.0.0", ReplicaID: "rep-1", TenantScope: "t1", RequestID: "req-t1", TraceID: "trace-t1", Level: "info", Message: "t1 routed canary", Timestamp: now},
			{ID: "l-t2", Source: "component", ComponentID: testCompType, InstanceID: "canary-1", ComponentVersion: "1.0.0", ReplicaID: "rep-1", TenantScope: "t2", RequestID: "req-t2", TraceID: "trace-t2", Level: "info", Message: "t2 routed stable", Timestamp: now},
			{ID: "l-stdio", Source: "worker_stdio", ComponentID: testCompType, InstanceID: "canary-1", ComponentVersion: "1.0.0", ReplicaID: "rep-1", TenantScope: "", Level: "warn", Message: "worker stderr init", Timestamp: now},
		},
		Spans: []telemetry.ComponentSpanRecord{
			{SpanID: "sp-t1", Name: "eval_rule", ComponentID: testCompType, InstanceID: "canary-1", ComponentVersion: "1.0.0", ReplicaID: "rep-1", TenantScope: "t1", RequestID: "req-t1", TraceID: "trace-t1", StartTime: now, DurationMicros: 1200, Status: "ok"},
			{SpanID: "sp-t2", Name: "eval_rule", ComponentID: testCompType, InstanceID: "canary-1", ComponentVersion: "1.0.0", ReplicaID: "rep-1", TenantScope: "t2", RequestID: "req-t2", TraceID: "trace-t2", StartTime: now, DurationMicros: 1500, Status: "ok"},
		},
		Metrics: []telemetry.MetricPointRecord{
			{ComponentID: testCompType, InstanceID: "canary-1", ComponentVersion: "1.0.0", SemanticVersion: "v1", ReplicaID: "rep-1", TenantScope: "t1", MetricName: "req_count", MetricType: "counter", Dimensions: map[string]string{"cohort": "canary"}, Value: 15, BucketStart: now},
			{ComponentID: testCompType, InstanceID: "canary-1", ComponentVersion: "1.0.0", SemanticVersion: "v1", ReplicaID: "rep-1", TenantScope: "t1", MetricName: "req_count", MetricType: "counter", Dimensions: map[string]string{"cohort": "baseline"}, Value: 85, BucketStart: now},
			{ComponentID: testCompType, InstanceID: "canary-1", ComponentVersion: "1.0.0", SemanticVersion: "v1", ReplicaID: "rep-1", TenantScope: "t1", MetricName: "observed_pct", MetricType: "gauge", Value: 15, BucketStart: now},
			{ComponentID: testCompType, InstanceID: "canary-1", ComponentVersion: "1.0.0", SemanticVersion: "v1", ReplicaID: "rep-1", TenantScope: "t1", MetricName: "decision_ms", MetricType: "histogram", Count: 2, Value: 3.5, HistBounds: []float64{5, 10}, HistCounts: []int64{2, 2, 2}, BucketStart: now},
		},
	}); err != nil {
		t.Fatalf("IngestBatch: %v", err)
	}

	err = tStore.SaveDescriptor(ctx, telemetry.PackageDescriptorSnapshot{
		ComponentID: testCompType,
		Version:     "1.0.0",
		Schema:      schema,
		Observability: &core.ObservabilitySpec{
			Metrics: []core.MetricDescriptor{
				{Name: "req_count", Type: "counter", Dimensions: []core.DimensionSpec{{Name: "cohort"}}},
				{Name: "observed_pct", Type: "gauge", Unit: "%"},
				{Name: "decision_ms", Type: "histogram", Unit: "ms", Buckets: []float64{5, 10}},
			},
		},
		StateViews: []core.StateViewSpec{{
			Name: "release_view", TenantScoped: false,
			Fields: []core.StateFieldSpec{
				{Name: "status", Type: "status"},
				{Name: "progress", Type: "progress"},
				{Name: "over_progress", Type: "progress"},
				{Name: "zero_progress", Type: "progress"},
				{Name: "missing_field", Type: "string"},
				{Name: "steps", Type: "steps"},
			},
		}},
		Dashboard: &core.DashboardSpec{
			Widgets: []core.DashboardWidgetSpec{
				{ID: "w_cfg", Title: "Target %", Type: "number", Source: core.DashboardSourceSpec{Kind: "config", Ref: "target_percent"}},
				{ID: "w_cfg_secret", Title: "Secret", Type: "number", Source: core.DashboardSourceSpec{Kind: "config", Ref: "api_secret_ref"}},
				{ID: "w_ts", Title: "Obs %", Type: "timeseries", Source: core.DashboardSourceSpec{Kind: "metric", Ref: "observed_pct"}},
				{ID: "w_dist", Title: "Cohort Share", Type: "distribution", Source: core.DashboardSourceSpec{Kind: "metric", Ref: "req_count"}},
				{ID: "w_tbl", Title: "Decision Latency", Type: "table", Source: core.DashboardSourceSpec{Kind: "metric", Ref: "decision_ms"}},
				{ID: "w_prog", Title: "Validation Progress", Type: "progress", Unit: "req", Source: core.DashboardSourceSpec{Kind: "state", Ref: "release_view", Field: "progress"}},
				{ID: "w_prog_oor", Title: "Over Range", Type: "progress", Source: core.DashboardSourceSpec{Kind: "state", Ref: "release_view", Field: "over_progress"}},
				{ID: "w_prog_zero", Title: "Zero Denom", Type: "progress", Source: core.DashboardSourceSpec{Kind: "state", Ref: "release_view", Field: "zero_progress"}},
				{ID: "w_status", Title: "Stage Status", Type: "status", Source: core.DashboardSourceSpec{Kind: "state", Ref: "release_view", Field: "status"}},
				{ID: "w_missing", Title: "Unknown State", Type: "status", Source: core.DashboardSourceSpec{Kind: "state", Ref: "release_view", Field: "missing_field"}},
				{ID: "w_steps", Title: "Rollout Steps", Type: "steps", Source: core.DashboardSourceSpec{Kind: "state", Ref: "release_view", Field: "steps"}},
			},
		},
	})
	if err != nil {
		t.Fatalf("SaveDescriptor 1.0.0: %v", err)
	}
	err = tStore.SaveDescriptor(ctx, telemetry.PackageDescriptorSnapshot{
		ComponentID: testCompType,
		Version:     "0.9.0",
		Observability: &core.ObservabilitySpec{
			Metrics: []core.MetricDescriptor{{Name: "legacy_metric", Type: "counter", Display: "number"}},
		},
	})
	if err != nil {
		t.Fatalf("SaveDescriptor 0.9.0: %v", err)
	}

	_, err = tStore.CompareAndSetState(ctx, 0, telemetry.ScopedStateRecord{
		ComponentID:      testCompType,
		InstanceID:       "canary-1",
		TenantScope:      "",
		StateKey:         "release_view",
		UpdatedByReplica: "rep-1",
		Payload: map[string]any{
			"status":        "validating",
			"progress":      map[string]any{"current": 50, "total": 100, "unit": "req"},
			"over_progress": map[string]any{"current": 130, "total": 100, "unit": "req"},
			"zero_progress": map[string]any{"current": 10, "total": 0, "unit": "req"},
			"steps": []any{
				map[string]any{"id": "s1", "label": "Stage 1", "status": "succeeded"},
				map[string]any{"id": "s2", "label": "Stage 2", "status": "running"},
			},
		},
	})
	if err != nil {
		t.Fatalf("CompareAndSetState: %v", err)
	}

	adm := admin.NewHandler(mgr, reg, deps, metrics, audit, ledger, cfg)
	adm.SetObservability(tStore, ing)

	doGet := func(path, token string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		adm.ServeHTTP(w, req)
		return w
	}

	// 1. Caller denied everywhere
	for _, path := range []string{
		"/api/v1/traces",
		"/api/v1/traces/detail?request_id=req-t1",
		"/api/v1/components/logs?component_id=" + testCompType,
		"/api/v1/components/traces?component_id=" + testCompType,
		"/api/v1/components/metrics?component_id=" + testCompType,
		"/api/v1/components/dashboard?component_id=" + testCompType,
		"/api/v1/telemetry/diagnostics",
	} {
		if resp := doGet(path, "caller-secret"); resp.Code != http.StatusForbidden {
			t.Fatalf("caller %s status = %d, want 403", path, resp.Code)
		}
	}

	// 2. TenantAdmin t1 cross-tenant isolation
	if resp := doGet("/api/v1/traces?tenant_id=t2", "t1admin-secret"); resp.Code != http.StatusForbidden {
		t.Fatalf("t1admin querying t2 traces = %d, want 403", resp.Code)
	}
	if resp := doGet("/api/v1/traces/detail?request_id=req-t2", "t1admin-secret"); resp.Code != http.StatusForbidden {
		t.Fatalf("t1admin querying t2 trace detail = %d, want 403", resp.Code)
	}
	if resp := doGet("/api/v1/components/logs?component_id="+testCompType+"&tenant_id=t2", "t1admin-secret"); resp.Code != http.StatusForbidden {
		t.Fatalf("t1admin querying t2 component logs = %d, want 403", resp.Code)
	}
	if resp := doGet("/api/v1/telemetry/diagnostics", "t1admin-secret"); resp.Code != http.StatusForbidden {
		t.Fatalf("t1admin querying cluster diagnostics = %d, want 403", resp.Code)
	}

	// t1admin queries logs without tenant filter -> receives ONLY t1 log (never t2 or tenantless worker_stdio)
	resp := doGet("/api/v1/components/logs?component_id="+testCompType, "t1admin-secret")
	if resp.Code != http.StatusOK {
		t.Fatalf("t1admin logs status = %d: %s", resp.Code, resp.Body.String())
	}
	var logOut struct {
		Logs []telemetry.ComponentLogRecord `json:"logs"`
	}
	_ = json.Unmarshal(resp.Body.Bytes(), &logOut)
	if len(logOut.Logs) != 1 || logOut.Logs[0].ID != "l-t1" {
		t.Fatalf("t1admin logs = %+v, want strictly [l-t1]", logOut.Logs)
	}

	// t1admin cannot read platform-level (non-tenant-scoped) state via dashboard
	tDashResp := doGet("/api/v1/components/dashboard?pipeline_id=p1&instance_id=canary-1&component_id="+testCompType+"&version=1.0.0", "t1admin-secret")
	if tDashResp.Code != http.StatusOK {
		t.Fatalf("t1admin dashboard status = %d", tDashResp.Code)
	}
	var tDashOut struct {
		Widgets []admin.ResolvedWidget `json:"widgets"`
	}
	_ = json.Unmarshal(tDashResp.Body.Bytes(), &tDashOut)
	for _, w := range tDashOut.Widgets {
		if w.ID == "w_status" && w.Status == "ok" {
			t.Fatalf("t1admin must NOT read platform-level non-tenant-scoped state! %+v", w)
		}
	}

	// platform_admin sees all 3 logs (including worker_stdio) and cluster diagnostics
	pLogResp := doGet("/api/v1/components/logs?component_id="+testCompType, "padmin-secret")
	if pLogResp.Code != http.StatusOK {
		t.Fatalf("padmin logs status = %d", pLogResp.Code)
	}
	_ = json.Unmarshal(pLogResp.Body.Bytes(), &logOut)
	if len(logOut.Logs) != 3 {
		t.Fatalf("padmin logs count = %d, want 3", len(logOut.Logs))
	}
	if diagResp := doGet("/api/v1/telemetry/diagnostics", "padmin-secret"); diagResp.Code != http.StatusOK {
		t.Fatalf("padmin diagnostics = %d", diagResp.Code)
	}

	// 3. Dashboard resolution checks all 7 widget types + secret redaction + out_of_range + no_data/unknown
	dashResp := doGet("/api/v1/components/dashboard?pipeline_id=p1&instance_id=canary-1&component_id="+testCompType+"&version=1.0.0", "padmin-secret")
	if dashResp.Code != http.StatusOK {
		t.Fatalf("dashboard status = %d: %s", dashResp.Code, dashResp.Body.String())
	}
	var dashOut struct {
		Version string                 `json:"version"`
		Widgets []admin.ResolvedWidget `json:"widgets"`
	}
	if err := json.Unmarshal(dashResp.Body.Bytes(), &dashOut); err != nil {
		t.Fatalf("decode dashboard: %v", err)
	}
	byID := map[string]int{}
	for i, w := range dashOut.Widgets {
		byID[w.ID] = i
	}
	if dashOut.Widgets[byID["w_cfg"]].Status != "ok" {
		t.Fatalf("w_cfg status = %q", dashOut.Widgets[byID["w_cfg"]].Status)
	}
	if w := dashOut.Widgets[byID["w_cfg_secret"]]; w.Status != "unavailable" || w.Value != nil {
		t.Fatalf("secret config field leaked! %+v", w)
	}
	if len(dashOut.Widgets[byID["w_ts"]].Series) == 0 {
		t.Fatalf("expected timeseries points")
	}
	if len(dashOut.Widgets[byID["w_dist"]].Dist) != 2 {
		t.Fatalf("expected 2 distribution slices, got %d", len(dashOut.Widgets[byID["w_dist"]].Dist))
	}
	if dashOut.Widgets[byID["w_tbl"]].Histogram == nil {
		t.Fatalf("expected histogram table summary")
	}
	if p := dashOut.Widgets[byID["w_prog"]].Progress; p == nil || *p.Current != 50 || *p.Total != 100 || *p.Percent != 50 || p.OutOfRange {
		t.Fatalf("w_prog unexpected: %+v", p)
	}
	if p := dashOut.Widgets[byID["w_prog_oor"]].Progress; p == nil || *p.Current != 130 || *p.Percent != 100 || !p.OutOfRange {
		t.Fatalf("w_prog_oor should keep exact 130, clamp percent=100, set OutOfRange=true: %+v", p)
	}
	if p := dashOut.Widgets[byID["w_prog_zero"]].Progress; p == nil || !p.OutOfRange || p.Percent != nil {
		t.Fatalf("w_prog_zero should flag OutOfRange=true and Percent=nil on total<=0: %+v", p)
	}
	if sb := dashOut.Widgets[byID["w_status"]].StateBadge; sb == nil || sb.RawStatus != "validating" {
		t.Fatalf("w_status unexpected: %+v", sb)
	}
	if m := dashOut.Widgets[byID["w_missing"]]; m.Status != "unknown" {
		t.Fatalf("w_missing should be unknown (never zero-filled), got %q", m.Status)
	}
	if st := dashOut.Widgets[byID["w_steps"]].Steps; len(st) != 2 || st[1].Status != "running" {
		t.Fatalf("w_steps unexpected: %+v", st)
	}

	// 4. Historical uninstalled package version v0.9.0 renders synthesized widget with no_data (zero crash)
	histResp := doGet("/api/v1/components/dashboard?component_id="+testCompType+"&version=0.9.0", "padmin-secret")
	if histResp.Code != http.StatusOK {
		t.Fatalf("historical dashboard status = %d: %s", histResp.Code, histResp.Body.String())
	}
	if err := json.Unmarshal(histResp.Body.Bytes(), &dashOut); err != nil {
		t.Fatalf("decode historical: %v", err)
	}
	if dashOut.Version != "0.9.0" || len(dashOut.Widgets) != 1 || dashOut.Widgets[0].Status != "no_data" {
		t.Fatalf("historical 0.9.0 dashboard = %+v, want auto metric widget status=no_data", dashOut)
	}
}
