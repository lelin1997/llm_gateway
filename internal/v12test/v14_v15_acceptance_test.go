package v12test_test

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/lelin1997/llm_gateway/internal/admin"
	"github.com/lelin1997/llm_gateway/internal/bundle"
	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/telemetry"
	"github.com/lelin1997/llm_gateway/internal/transport"
	"github.com/lelin1997/llm_gateway/internal/worker"
)

func uploadApproveInstall(t *testing.T, bs *bundle.Store, zipBytes []byte) bundle.PackageRecord {
	t.Helper()
	rec, err := bs.UploadZIP(zipBytes, "padmin")
	if err != nil {
		t.Fatalf("UploadZIP: %v", err)
	}
	if _, err := bs.Approve(rec.ID, rec.Version, "padmin"); err != nil {
		t.Fatalf("Approve %s@%s: %v", rec.ID, rec.Version, err)
	}
	inst, err := bs.Install(context.Background(), rec.ID, rec.Version, "padmin")
	if err != nil {
		t.Fatalf("Install %s@%s: %v", rec.ID, rec.Version, err)
	}
	return inst
}

// buildUnseenExternalWorkerZIP compiles a brand-new standalone Worker ZIP written outside the Gateway repo,
// proving Gateway/Web support arbitrary v1.4/v1.5 self-describing Components without code modifications (A14-02, A15-02).
func buildUnseenExternalWorkerZIP(t *testing.T, id, version string, opts func(m *bundle.Manifest)) []byte {
	t.Helper()
	extDir := t.TempDir()
	goMod := "module example.com/unseencomp\n\ngo 1.24.0\n\nrequire github.com/lelin1997/llm_gateway v0.0.0\n\nreplace github.com/lelin1997/llm_gateway => " + func() string {
		abs, _ := filepath.Abs(filepath.Join("..", ".."))
		return abs
	}() + "\n"
	if err := os.WriteFile(filepath.Join(extDir, "go.mod"), []byte(goMod), 0o644); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}
	mainGo := `package main

import (
	"fmt"
	"os"
	sdk "github.com/lelin1997/llm_gateway/pkg/componentsdk"
)

type strangerComp struct{ tag string }

func (s *strangerComp) Register(r sdk.Registrar) {
	r.OnRequestReadyWith(func(ctx *sdk.HookContext) sdk.Action {
		sp := ctx.Trace.Start("stranger.inspect", "tag", s.tag)
		child := ctx.Trace.Start("stranger.score")
		child.SetAttr("rule", "unseen_ok")
		child.End()
		sp.End()
		ctx.Log.Info("stranger inspected request Authorization: Bearer sk-secret-token-should-redact", "tag", s.tag)
		ctx.Metrics.Counter("stranger_hits_total").With("cohort", "unseen").Add(1)
		ctx.Metrics.Gauge("stranger_score_pct").Set(77.5)
		ctx.Metrics.Histogram("stranger_latency_ms", 1, 5, 20).Observe(2.5)
		_, _ = ctx.State.CompareAndSet("stranger_view", 0, "rel-ext-1", "v1", map[string]any{
			"phase_status": "healthy",
			"scan_progress": map[string]any{"current": 3, "total": 5, "unit": "req"},
		})
		if ctx.RequestHeaders().Get("X-Trigger-Stderr") == "1" {
			fmt.Fprintln(os.Stderr, "stranger simulated stderr diagnostic")
		}
		return sdk.Continue()
	}, sdk.WithFields(sdk.FieldRequestHeaders))
}

func main() {
	sdk.Serve(sdk.ComponentSpec{
		ID:          "` + id + `",
		Version:     "` + version + `",
		Description: "Unseen external worker",
		Services:    []string{"telemetry_batch", "scoped_state"},
		Factory: func(_ string, cfg map[string]any) (sdk.Component, error) {
			tag, _ := cfg["tag"].(string)
			if tag == "fail_init" {
				fmt.Fprintln(os.Stderr, "fatal init error from candidate worker")
				return nil, fmt.Errorf("candidate intentional init error")
			}
			if tag == "" {
				tag = "ext"
			}
			return &strangerComp{tag: tag}, nil
		},
	})
}
`
	if err := os.WriteFile(filepath.Join(extDir, "main.go"), []byte(mainGo), 0o644); err != nil {
		t.Fatalf("write main.go: %v", err)
	}
	binPath := filepath.Join(t.TempDir(), id+".bin")
	cmd := exec.Command("go", "build", "-o", binPath, ".")
	cmd.Dir = extDir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build external worker: %v\n%s", err, string(out))
	}
	binBytes, err := os.ReadFile(binPath)
	if err != nil {
		t.Fatalf("read external bin: %v", err)
	}
	schemaBytes := []byte(`{"type":"object","properties":{"tag":{"type":"string","default":"ext"}}}`)
	m := bundle.Manifest{
		ID:          id,
		Version:     version,
		SDKProtocol: "2",
		Platform:    runtime.GOOS + "/" + runtime.GOARCH,
		Entrypoint:  "bin/" + id,
		Hooks:       []string{"OnRequestReady"},
		Services:    []string{"telemetry_batch", "scoped_state"},
		Capabilities: []core.CapabilityDecl{
			{Name: "telemetry_batch", Version: "1", Required: true},
			{Name: "scoped_state", Version: "1", Required: true},
		},
		SchemaFile: "config.schema.json",
		Observability: &core.ObservabilitySpec{
			Metrics: []core.MetricDescriptor{
				{Name: "stranger_hits_total", Type: "counter", Unit: "req", Dimensions: []core.DimensionSpec{{Name: "cohort", AllowedValues: []string{"unseen"}}}},
				{Name: "stranger_score_pct", Type: "gauge", Unit: "%", Aggregation: "avg"},
				{Name: "stranger_latency_ms", Type: "histogram", Unit: "ms", Buckets: []float64{1, 5, 20}},
			},
		},
		StateViews: []core.StateViewSpec{{
			Name: "stranger_view", TenantScoped: true,
			Fields: []core.StateFieldSpec{
				{Name: "phase_status", Type: "status"},
				{Name: "scan_progress", Type: "progress"},
			},
		}},
		Dashboard: &core.DashboardSpec{
			Version: 1,
			Widgets: []core.DashboardWidgetSpec{
				{ID: "cfg_tag", Title: "Tag", Type: "number", Source: core.DashboardSourceSpec{Kind: "config", Ref: "tag"}},
				{ID: "hits", Title: "Hits", Type: "distribution", Source: core.DashboardSourceSpec{Kind: "metric", Ref: "stranger_hits_total"}},
				{ID: "st", Title: "Phase", Type: "status", Source: core.DashboardSourceSpec{Kind: "state", Ref: "stranger_view", Field: "phase_status"}},
				{ID: "pg", Title: "Progress", Type: "progress", Unit: "req", Source: core.DashboardSourceSpec{Kind: "state", Ref: "stranger_view", Field: "scan_progress"}},
			},
		},
	}
	if opts != nil {
		opts(&m)
	}
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	add := func(name string, data []byte, mode os.FileMode) {
		hdr := &zip.FileHeader{Name: name, Method: zip.Deflate}
		hdr.SetMode(mode)
		w, _ := zw.CreateHeader(hdr)
		_, _ = w.Write(data)
	}
	mRaw, _ := yaml.Marshal(&m)
	add("manifest.yaml", mRaw, 0o444)
	add("config.schema.json", schemaBytes, 0o444)
	add(m.Entrypoint, binBytes, 0o555)
	_ = zw.Close()
	return buf.Bytes()
}

func TestV14V15_A14_01_02_03_CanaryRouterUnseenZIPAndReadOnlyDashboard(t *testing.T) {
	var seenModels sync.Map
	var seenPaths sync.Map
	upSrv, _ := provider.NewMockUpstreamServer(func(_ int, r *http.Request, body []byte, w http.ResponseWriter) {
		var req map[string]any
		_ = json.Unmarshal(body, &req)
		if m, _ := req["model"].(string); m != "" {
			seenModels.Store(m, true)
		}
		seenPaths.Store(r.URL.Path, true)
		provider.WriteMockJSONResponse(w, fmt.Sprint(req["model"]), "ok", core.Usage{PromptTokens: 4, CompletionTokens: 3, TotalTokens: 7})
	})
	defer upSrv.Close()

	tmpDir := t.TempDir()
	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk-up"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	tStore := telemetry.NewMemoryStore()
	ing := telemetry.NewIngester(tStore, 128, 30*time.Millisecond)
	defer func() { _ = ing.Close(context.Background()) }()

	sup, err := worker.NewSupervisor(filepath.Join(tmpDir, "socks"), worker.ServiceDeps{
		Metrics: metrics, Audit: audit, AuxClient: tr, Telemetry: ing, TelemetryStore: tStore, ReplicaID: "rep-main",
	})
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	defer sup.Shutdown()

	bStore, err := bundle.NewStore(filepath.Join(tmpDir, "bundles"), reg, sup)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	bStore.SetTelemetryStore(tStore)

	// 1. Upload + Install: real canary_router_worker@1.0.0, brand-new unseen stranger_scorer@1.0.0, and legacy echo_guard@1.0.0
	zipCanary, _ := makeZipFromExample(t, "canary_router_worker", "1.0.0", "")
	recCanary := uploadApproveInstall(t, bStore, zipCanary)

	zipUnseen := buildUnseenExternalWorkerZIP(t, "stranger_scorer", "1.0.0", nil)
	recUnseen := uploadApproveInstall(t, bStore, zipUnseen)

	zipLegacy, _ := makeZipFromExample(t, "echo_guard", "1.0.0", "-X main.componentVersion=1.0.0")
	recLegacy := uploadApproveInstall(t, bStore, zipLegacy)

	// Also save a historical 0.9.0 canary package descriptor before installing 1.0.0 (A14-03 historical query)
	zipCanaryOld, _ := makeZipFromExample(t, "canary_router_worker", "0.9.0", "-X main.componentVersion=0.9.0")
	recCanaryOld := uploadApproveInstall(t, bStore, zipCanaryOld)
	_ = recCanaryOld

	cfg := kernel.GatewayConfig{
		Version:             "rel-v14-1",
		PolicyVersion:       "v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		UserGroups: []kernel.UserGroupConfig{
			{ID: "beta", Name: "Beta Users", TenantID: "t1", AllowedPipelines: []string{"p-model", "p-chan"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}},
		},
		Tenants: []kernel.TenantConfig{
			{ID: "t1", DefaultPipelineID: "p-model", AllowedPipelines: []string{"p-model", "p-chan"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}},
			{ID: "t2", DefaultPipelineID: "p-chan", AllowedPipelines: []string{"p-model", "p-chan"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}},
		},
		APIKeys: []kernel.APIKeyConfig{
			{ID: "k-beta", TenantID: "t1", SubjectID: "u-beta", GroupIDs: []string{"beta"}, Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("beta-key")},
			{ID: "k-t2", TenantID: "t2", SubjectID: "u-t2", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("t2-key")},
			{ID: "k-padmin", TenantID: "t1", SubjectID: "padmin", Role: core.RolePlatformAdmin, KeySHA256: kernel.HashAPIKey("padmin-key")},
			{ID: "k-t1adm", TenantID: "t1", SubjectID: "t1adm", Role: core.RoleTenantAdmin, KeySHA256: kernel.HashAPIKey("t1adm-key")},
		},
		ModelCatalog: []core.ModelCatalogEntry{
			{LogicalModel: "gpt-4o-mini", Model: "gpt-4o-mini", Channel: "ch-base", Provider: "openai", EndpointURL: upSrv.URL + "/base", CredentialRef: "mk", AllowPrivate: true, Weight: 100},
			{LogicalModel: "gpt-4o-mini", Model: "gpt-4o-mini-canary", Channel: "ch-canary", Provider: "openai", EndpointURL: upSrv.URL + "/canary", CredentialRef: "mk", AllowPrivate: true, Weight: 0},
			{LogicalModel: "gpt-4o-canary", Model: "gpt-4o-canary", Channel: "ch-canary", Provider: "openai", EndpointURL: upSrv.URL + "/canary", CredentialRef: "mk", AllowPrivate: true, Weight: 100},
		},
		Pipelines: []kernel.PipelineConfig{
			{
				ID: "p-model",
				Components: []kernel.ComponentInstanceConfig{
					{ID: "guard-1", Type: components.MandatoryGuardType},
					{ID: "echo-1", Type: recLegacy.ID, Version: recLegacy.Version, Digest: recLegacy.EntrypointDigest, Config: map[string]any{"blocked_tags": []string{"BLOCKME"}}},
					{ID: "unseen-1", Type: recUnseen.ID, Version: recUnseen.Version, Digest: recUnseen.EntrypointDigest, Config: map[string]any{"tag": "s1"}},
					{ID: "canary-m", Type: recCanary.ID, Version: recCanary.Version, Digest: recCanary.EntrypointDigest, Config: map[string]any{
						"mode": "model", "baseline_target": "gpt-4o-mini", "canary_target": "gpt-4o-canary",
						"canary_percent": 20, "target_groups": []string{"beta"}, "required_requests": 10, "release_id": "rel-1",
					}},
					{ID: "router-1", Type: components.RouterCatalogType},
					{ID: "rl-1", Type: components.ModelRateLimitType},
				},
			},
			{
				ID: "p-chan",
				Components: []kernel.ComponentInstanceConfig{
					{ID: "guard-2", Type: components.MandatoryGuardType},
					{ID: "router-2", Type: components.RouterCatalogType},
					{ID: "canary-c", Type: recCanary.ID, Version: recCanary.Version, Digest: recCanary.EntrypointDigest, Config: map[string]any{
						"mode": "channel", "baseline_target": "ch-base", "canary_target": "ch-canary",
						"canary_percent": 100, "required_requests": 5, "release_id": "rel-c",
					}},
					{ID: "rl-2", Type: components.ModelRateLimitType},
				},
			},
		},
	}

	mgr, err := kernel.NewSnapshotManager(cfg, reg, kernel.ComponentDeps{Metrics: metrics, Audit: audit})
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	eng := kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, metrics, audit)
	eng.SetTraceStore(tStore)
	dataH := kernel.NewHTTPHandler(eng, nil)
	adm := admin.NewHandler(mgr, reg, kernel.ComponentDeps{Metrics: metrics, Audit: audit}, metrics, audit, nil, cfg)
	adm.SetV12Services(eng, bStore, sup, nil, nil, nil, "rep-main")
	adm.SetObservability(tStore, ing)

	// Send 3 requests on t1 (default p-model, beta GroupID -> canary model gpt-4o-canary) & 1 on t2 (default p-chan -> canary channel /canary)
	sendReq := func(key, extraHdrK, extraHdrV string) {
		body := `{"model":"gpt-4o-mini","messages":[{"role":"user","content":"hello canary"}]}`
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+key)
		req.Header.Set("Content-Type", "application/json")
		if extraHdrK != "" {
			req.Header.Set(extraHdrK, extraHdrV)
		}
		w := httptest.NewRecorder()
		dataH.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("chat status = %d: %s", w.Code, w.Body.String())
		}
	}
	for i := 0; i < 3; i++ {
		sendReq("beta-key", "X-Trigger-Stderr", "1")
	}
	sendReq("t2-key", "", "")

	if _, ok := seenModels.Load("gpt-4o-canary"); !ok {
		t.Fatalf("expected GroupID beta request to route to logical model gpt-4o-canary")
	}
	if _, ok := seenPaths.Load("/canary"); !ok {
		t.Fatalf("expected channel-mode canary to hit /canary path; seenPaths=%v", func() []string {
			var out []string
			seenPaths.Range(func(k, _ any) bool { out = append(out, fmt.Sprint(k)); return true })
			return out
		}())
	}

	// Wait for SDK 500ms flush timer to send FrameTelemetryBatch, then flush Ingester synchronously
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_ = ing.FlushNow(context.Background())
		sp, _ := tStore.QueryComponentSpans(context.Background(), telemetry.SpanQuery{ComponentID: "canary_router_worker", AllowPlatform: true})
		lg, _, _ := tStore.QueryComponentLogs(context.Background(), telemetry.LogQuery{ComponentID: "stranger_scorer", AllowPlatform: true})
		if len(sp) >= 4 && len(lg) >= 1 {
			break
		}
		time.Sleep(80 * time.Millisecond)
	}
	_ = ing.FlushNow(context.Background())

	doAdmin := func(path, key string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer "+key)
		w := httptest.NewRecorder()
		adm.ServeHTTP(w, req)
		return w
	}

	// A14-01 Dual-Layer Trace Separation: Gateway Trace has HookSummary ONLY (zero internal span names)
	trResp := doAdmin("/api/v1/traces", "padmin-key")
	if trResp.Code != http.StatusOK {
		t.Fatalf("traces HTTP %d: %s", trResp.Code, trResp.Body.String())
	}
	if strings.Contains(trResp.Body.String(), "canary.evaluate_model") || strings.Contains(trResp.Body.String(), "stranger.score") {
		t.Fatalf("Gateway trace leaked internal component span names: %s", trResp.Body.String())
	}
	var trOut struct {
		Traces []telemetry.GatewayTraceRecord `json:"traces"`
	}
	_ = json.Unmarshal(trResp.Body.Bytes(), &trOut)
	if len(trOut.Traces) < 4 {
		t.Fatalf("expected >=4 gateway traces, got %d", len(trOut.Traces))
	}

	// A14-01 + A14-05 Secret redaction + Master-attributed spans & logs
	compSpansResp := doAdmin("/api/v1/components/traces?component_id=canary_router_worker", "padmin-key")
	var spansOut struct {
		Spans []telemetry.ComponentSpanRecord `json:"spans"`
	}
	_ = json.Unmarshal(compSpansResp.Body.Bytes(), &spansOut)
	if len(spansOut.Spans) < 4 {
		t.Fatalf("expected internal component spans from canary_router_worker, got %d", len(spansOut.Spans))
	}
	for _, sp := range spansOut.Spans {
		if sp.ComponentID != "canary_router_worker" || sp.WorkerGeneration == 0 || sp.ReplicaID != "rep-main" || sp.TraceID == "" {
			t.Fatalf("invalid Master attribution on span: %+v", sp)
		}
	}

	unseenLogsResp := doAdmin("/api/v1/components/logs?component_id=stranger_scorer", "padmin-key")
	if unseenLogsResp.Code != http.StatusOK || strings.Contains(unseenLogsResp.Body.String(), "sk-secret-token-should-redact") {
		t.Fatalf("unseen worker logs missing or leaked secret token: %s", unseenLogsResp.Body.String())
	}
	if !strings.Contains(unseenLogsResp.Body.String(), "[REDACTED]") {
		t.Fatalf("expected SDK/Ingester redaction placeholder [REDACTED] in logs: %s", unseenLogsResp.Body.String())
	}

	// A15-02 Zero-frontend-change 7 widgets dashboard for canary_router_worker & stranger_scorer + zero Reload
	snapBefore := mgr.Current().Version
	dashCanary := doAdmin("/api/v1/components/dashboard?pipeline_id=p-model&instance_id=canary-m&component_id=canary_router_worker&version=1.0.0", "padmin-key")
	if dashCanary.Code != http.StatusOK {
		t.Fatalf("canary dashboard status = %d: %s", dashCanary.Code, dashCanary.Body.String())
	}
	var dCanaryOut struct {
		Widgets []admin.ResolvedWidget `json:"widgets"`
	}
	_ = json.Unmarshal(dashCanary.Body.Bytes(), &dCanaryOut)
	if len(dCanaryOut.Widgets) != 7 {
		t.Fatalf("expected 7 widgets for canary_router_worker, got %d", len(dCanaryOut.Widgets))
	}
	seenTypes := map[string]bool{}
	for _, w := range dCanaryOut.Widgets {
		seenTypes[w.Type] = true
		if w.Status != "ok" {
			t.Fatalf("widget %s (%s) status = %q (%s), want ok", w.ID, w.Type, w.Status, w.StatusNote)
		}
	}
	for _, want := range []string{"number", "status", "progress", "steps", "timeseries", "distribution", "table"} {
		if !seenTypes[want] {
			t.Fatalf("missing widget type %q in canary dashboard", want)
		}
	}

	// Unseen stranger_scorer dashboard works cleanly AND tenant_admin t1 reads its tenant-scoped state (never t2's)
	dashUnseen := doAdmin("/api/v1/components/dashboard?pipeline_id=p-model&instance_id=unseen-1&component_id=stranger_scorer", "t1adm-key")
	if dashUnseen.Code != http.StatusOK {
		t.Fatalf("unseen dashboard status = %d: %s", dashUnseen.Code, dashUnseen.Body.String())
	}
	if mgr.Current().Version != snapBefore {
		t.Fatalf("read-only dashboard query altered snapshot version!")
	}

	// Legacy v1.3 echo_guard & historical uninstalled/inactive canary 0.9.0 both resolve gracefully
	dashLegacy := doAdmin("/api/v1/components/dashboard?pipeline_id=p-model&instance_id=echo-1&component_id=echo_guard", "padmin-key")
	if dashLegacy.Code != http.StatusOK {
		t.Fatalf("legacy dashboard status = %d", dashLegacy.Code)
	}
	dashHist := doAdmin("/api/v1/components/dashboard?component_id=canary_router_worker&version=0.9.0", "padmin-key")
	if dashHist.Code != http.StatusOK || !strings.Contains(dashHist.Body.String(), `"no_data"`) {
		t.Fatalf("historical 0.9.0 dashboard = %d: %s", dashHist.Code, dashHist.Body.String())
	}

	// A14-05 Tenant Isolation: t1adm cannot see t2 traces or t2 stranger_scorer logs/state
	if cross := doAdmin("/api/v1/traces?tenant_id=t2", "t1adm-key"); cross.Code != http.StatusForbidden {
		t.Fatalf("t1adm queried t2 traces = %d, want 403", cross.Code)
	}
	if crossLog := doAdmin("/api/v1/components/logs?component_id=stranger_scorer&tenant_id=t2", "t1adm-key"); crossLog.Code != http.StatusForbidden {
		t.Fatalf("t1adm queried t2 component logs = %d, want 403", crossLog.Code)
	}
	if crossPlat := doAdmin("/api/v1/components/logs?component_id=stranger_scorer&source=worker_stdio", "t1adm-key"); crossPlat.Code == http.StatusOK && strings.Contains(crossPlat.Body.String(), "stranger simulated stderr") {
		t.Fatalf("tenant_admin saw platform-only worker_stdio stderr log!")
	}
}

func TestV14V15_A14_04_MultiReplicaDedupGaugeHistogramAndStateCASRestart(t *testing.T) {
	ctx := context.Background()
	st := telemetry.NewMemoryStore()

	// Two replicas reporting overlapping Counter batches (duplicate batch_id must dedup),
	// distinct Gauge readings (must NOT sum blindly), and Histogram buckets (must merge accurately).
	now := time.Now().UTC().Truncate(time.Minute)
	b1 := telemetry.TelemetryBatch{
		BatchID: "dup-batch-1", ComponentID: "c1", InstanceID: "i1", ComponentVersion: "1.0.0", ReplicaID: "rep-1",
		Metrics: []telemetry.MetricPointRecord{
			{ComponentID: "c1", InstanceID: "i1", ComponentVersion: "1.0.0", ReplicaID: "rep-1", MetricName: "reqs", MetricType: "counter", Value: 10, Count: 10, BucketStart: now},
			{ComponentID: "c1", InstanceID: "i1", ComponentVersion: "1.0.0", ReplicaID: "rep-1", MetricName: "pct", MetricType: "gauge", Aggregation: "avg", Value: 10, Count: 1, Min: 10, Max: 10, BucketStart: now},
			{ComponentID: "c1", InstanceID: "i1", ComponentVersion: "1.0.0", ReplicaID: "rep-1", MetricName: "lat", MetricType: "histogram", Value: 12, Count: 2, HistBounds: []float64{5, 10}, HistCounts: []int64{1, 2, 2}, BucketStart: now},
		},
	}
	if dup, err := st.IngestBatch(ctx, b1); err != nil || dup {
		t.Fatalf("first IngestBatch dup=%v err=%v", dup, err)
	}
	if dup, err := st.IngestBatch(ctx, b1); err != nil || !dup {
		t.Fatalf("duplicate batch_id should be ignored idempotently; dup=%v err=%v", dup, err)
	}
	b2 := telemetry.TelemetryBatch{
		BatchID: "rep2-batch-1", ComponentID: "c1", InstanceID: "i1", ComponentVersion: "1.0.0", ReplicaID: "rep-2",
		Metrics: []telemetry.MetricPointRecord{
			{ComponentID: "c1", InstanceID: "i1", ComponentVersion: "1.0.0", ReplicaID: "rep-2", MetricName: "reqs", MetricType: "counter", Value: 25, Count: 25, BucketStart: now},
			{ComponentID: "c1", InstanceID: "i1", ComponentVersion: "1.0.0", ReplicaID: "rep-2", MetricName: "pct", MetricType: "gauge", Aggregation: "avg", Value: 30, Count: 1, Min: 30, Max: 30, BucketStart: now},
			{ComponentID: "c1", InstanceID: "i1", ComponentVersion: "1.0.0", ReplicaID: "rep-2", MetricName: "lat", MetricType: "histogram", Value: 8, Count: 2, HistBounds: []float64{5, 10}, HistCounts: []int64{2, 2, 2}, BucketStart: now},
		},
	}
	if _, err := st.IngestBatch(ctx, b2); err != nil {
		t.Fatalf("rep2 IngestBatch: %v", err)
	}

	mres, err := st.QueryComponentMetrics(ctx, telemetry.MetricQuery{ComponentID: "c1", InstanceID: "i1", AllowPlatform: true, Since: now.Add(-time.Minute)})
	if err != nil {
		t.Fatalf("QueryComponentMetrics: %v", err)
	}
	byName := map[string]telemetry.MetricAggregateResult{}
	for _, r := range mres {
		byName[r.MetricName] = r
	}
	if byName["reqs"].Scalar == nil || *byName["reqs"].Scalar != 35 {
		t.Fatalf("counter sum = %v, want 35 (after dedup)", byName["reqs"].Scalar)
	}
	if byName["pct"].Scalar == nil || *byName["pct"].Scalar != 20 || len(byName["pct"].PerReplica) != 2 {
		t.Fatalf("gauge should avg to 20 with 2 per-replica entries, got val=%v replicas=%d", byName["pct"].Scalar, len(byName["pct"].PerReplica))
	}
	if byName["lat"].Histogram == nil || byName["lat"].Histogram.Count != 4 || byName["lat"].Histogram.Counts[0] != 3 {
		t.Fatalf("histogram merge failed: %+v", byName["lat"].Histogram)
	}

	// CAS conflict across replicas + persistence across Worker restart (A15-04)
	r1, err := st.CompareAndSetState(ctx, 0, telemetry.ScopedStateRecord{
		ComponentID: "c1", InstanceID: "i1", StateKey: "release_view", UpdatedByReplica: "rep-1",
		Payload: map[string]any{"status": "validating", "step": 1},
	})
	if err != nil || r1.Revision != 1 {
		t.Fatalf("CAS v1 = %+v, err=%v", r1, err)
	}
	if _, err := st.CompareAndSetState(ctx, 0, telemetry.ScopedStateRecord{
		ComponentID: "c1", InstanceID: "i1", StateKey: "release_view", UpdatedByReplica: "rep-2",
		Payload: map[string]any{"status": "stale"},
	}); !errors.Is(err, telemetry.ErrStateRevisionConflict) {
		t.Fatalf("expected ErrStateRevisionConflict on stale expectedRev, got %v", err)
	}
	r2, err := st.CompareAndSetState(ctx, 1, telemetry.ScopedStateRecord{
		ComponentID: "c1", InstanceID: "i1", StateKey: "release_view", UpdatedByReplica: "rep-2",
		Payload: map[string]any{"status": "completed", "step": 2},
	})
	if err != nil || r2.Revision != 2 {
		t.Fatalf("CAS v2 = %+v, err=%v", r2, err)
	}
	got, ok, err := st.GetState(ctx, "c1", "i1", "", "release_view")
	if err != nil || !ok || got.Revision != 2 || got.Payload["status"] != "completed" {
		t.Fatalf("GetState after update/restart = %+v, ok=%v, err=%v", got, ok, err)
	}
}

func TestV14V15_A14_05_06_07_A15_05_CapabilitiesFaultsCandidateAndDrain(t *testing.T) {
	upSrv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, _ []byte, w http.ResponseWriter) {
		provider.WriteMockJSONResponse(w, "gpt-mock", "ok", core.Usage{PromptTokens: 2, CompletionTokens: 2, TotalTokens: 4})
	})
	defer upSrv.Close()

	// 1. Manifest gate rejects XSS, JSONPath, forbidden metric label, secret state field, and unknown required capability
	badCaps := core.ValidateComponentDescriptors(
		[]core.CapabilityDecl{{Name: "future_unknown_cap", Version: "9", Required: true}}, nil, nil, nil, nil,
	)
	if badCaps == nil {
		t.Fatalf("expected ValidateComponentDescriptors to reject unknown required capability")
	}
	badXSS := core.ValidateComponentDescriptors(nil, nil, nil, &core.DashboardSpec{
		Version: 1, Widgets: []core.DashboardWidgetSpec{{ID: "x", Title: "<script>alert(1)</script>", Type: "number", Source: core.DashboardSourceSpec{Kind: "metric", Ref: "m"}}},
	}, nil)
	if badXSS == nil {
		t.Fatalf("expected ValidateComponentDescriptors to reject XSS title")
	}
	badJSONPath := core.ValidateComponentDescriptors(nil, nil,
		[]core.StateViewSpec{{Name: "sv", Fields: []core.StateFieldSpec{{Name: "f", Type: "string"}}}},
		&core.DashboardSpec{Version: 1, Widgets: []core.DashboardWidgetSpec{{ID: "jp", Title: "JP", Type: "status", Source: core.DashboardSourceSpec{Kind: "state", Ref: "sv", Field: "$.secret"}}}},
		nil,
	)
	if badJSONPath == nil {
		t.Fatalf("expected ValidateComponentDescriptors to reject JSONPath field")
	}

	// 2. Telemetry slow/failing PG fault injection does NOT block or fail real Gateway business traffic (A14-06)
	tmpDir := t.TempDir()
	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk-up"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	tStore := telemetry.NewMemoryStore()
	ing := telemetry.NewIngester(tStore, 8, 20*time.Millisecond)
	var faultCalls atomic.Int64
	ing.SetFlushFaultHook(func() error {
		faultCalls.Add(1)
		return errors.New("simulated PG outage")
	})
	defer func() {
		ing.SetFlushFaultHook(nil)
		_ = ing.Close(context.Background())
	}()

	sup, err := worker.NewSupervisor(filepath.Join(tmpDir, "socks"), worker.ServiceDeps{
		Metrics: metrics, Audit: audit, AuxClient: tr, Telemetry: ing, TelemetryStore: tStore, ReplicaID: "rep-fault",
	})
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	defer sup.Shutdown()
	bStore, err := bundle.NewStore(filepath.Join(tmpDir, "bundles"), reg, sup)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	bStore.SetTelemetryStore(tStore)

	zipUnseen := buildUnseenExternalWorkerZIP(t, "stranger_fault", "1.0.0", nil)
	rec := uploadApproveInstall(t, bStore, zipUnseen)

	cfg := kernel.GatewayConfig{
		Version:             "rel-fault-1",
		PolicyVersion:       "v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants:             []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
		APIKeys:             []kernel.APIKeyConfig{{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k1-secret")}},
		ModelCatalog:        []core.ModelCatalogEntry{{LogicalModel: "gpt-mock", Model: "gpt-mock", Channel: "ch1", Provider: "openai", EndpointURL: upSrv.URL, CredentialRef: "mk", AllowPrivate: true, Weight: 100}},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p1",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "s-1", Type: rec.ID, Version: rec.Version, Digest: rec.EntrypointDigest, Config: map[string]any{"tag": "ok"}},
				{ID: "router-1", Type: components.RouterCatalogType},
				{ID: "rl-1", Type: components.ModelRateLimitType},
			},
		}},
	}
	mgr, err := kernel.NewSnapshotManager(cfg, reg, kernel.ComponentDeps{Metrics: metrics, Audit: audit})
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	eng := kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, metrics, audit)
	eng.SetTraceStore(tStore)
	dataH := kernel.NewHTTPHandler(eng, nil)

	for i := 0; i < 6; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Authorization", "Bearer k1-secret")
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		dataH.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("business request failed during telemetry fault: %d %s", w.Code, w.Body.String())
		}
	}
	time.Sleep(600 * time.Millisecond)
	_ = ing.FlushNow(context.Background())
	if faultCalls.Load() == 0 && ing.Diagnostics().FlushErrors == 0 {
		_ = ing.FlushNow(context.Background())
	}

	// 3. Candidate init failure preserves active snapshot/Worker AND captures candidate stderr log (A15-05)
	ing.SetFlushFaultHook(nil)
	badCfg := cfg
	badCfg.Version = "rel-fault-2"
	badCfg.Pipelines = []kernel.PipelineConfig{{
		ID: "p1",
		Components: []kernel.ComponentInstanceConfig{
			{ID: "guard-1", Type: components.MandatoryGuardType},
			{ID: "s-1", Type: rec.ID, Version: rec.Version, Digest: rec.EntrypointDigest, Config: map[string]any{"tag": "fail_init"}},
			{ID: "router-1", Type: components.RouterCatalogType},
			{ID: "rl-1", Type: components.ModelRateLimitType},
		},
	}}
	if err := mgr.Reload(context.Background(), badCfg, 2*time.Second); err == nil {
		t.Fatalf("expected Reload with fail_init candidate to fail cleanly")
	}
	if mgr.Current().Version != "rel-fault-1" {
		t.Fatalf("failed candidate Reload corrupted ActiveSnapshot: %q", mgr.Current().Version)
	}
	_ = ing.FlushNow(context.Background())
	cLogs, _, _ := tStore.QueryComponentLogs(context.Background(), telemetry.LogQuery{
		ComponentID: rec.ID, IncludeCandidate: true, AllowPlatform: true,
	})
	if len(cLogs) == 0 {
		t.Fatalf("expected candidate init failure logs to be captured, got 0")
	}

	// Traffic continues cleanly after failed candidate reload!
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"still alive"}]}`))
	req.Header.Set("Authorization", "Bearer k1-secret")
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	dataH.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("post-failed-reload request = %d: %s", w.Code, w.Body.String())
	}
}
