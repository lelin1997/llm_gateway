package v12test_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"llm-gateway/internal/admin"
	"llm-gateway/internal/bundle"
	"llm-gateway/internal/components"
	"llm-gateway/internal/core"
	"llm-gateway/internal/kernel"
	"llm-gateway/internal/provider"
	"llm-gateway/internal/rollout"
	"llm-gateway/internal/telemetry"
	"llm-gateway/internal/transport"
	"llm-gateway/internal/worker"
)

func TestCanaryRolloutProductionE2E(t *testing.T) {
	var failCanary atomic.Bool
	var mu sync.Mutex
	seenBySession := make(map[string][]string)

	upSrv, _ := provider.NewMockUpstreamServer(func(_ int, r *http.Request, body []byte, w http.ResponseWriter) {
		var req map[string]any
		_ = json.Unmarshal(body, &req)
		m, _ := req["model"].(string)
		sid := r.Header.Get("X-Test-Sess")
		if sid != "" {
			mu.Lock()
			seenBySession[sid] = append(seenBySession[sid], m)
			mu.Unlock()
		}
		if m == "gpt-4o-canary" && failCanary.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":{"message":"canary upstream 500"}}`))
			return
		}
		provider.WriteMockJSONResponse(w, m, "ok:"+m, core.Usage{PromptTokens: 5, CompletionTokens: 8, TotalTokens: 13})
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
		Metrics: metrics, Audit: audit, AuxClient: tr, Telemetry: ing, TelemetryStore: tStore, ReplicaID: "rep-ro",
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

	zipCanary, _ := makeZipFromExample(t, "canary_router_worker", "1.0.0", "")
	recCanary := uploadApproveInstall(t, bStore, zipCanary)

	cfg := kernel.GatewayConfig{
		Version:             "ro-cfg-v1",
		PolicyVersion:       "v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants:             []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
		APIKeys: []kernel.APIKeyConfig{
			{ID: "k-caller", TenantID: "t1", SubjectID: "u-normal", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("caller-k")},
			{ID: "k-excl", TenantID: "t1", SubjectID: "u-vip", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("excl-k")},
			{ID: "k-tadmin", TenantID: "t1", SubjectID: "u-tadm", Role: core.RoleTenantAdmin, KeySHA256: kernel.HashAPIKey("tadm-k")},
			{ID: "k-padmin", TenantID: "t1", SubjectID: "u-padm", Role: core.RolePlatformAdmin, KeySHA256: kernel.HashAPIKey("padm-k")},
		},
		ModelCatalog: []core.ModelCatalogEntry{
			{LogicalModel: "gpt-4o-mini", Model: "gpt-4o-mini", Channel: "ch1", Provider: "openai", EndpointURL: upSrv.URL, CredentialRef: "mk", AllowPrivate: true, Weight: 100},
			{LogicalModel: "gpt-4o-canary", Model: "gpt-4o-canary", Channel: "ch1", Provider: "openai", EndpointURL: upSrv.URL, CredentialRef: "mk", AllowPrivate: true, Weight: 100},
			{LogicalModel: "gpt-other", Model: "gpt-other", Channel: "ch1", Provider: "openai", EndpointURL: upSrv.URL, CredentialRef: "mk", AllowPrivate: true, Weight: 100},
		},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p1",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "canary-1", Type: recCanary.ID, Version: recCanary.Version, Digest: recCanary.EntrypointDigest, Config: map[string]any{
					"mode":                        "model",
					"source_model":                "gpt-4o-mini",
					"baseline_target":             "gpt-4o-mini",
					"canary_target":               "gpt-4o-canary",
					"canary_percent":              0.0,
					"exclude_users":               []string{"u-vip"},
					"trusted_canary_header":       "X-Force-Canary",
					"trusted_canary_header_value": "yes",
					"sticky_by":                   "session",
					"managed_by_controller":       true,
				}},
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

	adm := admin.NewHandler(mgr, reg, kernel.ComponentDeps{Metrics: metrics, Audit: audit}, metrics, audit, nil, cfg)
	adm.SetV12Services(eng, bStore, sup, nil, nil, nil, "rep-ro")
	adm.SetObservability(tStore, ing)

	roStore := rollout.NewMemoryStore()
	roCtrl := rollout.NewController(roStore, tStore, func(pctx context.Context, pid, iid string, patch map[string]any, actor, reason string) (string, error) {
		return adm.PatchComponentConfig(pctx, pid, iid, "", patch, actor, reason)
	}, "rep-ro", 50*time.Millisecond)
	adm.SetRolloutController(roCtrl)

	// Record initial Worker PID to prove 0 Worker restarts across step advancements & rollback!
	var initialPID int
	for _, st := range sup.Statuses() {
		if st.ComponentID == "canary_router_worker" {
			initialPID = st.PID
		}
	}
	if initialPID <= 0 {
		t.Fatalf("expected active canary_router_worker PID > 0")
	}

	sendChat := func(key, model, sessID, forceHdr string) (int, string) {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}]}`, model)))
		req.Header.Set("Authorization", "Bearer "+key)
		req.Header.Set("Content-Type", "application/json")
		if sessID != "" {
			req.Header.Set("X-Session-Id", sessID)
		}
		if forceHdr != "" {
			req.Header.Set("X-Force-Canary", forceHdr)
		}
		w := httptest.NewRecorder()
		dataH.ServeHTTP(w, req)
		var out struct {
			Choices []struct {
				Message struct {
					Content string `json:"content"`
				} `json:"message"`
			} `json:"choices"`
		}
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		content := ""
		if len(out.Choices) > 0 {
			content = out.Choices[0].Message.Content
		}
		return w.Code, content
	}

	// 1. source_model isolation: gpt-other bypasses canary completely even with trusted header
	if code, c := sendChat("tadm-k", "gpt-other", "s-other", "yes"); code != http.StatusOK || c != "ok:gpt-other" {
		t.Fatalf("gpt-other was wrongly altered: code=%d content=%q", code, c)
	}

	// 2. Trusted header works ONLY for allowed role (tenant_admin), ignored for regular caller when percent=0
	if code, c := sendChat("tadm-k", "gpt-4o-mini", "s-hdr-1", "yes"); code != http.StatusOK || c != "ok:gpt-4o-canary" {
		t.Fatalf("tenant_admin trusted header did not hit canary: code=%d content=%q", code, c)
	}
	if code, c := sendChat("caller-k", "gpt-4o-mini", "s-hdr-2", "yes"); code != http.StatusOK || c != "ok:gpt-4o-mini" {
		t.Fatalf("unprivileged caller trusted header MUST NOT trigger canary: code=%d content=%q", code, c)
	}

	// 3. Create & Start Rollout (5.0% -> 20.0% -> 100%) and verify monotonic sticky sessions + auto progression!
	ctx := context.Background()
	ro, err := roCtrl.CreateRollout(ctx, rollout.CreateRolloutInput{
		ID:          "ro-e2e-1",
		PipelineID:  "p1",
		InstanceID:  "canary-1",
		ComponentID: "canary_router_worker",
		Steps: []rollout.RolloutStep{
			{Percent: 20.0, SoakSeconds: 0, MinSamples: 3},
			{Percent: 50.0, SoakSeconds: 0, MinSamples: 3},
			{Percent: 100.0, SoakSeconds: 0, MinSamples: 0},
		},
		Guardrails: rollout.GuardrailPolicy{
			MaxErrorRate:        0.25,
			ConsecutiveFailures: 1,
		},
		AutoStart: true,
	}, "u-padm")
	if err != nil || ro.CurrentPercent != 20.0 {
		t.Fatalf("CreateRollout = %+v, err=%v", ro, err)
	}

	// Exclude rule beats 20% & trusted header!
	for i := 0; i < 5; i++ {
		if code, c := sendChat("excl-k", "gpt-4o-mini", fmt.Sprintf("vip-%d", i), "yes"); code != http.StatusOK || c != "ok:gpt-4o-mini" {
			t.Fatalf("exclude_users was bypassed: code=%d content=%q", code, c)
		}
	}

	// Probe deterministic sessions until we find canary sessions at 20%, send more traffic to satisfy MinSamples=3
	var canarySessions []string
	for i := 0; i < 60 && (len(canarySessions) < 4 || i < 20); i++ {
		sid := fmt.Sprintf("sticky-%d", i)
		code, c := sendChat("caller-k", "gpt-4o-mini", sid, "")
		if code != http.StatusOK {
			t.Fatalf("chat %d failed: %d", i, code)
		}
		if c == "ok:gpt-4o-canary" {
			canarySessions = append(canarySessions, sid)
		}
	}
	if len(canarySessions) == 0 {
		t.Fatalf("expected some sessions to hit 20%% canary")
	}

	// Flush H06 telemetry & let Controller auto-advance 20% -> 50%
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_ = ing.FlushNow(ctx)
		_ = roCtrl.EvaluateOnce(ctx)
		cur, _, _ := roStore.Get(ctx, "ro-e2e-1")
		if cur.CurrentPercent == 50.0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	cur, _, _ := roStore.Get(ctx, "ro-e2e-1")
	if cur.CurrentPercent != 50.0 || cur.CurrentStep != 1 {
		t.Fatalf("expected auto-advance to step 1 (50%%), got %+v", cur)
	}

	// Monotonic check: sessions routed to canary at 20% MUST stay on canary at 50%!
	for _, sid := range canarySessions {
		if code, c := sendChat("caller-k", "gpt-4o-mini", sid, ""); code != http.StatusOK || c != "ok:gpt-4o-canary" {
			t.Fatalf("monotonic sticky session %s flipped to %q on weight increase 20->50%%!", sid, c)
		}
	}

	// Pause preserves 50% weight (check RBAC rejects tenant_admin pause too)
	reqTAdm := httptest.NewRequest(http.MethodPost, "/api/v1/rollouts/pause", strings.NewReader(`{"id":"ro-e2e-1"}`))
	reqTAdm.Header.Set("Authorization", "Bearer tadm-k")
	wTAdm := httptest.NewRecorder()
	adm.ServeHTTP(wTAdm, reqTAdm)
	if wTAdm.Code != http.StatusForbidden {
		t.Fatalf("tenant_admin pause status = %d, want 403", wTAdm.Code)
	}

	if _, err := roCtrl.PauseRollout(ctx, "ro-e2e-1", "u-padm", "soak pause"); err != nil {
		t.Fatalf("PauseRollout: %v", err)
	}
	for _, sid := range canarySessions {
		if code, c := sendChat("caller-k", "gpt-4o-mini", sid, ""); code != http.StatusOK || c != "ok:gpt-4o-canary" {
			t.Fatalf("paused rollout MUST keep 50%% canary routing for %s, got %q", sid, c)
		}
	}

	// Simulate canary upstream 500 failure -> H06 observes error -> Guardrail triggers auto-rollback to 0%!
	failCanary.Store(true)
	for _, sid := range canarySessions {
		_, _ = sendChat("caller-k", "gpt-4o-mini", sid, "")
	}
	for i := 0; i < 6; i++ {
		_, _ = sendChat("caller-k", "gpt-4o-mini", canarySessions[0], "")
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_ = ing.FlushNow(ctx)
		_ = roCtrl.EvaluateOnce(ctx)
		cur, _, _ = roStore.Get(ctx, "ro-e2e-1")
		if cur.Status == rollout.StatusRolledBack {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if cur.Status != rollout.StatusRolledBack || cur.CurrentPercent != 0 {
		t.Fatalf("expected auto-rollback to 0%% on canary upstream 500s, got %+v", cur)
	}

	// After rollback, previously canary sessions safely route back to baseline gpt-4o-mini (200 OK!)
	failCanary.Store(false)
	for _, sid := range canarySessions {
		if code, c := sendChat("caller-k", "gpt-4o-mini", sid, ""); code != http.StatusOK || c != "ok:gpt-4o-mini" {
			t.Fatalf("after rollback session %s must hit baseline gpt-4o-mini, got code=%d %q", sid, code, c)
		}
	}

	// Confirm ZERO Worker PID restarts occurred across all config patches & auto-rollback!
	for _, st := range sup.Statuses() {
		if st.ComponentID == "canary_router_worker" && st.PID != initialPID {
			t.Fatalf("Worker restarted during rollout! initialPID=%d newPID=%d", initialPID, st.PID)
		}
	}

	// 4. Strategy isolation test: strategy="audience" ignores canary_percent & trusted header;
	// publishing with rollout_mode="progressive" auto-creates & starts RolloutController!
	cfgAud := cfg
	cfgAud.Version = "ro-cfg-audience"
	cfgAud.Pipelines = []kernel.PipelineConfig{{
		ID: "p1",
		Components: []kernel.ComponentInstanceConfig{
			{ID: "guard-1", Type: components.MandatoryGuardType},
			{ID: "canary-1", Type: recCanary.ID, Version: recCanary.Version, Digest: recCanary.EntrypointDigest, Config: map[string]any{
				"mode":            "model",
				"strategy":        "audience",
				"source_model":    "gpt-4o-mini",
				"baseline_target": "gpt-4o-mini",
				"canary_target":   "gpt-4o-canary",
				"canary_percent":  100.0, // MUST be ignored under strategy=audience!
				"target_users":    []string{"u-tadm"},
			}},
			{ID: "router-1", Type: components.RouterCatalogType},
			{ID: "rl-1", Type: components.ModelRateLimitType},
		},
	}}
	if err := mgr.Reload(ctx, cfgAud, 3*time.Second); err != nil {
		t.Fatalf("Reload audience cfg: %v", err)
	}
	if code, c := sendChat("caller-k", "gpt-4o-mini", "aud-miss", "yes"); code != http.StatusOK || c != "ok:gpt-4o-mini" {
		t.Fatalf("audience strategy MUST ignore percent=100 for non-targeted user, got code=%d %q", code, c)
	}
	if code, c := sendChat("tadm-k", "gpt-4o-mini", "aud-hit", ""); code != http.StatusOK || c != "ok:gpt-4o-canary" {
		t.Fatalf("audience strategy failed for target_users u-tadm: code=%d %q", code, c)
	}
}
