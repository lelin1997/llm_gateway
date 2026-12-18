package admin_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lelin1997/llm_gateway/internal/admin"
	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/crypto"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/metering"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/transport"
)

func TestAdminRBACPublishRollbackRevokeAndMetrics(t *testing.T) {
	srv, _ := provider.NewMockUpstreamServer(nil)
	defer srv.Close()

	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit}
	ledger, err := metering.NewFileLedger(filepath.Join(t.TempDir(), "admin-ledger.jsonl"))
	if err != nil {
		t.Fatalf("NewFileLedger: %v", err)
	}

	cfg := kernel.GatewayConfig{
		Version:             "cfg-v1",
		PolicyVersion:       "v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants: []kernel.TenantConfig{
			{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}},
			{ID: "t2", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}},
		},
		APIKeys: []kernel.APIKeyConfig{
			{ID: "k-caller", TenantID: "t1", SubjectID: "caller-1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("caller-secret")},
			{ID: "k-tadmin", TenantID: "t1", SubjectID: "tadmin-1", Role: core.RoleTenantAdmin, KeySHA256: kernel.HashAPIKey("tadmin-secret")},
			{ID: "k-t2caller", TenantID: "t2", SubjectID: "caller-2", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("t2-secret")},
			{ID: "k-padmin", TenantID: "t1", SubjectID: "padmin-1", Role: core.RolePlatformAdmin, KeySHA256: kernel.HashAPIKey("padmin-secret")},
		},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p1",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{
					"model": "gpt-4o-mini", "channel": "c1", "provider": "openai", "endpoint_url": srv.URL, "credential_ref": "mock-key", "allow_private": true,
				}},
				{ID: "rl-1", Type: components.ModelRateLimitType},
				{ID: "audit-1", Type: components.TelemetryAuditType},
			},
		}},
	}

	mgr, err := kernel.NewSnapshotManager(cfg, reg, deps)
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	creds := core.NewInMemoryCredentialStore(map[string]string{"mock-key": "sk-mock"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	eng := kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, metrics, audit)
	eng.SetLedger(ledger, true)

	adm := admin.NewHandler(mgr, reg, deps, metrics, audit, ledger, cfg)
	encCreds, err := crypto.NewEncryptedCredentialStore(make([]byte, 32))
	if err != nil {
		t.Fatalf("NewEncryptedCredentialStore: %v", err)
	}
	_ = encCreds.SetForTenant("t2", "t2-upstream-key", "sk-t2-initial-secret")
	adm.SetCredentialStore(encCreds)
	data := kernel.NewHTTPHandler(eng, nil)

	doAdmin := func(method, path, token string, body any) *httptest.ResponseRecorder {
		var rbody []byte
		if body != nil {
			rbody, _ = json.Marshal(body)
		}
		req := httptest.NewRequest(method, path, bytes.NewReader(rbody))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		adm.ServeHTTP(w, req)
		return w
	}

	// 1. RBAC enforcement
	if w := doAdmin("GET", "/api/v1/overview", "", nil); w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 unauthenticated, got %d", w.Code)
	}
	if w := doAdmin("GET", "/api/v1/overview", "caller-secret", nil); w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for caller role, got %d", w.Code)
	}
	// tenant_admin cannot query another tenant's usage or publish platform config!
	if w := doAdmin("GET", "/api/v1/usage/attempts?tenant_id=t2", "tadmin-secret", nil); w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 cross-tenant query, got %d", w.Code)
	}
	if w := doAdmin("POST", "/api/v1/config/publish", "tadmin-secret", cfg); w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 tenant_admin publish, got %d", w.Code)
	}

	// 2. Validate rejects broken config, accepts valid config
	badCfg := cfg
	badCfg.MandatoryComponents = []string{"non_existent"}
	if w := doAdmin("POST", "/api/v1/config/validate", "padmin-secret", badCfg); w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on invalid config validate, got %d", w.Code)
	}

	// 3. Publish cfg-v2 & rollback to cfg-v1
	v2 := cfg
	v2.Version = "cfg-v2"
	if w := doAdmin("POST", "/api/v1/config/publish", "padmin-secret", v2); w.Code != http.StatusOK {
		t.Fatalf("publish cfg-v2 failed: %d %s", w.Code, w.Body.String())
	}
	if mgr.Current().Version != "cfg-v2" {
		t.Fatalf("expected active version cfg-v2, got %s", mgr.Current().Version)
	}
	if w := doAdmin("POST", "/api/v1/config/rollback", "padmin-secret", map[string]string{"version": "cfg-v1"}); w.Code != http.StatusOK {
		t.Fatalf("rollback cfg-v1 failed: %d %s", w.Code, w.Body.String())
	}
	if mgr.Current().Version != "cfg-v1" {
		t.Fatalf("expected rolled back version cfg-v1, got %s", mgr.Current().Version)
	}

	// 4. Data plane request works, increments metrics, records ledger, then revoke key immediately blocks caller!
	reqData := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"hi"}]}`))
	reqData.Header.Set("Authorization", "Bearer caller-secret")
	wData := httptest.NewRecorder()
	data.ServeHTTP(wData, reqData)
	if wData.Code != http.StatusOK {
		t.Fatalf("expected 200 data request, got %d %s", wData.Code, wData.Body.String())
	}

	// Revoke k-caller
	if w := doAdmin("POST", "/api/v1/keys/revoke", "tadmin-secret", map[string]string{"key_id": "k-caller"}); w.Code != http.StatusOK {
		t.Fatalf("key revoke failed: %d %s", w.Code, w.Body.String())
	}
	// Cross-tenant revoke by t1 tenant_admin on t2 key MUST be forbidden!
	if w := doAdmin("POST", "/api/v1/keys/revoke", "tadmin-secret", map[string]string{"key_id": "k-t2caller"}); w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 cross-tenant key revoke, got %d", w.Code)
	}

	// Immediately retry data plane with revoked key -> 401!
	reqData2 := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"hi"}]}`))
	reqData2.Header.Set("Authorization", "Bearer caller-secret")
	wData2 := httptest.NewRecorder()
	data.ServeHTTP(wData2, reqData2)
	if wData2.Code != http.StatusUnauthorized {
		t.Fatalf("revoked key MUST fail immediately with 401, got %d", wData2.Code)
	}

	// 5. Prometheus /metrics endpoint returns valid metrics text
	wMetrics := doAdmin("GET", "/metrics", "padmin-secret", nil)
	if wMetrics.Code != http.StatusOK || !strings.Contains(wMetrics.Body.String(), "gateway_requests_total") {
		t.Fatalf("expected Prometheus metrics text, got %d %s", wMetrics.Code, wMetrics.Body.String())
	}

	// 6. Usage attempts endpoint shows settled attempt for t1
	wUsage := doAdmin("GET", "/api/v1/usage/attempts", "tadmin-secret", nil)
	if wUsage.Code != http.StatusOK || !strings.Contains(wUsage.Body.String(), "gpt-4o-mini") {
		t.Fatalf("expected usage attempts response, got %d %s", wUsage.Code, wUsage.Body.String())
	}

	// 7. Tenant upsert: tenant_admin forbidden, platform_admin succeeds
	t2New := kernel.TenantConfig{
		ID:                "t3",
		DefaultPipelineID: "p1",
		AllowedPipelines:  []string{"p1"},
		AllowedModels:     []string{"gpt-4o-mini"},
		AllowedChannels:   []string{"*"},
	}
	if w := doAdmin("POST", "/api/v1/tenants/upsert", "tadmin-secret", t2New); w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for tenant_admin tenant upsert, got %d", w.Code)
	}
	if w := doAdmin("POST", "/api/v1/tenants/upsert", "padmin-secret", t2New); w.Code != http.StatusOK {
		t.Fatalf("expected 200 for platform_admin tenant upsert, got %d body=%s", w.Code, w.Body.String())
	}

	// 8. API Key creation: tenant_admin cannot escalate to platform_admin or cross-tenant, but can create own caller key and use it immediately
	if w := doAdmin("POST", "/api/v1/keys/create", "tadmin-secret", map[string]any{
		"tenant_id":  "t1",
		"subject_id": "esc-user",
		"role":       "platform_admin",
	}); w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 role escalation, got %d", w.Code)
	}
	if w := doAdmin("POST", "/api/v1/keys/create", "tadmin-secret", map[string]any{
		"tenant_id":  "t2",
		"subject_id": "cross-user",
		"role":       "caller",
	}); w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 cross-tenant key create, got %d", w.Code)
	}
	wKey := doAdmin("POST", "/api/v1/keys/create", "tadmin-secret", map[string]any{
		"id":         "k-t1-new",
		"tenant_id":  "t1",
		"subject_id": "new-caller",
		"role":       "caller",
	})
	if wKey.Code != http.StatusCreated {
		t.Fatalf("expected 201 for key create, got %d body=%s", wKey.Code, wKey.Body.String())
	}
	var keyResp struct {
		Created bool   `json:"created"`
		KeyID   string `json:"key_id"`
		APIKey  string `json:"api_key"`
	}
	if err := json.Unmarshal(wKey.Body.Bytes(), &keyResp); err != nil || !keyResp.Created || !strings.HasPrefix(keyResp.APIKey, "gw-sk-") {
		t.Fatalf("unexpected key create response: %s (err=%v)", wKey.Body.String(), err)
	}
	reqData3 := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"hi"}]}`))
	reqData3.Header.Set("Authorization", "Bearer "+keyResp.APIKey)
	wData3 := httptest.NewRecorder()
	data.ServeHTTP(wData3, reqData3)
	if wData3.Code != http.StatusOK {
		t.Fatalf("newly created key MUST succeed on data plane immediately, got %d body=%s", wData3.Code, wData3.Body.String())
	}

	// 9. Credential CRUD & RBAC: cross-tenant rejected, plaintext never leaked in list/upsert response
	if w := doAdmin("POST", "/api/v1/credentials/upsert", "tadmin-secret", map[string]string{
		"ref":       "t2-upstream-key",
		"tenant_id": "t1",
		"secret":    "sk-hijack",
	}); w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 cross-tenant credential overwrite, got %d body=%s", w.Code, w.Body.String())
	}
	wCredUp := doAdmin("POST", "/api/v1/credentials/upsert", "tadmin-secret", map[string]string{
		"ref":       "sg-llm-key",
		"tenant_id": "t1",
		"secret":    "sk-secretguard-super-secret",
	})
	if wCredUp.Code != http.StatusOK || strings.Contains(wCredUp.Body.String(), "sk-secretguard-super-secret") {
		t.Fatalf("unexpected credential upsert response: code=%d body=%s", wCredUp.Code, wCredUp.Body.String())
	}
	wCredList := doAdmin("GET", "/api/v1/credentials", "tadmin-secret", nil)
	if wCredList.Code != http.StatusOK || !strings.Contains(wCredList.Body.String(), "sg-llm-key") || strings.Contains(wCredList.Body.String(), "t2-upstream-key") || strings.Contains(wCredList.Body.String(), "sk-secretguard-super-secret") {
		t.Fatalf("unexpected tenant credential list: code=%d body=%s", wCredList.Code, wCredList.Body.String())
	}
	if w := doAdmin("POST", "/api/v1/credentials/delete", "tadmin-secret", map[string]string{"ref": "t2-upstream-key"}); w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 cross-tenant credential delete, got %d", w.Code)
	}
	if w := doAdmin("POST", "/api/v1/credentials/delete", "tadmin-secret", map[string]string{"ref": "sg-llm-key"}); w.Code != http.StatusOK {
		t.Fatalf("expected 200 own-tenant credential delete, got %d body=%s", w.Code, w.Body.String())
	}

	// Revoked k-caller cannot be modified (returns 400)!
	if w := doAdmin("POST", "/api/v1/keys/update", "tadmin-secret", map[string]any{
		"key_id": "k-caller", "update_groups": true, "group_ids": []string{},
	}); w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 revoked key update, got %d body=%s", w.Code, w.Body.String())
	}

	// Group upsert + member key sync + /api/v1/keys/update + /api/v1/groups/delete using active k-tadmin
	if w := doAdmin("POST", "/api/v1/groups/upsert", "padmin-secret", map[string]any{
		"id":                  "group-vip",
		"name":                "VIP 研发组",
		"tenant_id":           "t1",
		"default_pipeline_id": "p1",
		"allowed_pipelines":   []string{"p1"},
		"sync_members":        true,
		"member_key_ids":      []string{"k-tadmin"},
	}); w.Code != http.StatusOK {
		t.Fatalf("expected 200 group upsert, got %d body=%s", w.Code, w.Body.String())
	}
	// Cross-tenant group creation by tenant_admin MUST be rejected 403!
	if w := doAdmin("POST", "/api/v1/groups/upsert", "tadmin-secret", map[string]any{
		"id": "group-hack", "tenant_id": "t2",
	}); w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 cross-tenant group upsert, got %d body=%s", w.Code, w.Body.String())
	}
	wTen := doAdmin("GET", "/api/v1/tenants", "tadmin-secret", nil)
	if wTen.Code != http.StatusOK || !strings.Contains(wTen.Body.String(), "group-vip") || !strings.Contains(wTen.Body.String(), "default_pipeline_id") {
		t.Fatalf("expected user_groups and default_pipeline_id in /api/v1/tenants, got %d body=%s", wTen.Code, wTen.Body.String())
	}
	if w := doAdmin("POST", "/api/v1/keys/update", "tadmin-secret", map[string]any{
		"key_id":            "k-tadmin",
		"update_groups":     true,
		"group_ids":         []string{"group-vip"},
		"update_pipelines":  true,
		"allowed_pipelines": []string{"p1"},
	}); w.Code != http.StatusOK {
		t.Fatalf("expected 200 key update, got %d body=%s", w.Code, w.Body.String())
	}
	if w := doAdmin("POST", "/api/v1/groups/delete", "padmin-secret", map[string]string{"id": "group-vip"}); w.Code != http.StatusOK {
		t.Fatalf("expected 200 group delete, got %d body=%s", w.Code, w.Body.String())
	}
	// Deleting group MUST clean up group_ids from member key k-tadmin!
	wTenAfter := doAdmin("GET", "/api/v1/tenants", "padmin-secret", nil)
	if strings.Contains(wTenAfter.Body.String(), "group-vip") {
		t.Fatalf("expected group-vip completely cleaned from groups and member keys, got %s", wTenAfter.Body.String())
	}
}
