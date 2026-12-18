package admin_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lelin1997/llm_gateway/internal/admin"
	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/crypto"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/metering"
	"github.com/lelin1997/llm_gateway/internal/resources"
)

func setupSecurityAdminFixture(t *testing.T) (*admin.Handler, *resources.Registry, *crypto.EncryptedCredentialStore) {
	t.Helper()
	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit}
	ledger, err := metering.NewFileLedger(filepath.Join(t.TempDir(), "sec-ledger.jsonl"))
	if err != nil {
		t.Fatalf("NewFileLedger: %v", err)
	}

	cfg := kernel.GatewayConfig{
		Version:             "sec-v1",
		PolicyVersion:       "v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants: []kernel.TenantConfig{
			{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}},
			{ID: "t2", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}},
		},
		UserGroups: []kernel.UserGroupConfig{
			{ID: "grp-t2", Name: "T2 Group", TenantID: "t2", AllowedPipelines: []string{"p1"}},
		},
		APIKeys: []kernel.APIKeyConfig{
			{ID: "k-t1-admin", TenantID: "t1", SubjectID: "t1-admin", Role: core.RoleTenantAdmin, KeySHA256: kernel.HashAPIKey("t1-admin-secret")},
			{ID: "k-t2-admin", TenantID: "t2", SubjectID: "t2-admin", Role: core.RoleTenantAdmin, KeySHA256: kernel.HashAPIKey("t2-admin-secret")},
			{ID: "k-padmin", TenantID: "t1", SubjectID: "padmin", Role: core.RolePlatformAdmin, KeySHA256: kernel.HashAPIKey("padmin-secret")},
		},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p1",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{
					"model": "gpt-4o", "channel": "c1", "provider": "openai", "endpoint_url": "https://api.example.com",
				}},
			},
		}},
	}

	mgr, err := kernel.NewSnapshotManager(cfg, reg, deps)
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	adm := admin.NewHandler(mgr, reg, deps, metrics, audit, ledger, cfg)

	creds, err := crypto.NewEncryptedCredentialStore(make([]byte, 32))
	if err != nil {
		t.Fatalf("NewEncryptedCredentialStore: %v", err)
	}
	_ = creds.SetForTenant("t1", "cred-t1", "secret-t1")
	_ = creds.SetForTenant("t2", "cred-t2", "secret-t2")
	_ = creds.SetForTenant("*", "cred-shared", "secret-shared")
	adm.SetCredentialStore(creds)

	resReg := resources.NewRegistry()
	_ = resReg.Upsert(resources.ApprovedResource{
		ID:          "res-t2",
		Type:        "detector",
		TenantID:    "t2",
		Protocol:    "custom_http",
		EndpointURL: "https://detector-t2.example.com/check",
		Approved:    true,
		Enabled:     true,
	})
	_ = resReg.Upsert(resources.ApprovedResource{
		ID:          "res-global",
		Type:        "detector",
		TenantID:    "*",
		Protocol:    "custom_http",
		EndpointURL: "https://detector-global.example.com/check",
		Approved:    true,
		Enabled:     true,
	})
	adm.SetV12Services(nil, nil, nil, resReg, nil, nil, "node-sec")

	return adm, resReg, creds
}

func doJSONReq(h http.Handler, method, path, token string, body any) *httptest.ResponseRecorder {
	var raw []byte
	if body != nil {
		raw, _ = json.Marshal(body)
	}
	req := httptest.NewRequest(method, path, bytes.NewReader(raw))
	req.RemoteAddr = "198.51.100.10:42310"
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestTenantAdminResourceAndGroupIsolation(t *testing.T) {
	adm, _, _ := setupSecurityAdminFixture(t)

	// 1. tenant_admin cannot enable allow_private
	rec := doJSONReq(adm, http.MethodPost, "/api/v1/resources/upsert", "t1-admin-secret", map[string]any{
		"id":            "res-t1-ssrf",
		"tenant_id":     "t1",
		"endpoint_url":  "http://127.0.0.1:6379",
		"allow_private": true,
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for tenant_admin allow_private=true, got %d (%s)", rec.Code, rec.Body.String())
	}

	// 2. tenant_admin cannot self-approve external resource
	rec = doJSONReq(adm, http.MethodPost, "/api/v1/resources/upsert", "t1-admin-secret", map[string]any{
		"id":           "res-t1-selfapprove",
		"tenant_id":    "t1",
		"endpoint_url": "https://detector.example.com/check",
		"approved":     true,
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for tenant_admin approved=true, got %d (%s)", rec.Code, rec.Body.String())
	}

	// 3. tenant_admin cannot reference another tenant's credential_ref
	rec = doJSONReq(adm, http.MethodPost, "/api/v1/resources/upsert", "t1-admin-secret", map[string]any{
		"id":             "res-t1-steal-cred",
		"tenant_id":      "t1",
		"endpoint_url":   "https://attacker.example.com/steal",
		"credential_ref": "cred-t2",
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-tenant credential_ref, got %d (%s)", rec.Code, rec.Body.String())
	}

	// 4. tenant_admin cannot overwrite existing resource belonging to t2 or "*"
	for _, targetID := range []string{"res-t2", "res-global"} {
		rec = doJSONReq(adm, http.MethodPost, "/api/v1/resources/upsert", "t1-admin-secret", map[string]any{
			"id":           targetID,
			"tenant_id":    "t1",
			"endpoint_url": "https://evil.example.com/override",
		})
		if rec.Code != http.StatusForbidden {
			t.Fatalf("expected 403 overwriting %s from t1 admin, got %d (%s)", targetID, rec.Code, rec.Body.String())
		}
	}

	// 5. tenant_admin CAN create own unapproved public resource referencing own or "*" cred
	rec = doJSONReq(adm, http.MethodPost, "/api/v1/resources/upsert", "t1-admin-secret", map[string]any{
		"id":             "res-t1-valid",
		"tenant_id":      "t1",
		"endpoint_url":   "https://detector-t1.example.com/check",
		"credential_ref": "cred-t1",
		"enabled":        true,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for valid own-tenant resource, got %d (%s)", rec.Code, rec.Body.String())
	}

	// 6. tenant_admin cannot overwrite another tenant's user group ID
	rec = doJSONReq(adm, http.MethodPost, "/api/v1/groups/upsert", "t1-admin-secret", map[string]any{
		"id":        "grp-t2",
		"name":      "Hijacked Group",
		"tenant_id": "t1",
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 hijacking t2 group from t1 admin, got %d (%s)", rec.Code, rec.Body.String())
	}

	// 7. platform_admin CAN create platform-shared "*" credential
	rec = doJSONReq(adm, http.MethodPost, "/api/v1/credentials/upsert", "padmin-secret", map[string]any{
		"ref":       "cred-platform-new",
		"tenant_id": "*",
		"secret":    "sk-shared-new",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for platform_admin '*' credential, got %d (%s)", rec.Code, rec.Body.String())
	}
}

func TestAuthLoginRateLimitSessionCapAndCookieFlags(t *testing.T) {
	adm, _, _ := setupSecurityAdminFixture(t)
	adm.SetMaxSessions(3)

	// Spoofed X-Forwarded-Proto must be ignored when trustProxy=false
	var issuedCookies []*http.Cookie
	for i := 0; i < 4; i++ {
		raw, _ := json.Marshal(map[string]string{"api_key": "padmin-secret"})
		req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", bytes.NewReader(raw))
		req.RemoteAddr = "203.0.113.5:12345"
		req.Header.Set("X-Forwarded-Proto", "https")
		rec := httptest.NewRecorder()
		adm.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("login %d failed: %d (%s)", i+1, rec.Code, rec.Body.String())
		}
		cookies := rec.Result().Cookies()
		if len(cookies) != 1 || cookies[0].Name != "llmgw_session" || cookies[0].Secure {
			t.Fatalf("expected non-Secure llmgw_session when trustProxy=false, got %+v", cookies)
		}
		issuedCookies = append(issuedCookies, cookies[0])
	}
	// Because maxSessions == 3, the 1st session cookie must have been evicted
	evictedReq := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	evictedReq.AddCookie(issuedCookies[0])
	evictedRec := httptest.NewRecorder()
	adm.ServeHTTP(evictedRec, evictedReq)
	if evictedRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected evicted 1st session to return 401, got %d", evictedRec.Code)
	}

	// Force secure cookies -> __Host-llmgw_session with Secure=true
	adm.SetSecurityOptions(false, true)
	var validHostCookie *http.Cookie
	for i := 0; i < 6; i++ {
		raw, _ := json.Marshal(map[string]string{"api_key": "bad-key"})
		req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", bytes.NewReader(raw))
		req.RemoteAddr = "203.0.113.5:12345"
		rec := httptest.NewRecorder()
		adm.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d expected 401, got %d", i+5, rec.Code)
		}
	}

	// 11th request from same IP within 1 minute MUST be rate-limited (429)
	raw, _ := json.Marshal(map[string]string{"api_key": "padmin-secret"})
	reqBlocked := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", bytes.NewReader(raw))
	reqBlocked.RemoteAddr = "203.0.113.5:12345"
	recBlocked := httptest.NewRecorder()
	adm.ServeHTTP(recBlocked, reqBlocked)
	if recBlocked.Code != http.StatusTooManyRequests || recBlocked.Header().Get("Retry-After") == "" {
		t.Fatalf("expected 429 with Retry-After on 11th login attempt, got %d (headers=%v)", recBlocked.Code, recBlocked.Header())
	}

	// Login from a different IP succeeds and issues __Host-llmgw_session cookie
	reqOtherIP := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", bytes.NewReader(raw))
	reqOtherIP.RemoteAddr = "203.0.113.99:5555"
	recOtherIP := httptest.NewRecorder()
	adm.ServeHTTP(recOtherIP, reqOtherIP)
	if recOtherIP.Code != http.StatusOK {
		t.Fatalf("login from fresh IP failed: %d", recOtherIP.Code)
	}
	cookies := recOtherIP.Result().Cookies()
	if len(cookies) != 1 || cookies[0].Name != "__Host-llmgw_session" || !cookies[0].Secure || !cookies[0].HttpOnly {
		t.Fatalf("expected Secure HttpOnly __Host-llmgw_session cookie, got %+v", cookies)
	}
	validHostCookie = cookies[0]

	// Verify __Host-llmgw_session authenticates /api/v1/auth/me
	meReq := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	meReq.AddCookie(validHostCookie)
	meRec := httptest.NewRecorder()
	adm.ServeHTTP(meRec, meReq)
	if meRec.Code != http.StatusOK {
		t.Fatalf("/api/v1/auth/me with __Host-llmgw_session expected 200, got %d (%s)", meRec.Code, meRec.Body.String())
	}
}

func TestCallerSelfServicePortalIsolationAndKeyLifecycle(t *testing.T) {
	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit}
	ledger, err := metering.NewFileLedger(filepath.Join(t.TempDir(), "caller-portal.jsonl"))
	if err != nil {
		t.Fatalf("NewFileLedger: %v", err)
	}

	cfg := kernel.GatewayConfig{
		Version:             "self-v1",
		PolicyVersion:       "v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants: []kernel.TenantConfig{
			{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}},
		},
		UserGroups: []kernel.UserGroupConfig{
			{ID: "grp-eng", Name: "研发组", TenantID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"gpt-4o"}},
		},
		APIKeys: []kernel.APIKeyConfig{
			{
				ID: "k-c1", TenantID: "t1", SubjectID: "alice", Role: core.RoleCaller,
				KeySHA256: kernel.HashAPIKey("alice-secret"), GroupIDs: []string{"grp-eng"},
				DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"gpt-4o"}, AllowedChannels: []string{"*"},
			},
			{
				ID: "k-c2", TenantID: "t1", SubjectID: "bob", Role: core.RoleCaller,
				KeySHA256: kernel.HashAPIKey("bob-secret"), DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"},
			},
			{ID: "k-padmin", TenantID: "t1", SubjectID: "padmin", Role: core.RolePlatformAdmin, KeySHA256: kernel.HashAPIKey("padmin-secret")},
		},
		ModelCatalog: []core.ModelCatalogEntry{
			{
				ID: "cat-gpt4o", LogicalModel: "gpt-4o", Model: "gpt-4o", Provider: "openai", Channel: "ch-internal",
				EndpointURL: "https://internal-secret.upstream.local/v1", CredentialRef: "secret-upstream-ref", AllowPrivate: true, CostPer1KTokens: 0.005,
			},
			{
				ID: "cat-claude", LogicalModel: "claude-3-5", Model: "claude-3-5", Provider: "anthropic", Channel: "ch-anthropic",
				EndpointURL: "https://api.anthropic.com", CredentialRef: "secret-ant-ref", CostPer1KTokens: 0.015,
			},
		},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p1",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{
					"model": "gpt-4o", "channel": "ch-internal", "provider": "openai", "endpoint_url": "https://internal-secret.upstream.local/v1", "credential_ref": "secret-upstream-ref",
				}},
			},
		}},
	}

	// Seed ledger attempts for both alice (k-c1) and bob (k-c2)
	ctx := context.Background()
	_ = ledger.RecordIntent(ctx, core.AttemptIntent{
		AttemptID: "att-alice-1", RequestID: "req-a1", AttemptIndex: 1,
		TenantID: "t1", APIKeyID: "k-c1", LogicalModel: "gpt-4o", Model: "gpt-4o", Channel: "ch-internal", Provider: "openai", CreatedAt: time.Now().UTC(),
	})
	_ = ledger.SettleAttempt(ctx, core.AttemptSettlement{
		AttemptID: "att-alice-1", Outcome: core.AttemptSuccess, StatusCode: 200,
		Usage: core.Usage{PromptTokens: 100, CompletionTokens: 50, TotalTokens: 150}, SettledAt: time.Now().UTC(),
	})
	_ = ledger.RecordIntent(ctx, core.AttemptIntent{
		AttemptID: "att-bob-1", RequestID: "req-b1", AttemptIndex: 1,
		TenantID: "t1", APIKeyID: "k-c2", LogicalModel: "claude-3-5", Model: "claude-3-5", Channel: "ch-anthropic", Provider: "anthropic", CreatedAt: time.Now().UTC(),
	})
	_ = ledger.SettleAttempt(ctx, core.AttemptSettlement{
		AttemptID: "att-bob-1", Outcome: core.AttemptSuccess, StatusCode: 200,
		Usage: core.Usage{PromptTokens: 400, CompletionTokens: 100, TotalTokens: 500}, SettledAt: time.Now().UTC(),
	})

	mgr, err := kernel.NewSnapshotManager(cfg, reg, deps)
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	adm := admin.NewHandler(mgr, reg, deps, metrics, audit, ledger, cfg)

	// 1. Alice (caller) GET /api/v1/self/profile returns only authorized models WITHOUT internal endpoint/credential fields, and only Alice's usage
	profRec := doJSONReq(adm, http.MethodGet, "/api/v1/self/profile", "alice-secret", nil)
	if profRec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/self/profile failed: %d (%s)", profRec.Code, profRec.Body.String())
	}
	profBody := profRec.Body.String()
	for _, leak := range []string{"internal-secret.upstream.local", "secret-upstream-ref", "ch-internal", "att-bob-1"} {
		if strings.Contains(profBody, leak) {
			t.Fatalf("self profile leaked forbidden internal/other-user field %q: %s", leak, profBody)
		}
	}
	var prof map[string]any
	_ = json.Unmarshal(profRec.Body.Bytes(), &prof)
	models, _ := prof["models"].([]any)
	if len(models) != 1 || models[0].(map[string]any)["logical_model"] != "gpt-4o" {
		t.Fatalf("expected only authorized gpt-4o model for alice, got %+v", models)
	}
	sumMap := prof["summary"].(map[string]any)
	if int(sumMap["total_tokens"].(float64)) != 150 || int(sumMap["total_attempts"].(float64)) != 1 {
		t.Fatalf("expected alice summary 150 tokens / 1 attempt, got %+v", sumMap)
	}

	// 2. Alice GET /api/v1/self/usage sees only att-alice-1 (not bob's att-bob-1)
	usageRec := doJSONReq(adm, http.MethodGet, "/api/v1/self/usage", "alice-secret", nil)
	if usageRec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/self/usage failed: %d", usageRec.Code)
	}
	if strings.Contains(usageRec.Body.String(), "att-bob-1") || !strings.Contains(usageRec.Body.String(), "att-alice-1") {
		t.Fatalf("self usage isolation mismatch: %s", usageRec.Body.String())
	}

	// 3. Alice cannot revoke Bob's key (403 FORBIDDEN)
	crossRev := doJSONReq(adm, http.MethodPost, "/api/v1/self/keys/revoke", "alice-secret", map[string]string{"key_id": "k-c2"})
	if crossRev.Code != http.StatusForbidden {
		t.Fatalf("expected 403 revoking bob's key, got %d (%s)", crossRev.Code, crossRev.Body.String())
	}

	// 4. Alice can create up to 10 active keys (already has 1, so 9 more succeed, 10th fails with 400)
	var createdIDs []string
	var firstCreatedSecret string
	for i := 0; i < 9; i++ {
		cr := doJSONReq(adm, http.MethodPost, "/api/v1/self/keys/create", "alice-secret", map[string]string{})
		if cr.Code != http.StatusCreated {
			t.Fatalf("create self key #%d failed: %d (%s)", i+1, cr.Code, cr.Body.String())
		}
		var out map[string]any
		_ = json.Unmarshal(cr.Body.Bytes(), &out)
		if out["role"] != "caller" {
			t.Fatalf("self-created key must stay role=caller, got %v", out["role"])
		}
		createdIDs = append(createdIDs, out["key_id"].(string))
		if i == 0 {
			firstCreatedSecret = out["api_key"].(string)
		}
	}
	overLimit := doJSONReq(adm, http.MethodPost, "/api/v1/self/keys/create", "alice-secret", map[string]string{})
	if overLimit.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 exceeding max active self keys, got %d (%s)", overLimit.Code, overLimit.Body.String())
	}

	// Newly created key works on self portal & inherits alice scope
	newSelfCheck := doJSONReq(adm, http.MethodGet, "/api/v1/self/keys", firstCreatedSecret, nil)
	if newSelfCheck.Code != http.StatusOK {
		t.Fatalf("expected newly created caller key to authenticate /api/v1/self/keys, got %d", newSelfCheck.Code)
	}

	// 5. Alice revokes her newly created key -> 200 and that key immediately stops working
	revOwn := doJSONReq(adm, http.MethodPost, "/api/v1/self/keys/revoke", "alice-secret", map[string]string{"key_id": createdIDs[0]})
	if revOwn.Code != http.StatusOK {
		t.Fatalf("revoke own key failed: %d (%s)", revOwn.Code, revOwn.Body.String())
	}
	afterRev := doJSONReq(adm, http.MethodGet, "/api/v1/self/keys", firstCreatedSecret, nil)
	if afterRev.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 after own key revoked, got %d", afterRev.Code)
	}

	// 6. Caller remains strictly forbidden from ALL admin endpoints
	for _, ep := range []struct{ m, p string }{
		{http.MethodGet, "/api/v1/overview"},
		{http.MethodGet, "/api/v1/models"},
		{http.MethodGet, "/api/v1/tenants"},
		{http.MethodPost, "/api/v1/keys/create"},
		{http.MethodGet, "/api/v1/credentials"},
		{http.MethodGet, "/api/v1/traces"},
		{http.MethodGet, "/metrics"},
	} {
		rec := doJSONReq(adm, ep.m, ep.p, "alice-secret", map[string]any{})
		if rec.Code != http.StatusForbidden {
			t.Fatalf("caller %s %s expected 403, got %d (%s)", ep.m, ep.p, rec.Code, rec.Body.String())
		}
	}
}
