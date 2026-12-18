package web_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/lelin1997/llm_gateway/internal/admin"
	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/web"
)

func TestWebSecurityHeadersAndStaticAudit(t *testing.T) {
	h := web.Handler()
	req := httptest.NewRequest(http.MethodGet, "/ui/", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 for /ui/, got %d", w.Code)
	}
	csp := w.Header().Get("Content-Security-Policy")
	if !strings.Contains(csp, "default-src 'self'") || strings.Contains(csp, "unsafe-inline") || strings.Contains(csp, "unsafe-eval") {
		t.Fatalf("unexpected or unsafe CSP: %q", csp)
	}
	if w.Header().Get("X-Frame-Options") != "DENY" || w.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("missing security headers: %v", w.Header())
	}

	// Verify app.js contains ZERO forbidden XSS/Storage/Dialog patterns
	jsBytes, err := os.ReadFile("static/app.js")
	if err != nil {
		t.Fatalf("read app.js: %v", err)
	}
	js := string(jsBytes)
	forbidden := []string{
		"innerHTML", "outerHTML", "insertAdjacentHTML", "document.write",
		"localStorage", "sessionStorage", "alert(", "confirm(", "prompt(",
	}
	for _, pat := range forbidden {
		if strings.Contains(js, pat) {
			t.Fatalf("forbidden insecure pattern %q found in app.js", pat)
		}
	}

	cssBytes, err := os.ReadFile("static/styles.css")
	if err != nil {
		t.Fatalf("read styles.css: %v", err)
	}
	if strings.Contains(string(cssBytes), "transition: all") {
		t.Fatalf("forbidden CSS pattern \"transition: all\" found in styles.css")
	}
}

func TestWebSessionCookieLoginCSRFAndLogout(t *testing.T) {
	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit}

	cfg := kernel.GatewayConfig{
		Version:             "web-v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants:             []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
		APIKeys: []kernel.APIKeyConfig{
			{ID: "k-adm", TenantID: "t1", SubjectID: "adm", Role: core.RolePlatformAdmin, KeySHA256: kernel.HashAPIKey("adm-key")},
			{ID: "k-cal", TenantID: "t1", SubjectID: "cal", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("cal-key")},
		},
		Pipelines: []kernel.PipelineConfig{{
			ID:         "p1",
			Components: []kernel.ComponentInstanceConfig{{ID: "guard-1", Type: components.MandatoryGuardType}},
		}},
	}
	mgr, err := kernel.NewSnapshotManager(cfg, reg, deps)
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	adm := admin.NewHandler(mgr, reg, deps, metrics, audit, nil, cfg)

	// 1. Caller role can log in for Self-Service Portal, but remains strictly blocked from Admin APIs
	reqCalLogin := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", strings.NewReader(`{"api_key":"cal-key"}`))
	wCalLogin := httptest.NewRecorder()
	adm.ServeHTTP(wCalLogin, reqCalLogin)
	if wCalLogin.Code != http.StatusOK {
		t.Fatalf("expected caller login 200, got %d body=%s", wCalLogin.Code, wCalLogin.Body.String())
	}
	var calLoginResp map[string]any
	_ = json.Unmarshal(wCalLogin.Body.Bytes(), &calLoginResp)
	calCSRF, _ := calLoginResp["csrf_token"].(string)
	var calCookie *http.Cookie
	for _, c := range wCalLogin.Result().Cookies() {
		if c.Name == "llmgw_session" {
			calCookie = c
		}
	}
	if calCookie == nil || calCSRF == "" {
		t.Fatalf("expected caller session cookie and csrf_token")
	}

	reqCalSelf := httptest.NewRequest(http.MethodGet, "/api/v1/self/profile", nil)
	reqCalSelf.AddCookie(calCookie)
	wCalSelf := httptest.NewRecorder()
	adm.ServeHTTP(wCalSelf, reqCalSelf)
	if wCalSelf.Code != http.StatusOK {
		t.Fatalf("expected caller /api/v1/self/profile 200, got %d body=%s", wCalSelf.Code, wCalSelf.Body.String())
	}

	reqCalSelfNoCSRF := httptest.NewRequest(http.MethodPost, "/api/v1/self/keys/create", strings.NewReader(`{}`))
	reqCalSelfNoCSRF.AddCookie(calCookie)
	wCalSelfNoCSRF := httptest.NewRecorder()
	adm.ServeHTTP(wCalSelfNoCSRF, reqCalSelfNoCSRF)
	if wCalSelfNoCSRF.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on caller self/keys/create without X-CSRF-Token, got %d", wCalSelfNoCSRF.Code)
	}

	reqCalAdmin := httptest.NewRequest(http.MethodGet, "/api/v1/overview", nil)
	reqCalAdmin.AddCookie(calCookie)
	wCalAdmin := httptest.NewRecorder()
	adm.ServeHTTP(wCalAdmin, reqCalAdmin)
	if wCalAdmin.Code != http.StatusForbidden {
		t.Fatalf("expected caller admin /api/v1/overview 403, got %d", wCalAdmin.Code)
	}

	// 2. Admin login returns HttpOnly + SameSite=Strict cookie & CSRF token
	reqLogin := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", strings.NewReader(`{"api_key":"adm-key"}`))
	wLogin := httptest.NewRecorder()
	adm.ServeHTTP(wLogin, reqLogin)
	if wLogin.Code != http.StatusOK {
		t.Fatalf("expected admin login 200, got %d body=%s", wLogin.Code, wLogin.Body.String())
	}
	cookies := wLogin.Result().Cookies()
	var sessCookie *http.Cookie
	for _, c := range cookies {
		if c.Name == "llmgw_session" {
			sessCookie = c
		}
	}
	if sessCookie == nil || !sessCookie.HttpOnly || sessCookie.SameSite != http.SameSiteStrictMode {
		t.Fatalf("expected HttpOnly SameSite=Strict session cookie, got %+v", sessCookie)
	}
	var loginResp map[string]any
	_ = json.Unmarshal(wLogin.Body.Bytes(), &loginResp)
	csrfToken, _ := loginResp["csrf_token"].(string)
	if csrfToken == "" {
		t.Fatalf("missing csrf_token in login response")
	}

	// 3. State-changing POST with cookie WITHOUT X-CSRF-Token MUST fail with 403!
	cfgBytes, _ := json.Marshal(cfg)
	reqNoCSRF := httptest.NewRequest(http.MethodPost, "/api/v1/config/validate", bytes.NewReader(cfgBytes))
	reqNoCSRF.AddCookie(sessCookie)
	wNoCSRF := httptest.NewRecorder()
	adm.ServeHTTP(wNoCSRF, reqNoCSRF)
	if wNoCSRF.Code != http.StatusForbidden {
		t.Fatalf("expected 403 when CSRF header missing, got %d", wNoCSRF.Code)
	}

	// 4. With valid X-CSRF-Token -> 200 OK
	reqCSRF := httptest.NewRequest(http.MethodPost, "/api/v1/config/validate", bytes.NewReader(cfgBytes))
	reqCSRF.AddCookie(sessCookie)
	reqCSRF.Header.Set("X-CSRF-Token", csrfToken)
	wCSRF := httptest.NewRecorder()
	adm.ServeHTTP(wCSRF, reqCSRF)
	if wCSRF.Code != http.StatusOK {
		t.Fatalf("expected 200 with valid CSRF token, got %d body=%s", wCSRF.Code, wCSRF.Body.String())
	}

	// 5. Logout invalidates session immediately
	reqOut := httptest.NewRequest(http.MethodPost, "/api/v1/auth/logout", nil)
	reqOut.AddCookie(sessCookie)
	reqOut.Header.Set("X-CSRF-Token", csrfToken)
	wOut := httptest.NewRecorder()
	adm.ServeHTTP(wOut, reqOut)
	if wOut.Code != http.StatusOK {
		t.Fatalf("expected 200 on logout, got %d", wOut.Code)
	}

	reqAfter := httptest.NewRequest(http.MethodGet, "/api/v1/overview", nil)
	reqAfter.AddCookie(sessCookie)
	wAfter := httptest.NewRecorder()
	adm.ServeHTTP(wAfter, reqAfter)
	if wAfter.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 after logout, got %d", wAfter.Code)
	}
}
