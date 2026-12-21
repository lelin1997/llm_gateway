package admin

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/lelin1997/llm_gateway/internal/bundle"
	"github.com/lelin1997/llm_gateway/internal/config"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/crypto"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/replica"
	"github.com/lelin1997/llm_gateway/internal/resources"
	"github.com/lelin1997/llm_gateway/internal/rollout"
	"github.com/lelin1997/llm_gateway/internal/telemetry"
	"github.com/lelin1997/llm_gateway/internal/worker"
)

const (
	sessionCookieName     = "llmgw_session"
	hostSessionCookieName = "__Host-llmgw_session"
	defaultMaxSessions    = 1024
	loginRateLimitPerMin  = 10
)

// ConfigVersion stores an immutable configuration snapshot version for audit and rollback.
type ConfigVersion struct {
	Version     string               `json:"version"`
	PublishedAt time.Time            `json:"published_at"`
	PublishedBy string               `json:"published_by"`
	Config      kernel.GatewayConfig `json:"config"`
}

type adminSession struct {
	ID        string
	CSRFToken string
	Identity  core.Identity
	ExpiresAt time.Time
}

// Handler implements the authenticated, RBAC-enforced, rate-limited Control Plane / Management API.
type Handler struct {
	snapshots *kernel.SnapshotManager
	registry  *kernel.Registry
	deps      kernel.ComponentDeps
	metrics      *core.InMemoryMetrics
	audit        *core.InMemoryAudit
	ledger       core.AttemptLedger
	creds        *crypto.EncryptedCredentialStore
	engine       *kernel.Engine
	bundles      *bundle.Store
	sup          *worker.Supervisor
	resources    *resources.Registry
	replicaStore   replica.StateStore
	reconciler     *replica.Reconciler
	replicaID      string
	telemetryStore telemetry.Store
	telemetryIng   *telemetry.Ingester
	rolloutCtrl    *rollout.Controller

	mode              string
	startedAt         time.Time
	trustProxyProto   bool
	forceSecureCookie bool
	maxSessions       int
	loginRateLimit    int
	apiRateLimit      int
	sessionTTL        time.Duration
	maxSelfKeys       int

	patchMu         sync.Mutex
	mu              sync.Mutex
	history         []ConfigVersion
	activeCfg       kernel.GatewayConfig
	rateWindow      map[string]*rateBucket
	loginRateWindow map[string]*rateBucket
	sessions        map[string]*adminSession
}

type rateBucket struct {
	windowStart time.Time
	count       int
}

// NewHandler creates a Control Plane HTTP handler.
func NewHandler(
	snapshots *kernel.SnapshotManager,
	registry *kernel.Registry,
	deps kernel.ComponentDeps,
	metrics *core.InMemoryMetrics,
	audit *core.InMemoryAudit,
	ledger core.AttemptLedger,
	initialCfg kernel.GatewayConfig,
) *Handler {
	return &Handler{
		snapshots:  snapshots,
		registry:   registry,
		deps:       deps,
		metrics:    metrics,
		audit:      audit,
		ledger:     ledger,
		mode:            "all",
		startedAt:       time.Now().UTC(),
		maxSessions:     defaultMaxSessions,
		loginRateLimit:  loginRateLimitPerMin,
		apiRateLimit:    120,
		sessionTTL:      1 * time.Hour,
		maxSelfKeys:     maxSelfActiveKeys,
		activeCfg:       initialCfg,
		rateWindow:      make(map[string]*rateBucket),
		loginRateWindow: make(map[string]*rateBucket),
		sessions:        make(map[string]*adminSession),
		history: []ConfigVersion{
			{
				Version:     initialCfg.Version,
				PublishedAt: time.Now().UTC(),
				PublishedBy: "bootstrap",
				Config:      initialCfg,
			},
		},
	}
}

// SetMode records the node operating mode ("all", "control", "data") for cluster inspection.
func (h *Handler) SetMode(mode string) {
	if mode != "" {
		h.mode = mode
	}
}

// SetSecurityOptions configures proxy header trust and strict Secure/__Host- cookie enforcement.
func (h *Handler) SetSecurityOptions(trustProxy, forceSecureCookie bool) {
	h.mu.Lock()
	h.trustProxyProto = trustProxy
	h.forceSecureCookie = forceSecureCookie
	h.mu.Unlock()
}

// SetMaxSessions overrides the maximum concurrent admin sessions kept in memory.
func (h *Handler) SetMaxSessions(n int) {
	h.mu.Lock()
	if n > 0 {
		h.maxSessions = n
	}
	h.mu.Unlock()
}

// SetLimits configures control plane rate limits, session capacity/TTL, and caller self-service key cap.
func (h *Handler) SetLimits(loginPerMin, apiPerMin, maxSessions int, sessionTTL time.Duration, maxSelfKeys int) {
	h.mu.Lock()
	if loginPerMin > 0 {
		h.loginRateLimit = loginPerMin
	}
	if apiPerMin > 0 {
		h.apiRateLimit = apiPerMin
	}
	if maxSessions > 0 {
		h.maxSessions = maxSessions
	}
	if sessionTTL > 0 {
		h.sessionTTL = sessionTTL
	}
	if maxSelfKeys > 0 {
		h.maxSelfKeys = maxSelfKeys
	}
	h.mu.Unlock()
}

// SetCredentialStore binds the encrypted credential store for control-plane credential management.
func (h *Handler) SetCredentialStore(c *crypto.EncryptedCredentialStore) {
	h.creds = c
}

// SetV12Services attaches v1.2 Engine, ZIP Bundle Store, Worker Supervisor, Resource Catalog, and Replica Sync.
func (h *Handler) SetV12Services(
	eng *kernel.Engine,
	bundles *bundle.Store,
	sup *worker.Supervisor,
	res *resources.Registry,
	repStore replica.StateStore,
	rec *replica.Reconciler,
	replicaID string,
) {
	h.engine = eng
	h.bundles = bundles
	h.sup = sup
	h.resources = res
	h.replicaStore = repStore
	h.reconciler = rec
	h.replicaID = replicaID
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Security-Policy", "default-src 'none'")
	w.Header().Set("Permissions-Policy", "camera=(), microphone=(), geolocation=()")
	w.Header().Set("Content-Type", "application/json")

	// Public health probe (no sensitive data)
	if r.URL.Path == "/api/v1/health" {
		if r.Method != http.MethodGet {
			writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
			return
		}
		snap := h.snapshots.Current()
		writeJSON(w, http.StatusOK, map[string]any{
			"status":  "ok",
			"version": snap.Version,
		})
		return
	}

	if r.URL.Path == "/readyz" || r.URL.Path == "/api/v1/readyz" {
		if r.Method != http.MethodGet {
			writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
			return
		}
		if h.reconciler != nil && !h.reconciler.IsReady() {
			writeJSONError(w, http.StatusServiceUnavailable, "NOT_READY", "replica workers or bundles not converged")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ready":   true,
			"version": h.snapshots.Current().Version,
		})
		return
	}

	// Web Session Login (exchanges admin API key for HttpOnly cookie + CSRF token)
	if r.URL.Path == "/api/v1/auth/login" {
		h.handleAuthLogin(w, r)
		return
	}

	// Prometheus metrics endpoint (requires authenticated admin/tenant_admin)
	if r.URL.Path == "/metrics" {
		if r.Method != http.MethodGet {
			writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
			return
		}
		id, _, _, authErr := h.authenticateRequest(r)
		if authErr != nil {
			writeJSONError(w, http.StatusUnauthorized, string(authErr.Code), authErr.Message)
			return
		}
		if id.Role != core.RolePlatformAdmin && id.Role != core.RoleTenantAdmin {
			writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "admin role required")
			return
		}
		if !h.allowRate("metrics:" + id.APIKeyID) {
			writeJSONError(w, http.StatusTooManyRequests, string(core.CodeRateLimited), "metrics endpoint rate limit exceeded")
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if h.metrics != nil {
			_, _ = w.Write([]byte(h.metrics.PrometheusText()))
		}
		return
	}

	// All remaining /api/v1/* endpoints require authentication, rate limit, CSRF (when cookie-authed), and role RBAC.
	id, sess, viaCookie, authErr := h.authenticateRequest(r)
	if authErr != nil {
		writeJSONError(w, http.StatusUnauthorized, string(authErr.Code), authErr.Message)
		return
	}
	if !h.allowRate(id.APIKeyID) {
		writeJSONError(w, http.StatusTooManyRequests, string(core.CodeRateLimited), "management API rate limit exceeded")
		return
	}
	if viaCookie && isStateChangingMethod(r.Method) {
		csrfHeader := strings.TrimSpace(r.Header.Get("X-CSRF-Token"))
		if sess == nil || len(csrfHeader) == 0 || subtle.ConstantTimeCompare([]byte(csrfHeader), []byte(sess.CSRFToken)) != 1 {
			writeJSONError(w, http.StatusForbidden, "CSRF_FAILED", "missing or invalid X-CSRF-Token")
			return
		}
	}

	snap := h.snapshots.Current()
	// Session & Caller Self-Service endpoints (available to caller, tenant_admin, and platform_admin)
	switch r.URL.Path {
	case "/api/v1/auth/logout":
		h.handleAuthLogout(w, r, sess)
		return
	case "/api/v1/auth/me":
		h.handleAuthMe(w, r, id, sess)
		return
	case "/api/v1/self/profile":
		h.handleSelfProfile(w, r, id, snap)
		return
	case "/api/v1/self/keys":
		h.handleSelfKeys(w, r, id)
		return
	case "/api/v1/self/keys/create":
		h.handleSelfKeyCreate(w, r, id)
		return
	case "/api/v1/self/keys/revoke":
		h.handleSelfKeyRevoke(w, r, id)
		return
	case "/api/v1/self/usage":
		h.handleSelfUsage(w, r, id)
		return
	}

	if id.Role != core.RolePlatformAdmin && id.Role != core.RoleTenantAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "management API requires admin role")
		return
	}

	switch r.URL.Path {
	case "/api/v1/overview":
		h.handleOverview(w, r, id, snap)
	case "/api/v1/models":
		h.handleModels(w, r, id, snap)
	case "/api/v1/components":
		h.handleComponents(w, r)
	case "/api/v1/pipelines":
		h.handlePipelines(w, r, id, snap)
	case "/api/v1/config/active":
		h.handleConfigActive(w, r, id)
	case "/api/v1/config/validate":
		h.handleConfigValidate(w, r, id)
	case "/api/v1/config/publish":
		h.handleConfigPublish(w, r, id)
	case "/api/v1/config/rollback":
		h.handleConfigRollback(w, r, id)
	case "/api/v1/config/versions":
		h.handleConfigVersions(w, r, id)
	case "/api/v1/tenants":
		h.handleTenants(w, r, id)
	case "/api/v1/tenants/upsert":
		h.handleTenantUpsert(w, r, id)
	case "/api/v1/keys/create":
		h.handleKeyCreate(w, r, id)
	case "/api/v1/keys/update":
		h.handleKeyUpdate(w, r, id)
	case "/api/v1/keys/revoke":
		h.handleKeyRevoke(w, r, id)
	case "/api/v1/groups/upsert":
		h.handleGroupUpsert(w, r, id)
	case "/api/v1/groups/delete":
		h.handleGroupDelete(w, r, id)
	case "/api/v1/credentials":
		h.handleCredentialsList(w, r, id)
	case "/api/v1/credentials/upsert":
		h.handleCredentialUpsert(w, r, id)
	case "/api/v1/credentials/delete":
		h.handleCredentialDelete(w, r, id)
	case "/api/v1/packages":
		h.handlePackagesList(w, r)
	case "/api/v1/packages/upload":
		h.handlePackagesUpload(w, r, id)
	case "/api/v1/packages/approve":
		h.handlePackagesApprove(w, r, id)
	case "/api/v1/packages/install":
		h.handlePackagesInstall(w, r, id)
	case "/api/v1/packages/uninstall":
		h.handlePackagesUninstall(w, r, id)
	case "/api/v1/packages/default-config":
		h.handlePackagesDefaultConfig(w, r, id)
	case "/api/v1/workers":
		h.handleWorkersList(w, r)
	case "/api/v1/resources":
		h.handleResourcesList(w, r, id)
	case "/api/v1/resources/upsert":
		h.handleResourcesUpsert(w, r, id)
	case "/api/v1/resources/delete":
		h.handleResourcesDelete(w, r, id)
	case "/api/v1/replicas":
		h.handleReplicasList(w, r, snap)
	case "/api/v1/usage/attempts":
		h.handleUsageAttempts(w, r, id, "")
	case "/api/v1/usage/pending":
		h.handleUsageAttempts(w, r, id, string(core.AttemptStatusPendingReconcile))
	case "/api/v1/audit":
		h.handleAudit(w, r, id)
	case "/api/v1/cluster":
		h.handleCluster(w, r, id, snap)
	case "/api/v1/traces":
		h.handleGatewayTraces(w, r, id)
	case "/api/v1/traces/detail":
		h.handleGatewayTraceDetail(w, r, id)
	case "/api/v1/components/logs":
		h.handleComponentLogs(w, r, id)
	case "/api/v1/components/traces":
		h.handleComponentSpans(w, r, id)
	case "/api/v1/components/metrics":
		h.handleComponentMetrics(w, r, id)
	case "/api/v1/components/dashboard":
		h.handleComponentDashboard(w, r, id, snap)
	case "/api/v1/telemetry/diagnostics":
		h.handleTelemetryDiagnostics(w, r, id)
	case "/api/v1/components/config/patch":
		h.handleComponentConfigPatch(w, r, id)
	case "/api/v1/rollouts":
		h.handleRollouts(w, r, id)
	case "/api/v1/rollouts/detail":
		h.handleRolloutDetail(w, r, id)
	case "/api/v1/rollouts/start":
		h.handleRolloutAction(w, r, id, "start")
	case "/api/v1/rollouts/pause":
		h.handleRolloutAction(w, r, id, "pause")
	case "/api/v1/rollouts/resume":
		h.handleRolloutAction(w, r, id, "resume")
	case "/api/v1/rollouts/promote":
		h.handleRolloutAction(w, r, id, "promote")
	case "/api/v1/rollouts/rollback":
		h.handleRolloutAction(w, r, id, "rollback")
	case "/api/v1/rollouts/weight":
		h.handleRolloutAction(w, r, id, "weight")
	default:
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "endpoint not found")
	}
}

func (h *Handler) authenticateRequest(r *http.Request) (core.Identity, *adminSession, bool, *core.GatewayError) {
	snap := h.snapshots.Current()
	if r.Header.Get("Authorization") != "" || r.Header.Get("X-Api-Key") != "" {
		id, err := kernel.BindIdentity(r.Header, snap)
		return id, nil, false, err
	}
	var cookie *http.Cookie
	for _, cname := range []string{hostSessionCookieName, sessionCookieName} {
		if c, err := r.Cookie(cname); err == nil && strings.TrimSpace(c.Value) != "" {
			cookie = c
			break
		}
	}
	if cookie == nil {
		return core.Identity{}, nil, false, core.NewError(core.CodeAuthFailed, core.SourceKernel, "missing credentials", false)
	}

	h.mu.Lock()
	sess, ok := h.sessions[cookie.Value]
	if ok && time.Now().UTC().After(sess.ExpiresAt) {
		delete(h.sessions, cookie.Value)
		ok = false
		sess = nil
	}
	h.mu.Unlock()
	if !ok || sess == nil {
		return core.Identity{}, nil, true, core.NewError(core.CodeAuthFailed, core.SourceKernel, "session invalid or expired", false)
	}
	// Verify API key backing this session has not been revoked in active snapshot.
	for _, k := range snap.KeysBySHA256 {
		if k.ID == sess.Identity.APIKeyID && k.Revoked {
			h.mu.Lock()
			delete(h.sessions, cookie.Value)
			h.mu.Unlock()
			return core.Identity{}, nil, true, core.NewError(core.CodeAuthFailed, core.SourceKernel, "API key revoked", false)
		}
	}
	return sess.Identity.Clone(), sess, true, nil
}

func (h *Handler) isSecureRequest(r *http.Request) bool {
	h.mu.Lock()
	trustProxy := h.trustProxyProto
	forceSecure := h.forceSecureCookie
	h.mu.Unlock()
	if forceSecure || r.TLS != nil {
		return true
	}
	return trustProxy && strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https")
}

func (h *Handler) clientIP(r *http.Request) string {
	h.mu.Lock()
	trustProxy := h.trustProxyProto
	h.mu.Unlock()
	if trustProxy {
		if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
			if idx := strings.IndexByte(xff, ','); idx >= 0 {
				xff = xff[:idx]
			}
			if ip := strings.TrimSpace(xff); ip != "" {
				return ip
			}
		}
	}
	host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err == nil && host != "" {
		return host
	}
	if r.RemoteAddr != "" {
		return strings.TrimSpace(r.RemoteAddr)
	}
	return "unknown"
}

func (h *Handler) allowLoginRate(ip string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.loginRateWindow == nil {
		h.loginRateWindow = make(map[string]*rateBucket)
	}
	now := time.Now()
	if len(h.loginRateWindow) > 1024 {
		for k, b := range h.loginRateWindow {
			if now.Sub(b.windowStart) >= time.Minute {
				delete(h.loginRateWindow, k)
			}
		}
	}
	b, ok := h.loginRateWindow[ip]
	if !ok || now.Sub(b.windowStart) >= time.Minute {
		h.loginRateWindow[ip] = &rateBucket{windowStart: now, count: 1}
		return true
	}
	limit := h.loginRateLimit
	if limit <= 0 {
		limit = loginRateLimitPerMin
	}
	if b.count >= limit {
		return false
	}
	b.count++
	return true
}

func (h *Handler) handleAuthLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	ip := h.clientIP(r)
	if !h.allowLoginRate(ip) {
		if h.audit != nil {
			h.audit.Record(r.Context(), core.AuditEvent{
				Timestamp: time.Now().UTC(),
				EventType: "auth_login_rate_limited",
				Outcome:   "blocked",
				Metadata:  map[string]string{"client_ip": ip},
			})
		}
		w.Header().Set("Retry-After", "60")
		writeJSONError(w, http.StatusTooManyRequests, string(core.CodeRateLimited), "too many login attempts; please retry later")
		return
	}
	var req struct {
		APIKey string `json:"api_key"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 8*1024)).Decode(&req); err != nil || strings.TrimSpace(req.APIKey) == "" {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "api_key is required")
		return
	}
	hdr := http.Header{"Authorization": []string{"Bearer " + strings.TrimSpace(req.APIKey)}}
	snap := h.snapshots.Current()
	id, authErr := kernel.BindIdentity(hdr, snap)
	if authErr != nil {
		if h.audit != nil {
			h.audit.Record(r.Context(), core.AuditEvent{
				Timestamp: time.Now().UTC(),
				EventType: "auth_login_failed",
				Outcome:   "denied",
				Metadata:  map[string]string{"client_ip": ip},
			})
		}
		writeJSONError(w, http.StatusUnauthorized, string(authErr.Code), authErr.Message)
		return
	}
	if id.Role != core.RolePlatformAdmin && id.Role != core.RoleTenantAdmin && id.Role != core.RoleCaller {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "unsupported account role for console login")
		return
	}

	sid, err := randomHexToken(32)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, string(core.CodeInternalError), "failed creating session")
		return
	}
	csrf, err := randomHexToken(24)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, string(core.CodeInternalError), "failed creating csrf token")
		return
	}
	now := time.Now().UTC()
	h.mu.Lock()
	ttl := h.sessionTTL
	if ttl <= 0 {
		ttl = 1 * time.Hour
	}
	sess := &adminSession{
		ID:        sid,
		CSRFToken: csrf,
		Identity:  id.Clone(),
		ExpiresAt: now.Add(ttl),
	}
	for k, existing := range h.sessions {
		if now.After(existing.ExpiresAt) {
			delete(h.sessions, k)
		}
	}
	maxCap := h.maxSessions
	if maxCap <= 0 {
		maxCap = defaultMaxSessions
	}
	for len(h.sessions) >= maxCap {
		oldestKey := ""
		var oldestExp time.Time
		for k, existing := range h.sessions {
			if oldestKey == "" || existing.ExpiresAt.Before(oldestExp) {
				oldestKey = k
				oldestExp = existing.ExpiresAt
			}
		}
		if oldestKey == "" {
			break
		}
		delete(h.sessions, oldestKey)
	}
	h.sessions[sid] = sess
	h.mu.Unlock()

	isSecure := h.isSecureRequest(r)
	cookieName := sessionCookieName
	if isSecure {
		cookieName = hostSessionCookieName
	}
	http.SetCookie(w, &http.Cookie{
		Name:     cookieName,
		Value:    sid,
		Path:     "/",
		MaxAge:   int(ttl.Seconds()),
		HttpOnly: true,
		Secure:   isSecure,
		SameSite: http.SameSiteStrictMode,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"authenticated": true,
		"csrf_token":    csrf,
		"role":          id.Role,
		"tenant_id":     id.TenantID,
		"subject_id":    id.SubjectID,
		"api_key_id":    id.APIKeyID,
	})
}

func (h *Handler) handleAuthLogout(w http.ResponseWriter, r *http.Request, sess *adminSession) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if sess != nil {
		h.mu.Lock()
		delete(h.sessions, sess.ID)
		h.mu.Unlock()
	}
	isSecure := h.isSecureRequest(r)
	for _, cname := range []string{sessionCookieName, hostSessionCookieName} {
		http.SetCookie(w, &http.Cookie{
			Name:     cname,
			Value:    "",
			Path:     "/",
			MaxAge:   -1,
			HttpOnly: true,
			Secure:   isSecure,
			SameSite: http.SameSiteStrictMode,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"logged_out": true})
}

func (h *Handler) handleAuthMe(w http.ResponseWriter, r *http.Request, id core.Identity, sess *adminSession) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	csrf := ""
	if sess != nil {
		csrf = sess.CSRFToken
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"authenticated": true,
		"csrf_token":    csrf,
		"role":          id.Role,
		"tenant_id":     id.TenantID,
		"subject_id":    id.SubjectID,
		"api_key_id":    id.APIKeyID,
	})
}

func (h *Handler) allowRate(keyID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	if len(h.rateWindow) > 1024 {
		for k, bucket := range h.rateWindow {
			if now.Sub(bucket.windowStart) >= time.Minute {
				delete(h.rateWindow, k)
			}
		}
	}
	b, ok := h.rateWindow[keyID]
	if !ok || now.Sub(b.windowStart) >= time.Minute {
		h.rateWindow[keyID] = &rateBucket{windowStart: now, count: 1}
		return true
	}
	limit := h.apiRateLimit
	if limit <= 0 {
		limit = 120
	}
	if b.count >= limit {
		return false
	}
	b.count++
	return true
}

func (h *Handler) handleOverview(w http.ResponseWriter, r *http.Request, id core.Identity, snap *kernel.Snapshot) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	pendingCount := 0
	totalAttempts := 0
	if h.ledger != nil {
		tenantFilter := id.TenantID
		if id.Role == core.RolePlatformAdmin {
			tenantFilter = ""
		}
		if recs, err := h.ledger.ListRecords(r.Context(), tenantFilter, ""); err == nil {
			totalAttempts = len(recs)
			for _, rec := range recs {
				if rec.Status == core.AttemptStatusPendingReconcile {
					pendingCount++
				}
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"snapshot_version":  snap.Version,
		"policy_version":    snap.PolicyVersion,
		"compiled_at":       snap.CompiledAt,
		"pipeline_count":    len(snap.Pipelines),
		"total_attempts":    totalAttempts,
		"pending_reconcile": pendingCount,
		"role":              id.Role,
		"tenant_scope":      id.TenantID,
	})
}

func (h *Handler) handleModels(w http.ResponseWriter, r *http.Request, id core.Identity, snap *kernel.Snapshot) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	type modelEntry struct {
		ID              string   `json:"id,omitempty"`
		Scope           string   `json:"scope"`
		Pipelines       []string `json:"pipelines,omitempty"`
		PipelineID      string   `json:"pipeline_id,omitempty"`
		RouterID        string   `json:"router_id,omitempty"`
		Strategy        string   `json:"strategy"`
		LogicalModel    string   `json:"logical_model"`
		TargetModel     string   `json:"target_model"`
		Channel         string   `json:"channel"`
		Provider        string   `json:"provider"`
		EndpointURL     string   `json:"endpoint_url"`
		CredentialRef   string   `json:"credential_ref,omitempty"`
		AllowPrivate    bool     `json:"allow_private"`
		Priority        int      `json:"priority"`
		Weight          int      `json:"weight"`
		CostPer1KTokens float64  `json:"cost_per_1k_tokens"`
	}
	var items []modelEntry
	for _, cat := range snap.ModelCatalog {
		if id.Role != core.RolePlatformAdmin && (!id.AllowsModel(cat.Model) || !id.AllowsChannel(cat.Channel)) {
			continue
		}
		if id.Role != core.RolePlatformAdmin && len(cat.Pipelines) > 0 {
			anyAllowed := false
			for _, pid := range cat.Pipelines {
				if pid == "*" || id.AllowsPipeline(pid) {
					anyAllowed = true
					break
				}
			}
			if !anyAllowed {
				continue
			}
		}
		items = append(items, modelEntry{
			ID:              cat.ID,
			Scope:           "global",
			Pipelines:       append([]string(nil), cat.Pipelines...),
			Strategy:        "catalog",
			LogicalModel:    cat.LogicalModel,
			TargetModel:     cat.Model,
			Channel:         cat.Channel,
			Provider:        cat.Provider,
			EndpointURL:     cat.EndpointURL,
			CredentialRef:   cat.CredentialRef,
			AllowPrivate:    cat.AllowPrivate,
			Priority:        cat.Priority,
			Weight:          cat.Weight,
			CostPer1KTokens: cat.CostPer1KTokens,
		})
	}
	for _, ch := range snap.DescribeChains() {
		if id.Role != core.RolePlatformAdmin && !id.AllowsPipeline(ch.PipelineID) {
			continue
		}
		for _, comp := range ch.Components {
			if comp.Type == "router_basic" {
				m, _ := comp.Config["model"].(string)
				c, _ := comp.Config["channel"].(string)
				p, _ := comp.Config["provider"].(string)
				ep, _ := comp.Config["endpoint_url"].(string)
				cr, _ := comp.Config["credential_ref"].(string)
				ap, _ := comp.Config["allow_private"].(bool)
				if id.Role != core.RolePlatformAdmin && (!id.AllowsModel(m) || !id.AllowsChannel(c)) {
					continue
				}
				items = append(items, modelEntry{
					Scope: "pipeline", PipelineID: ch.PipelineID, RouterID: comp.ID, Strategy: "basic",
					LogicalModel: m, TargetModel: m, Channel: c, Provider: p, EndpointURL: ep,
					CredentialRef: cr, AllowPrivate: ap,
				})
			}
			if comp.Type == "router_catalog" {
				strat, _ := comp.Config["strategy"].(string)
				rawRoutes, _ := comp.Config["routes"].(map[string]any)
				for lm, listRaw := range rawRoutes {
					b, _ := json.Marshal(listRaw)
					var cands []map[string]any
					_ = json.Unmarshal(b, &cands)
					for _, cand := range cands {
						m, _ := cand["model"].(string)
						c, _ := cand["channel"].(string)
						p, _ := cand["provider"].(string)
						ep, _ := cand["endpoint_url"].(string)
						cr, _ := cand["credential_ref"].(string)
						ap, _ := cand["allow_private"].(bool)
						pri, _ := cand["priority"].(float64)
						wt, _ := cand["weight"].(float64)
						cost, _ := cand["cost_per_1k_tokens"].(float64)
						if id.Role != core.RolePlatformAdmin && (!id.AllowsModel(m) || !id.AllowsChannel(c)) {
							continue
						}
						items = append(items, modelEntry{
							Scope: "pipeline", PipelineID: ch.PipelineID, RouterID: comp.ID, Strategy: strat,
							LogicalModel: lm, TargetModel: m, Channel: c, Provider: p, EndpointURL: ep,
							CredentialRef: cr, AllowPrivate: ap, Priority: int(pri), Weight: int(wt), CostPer1KTokens: cost,
						})
					}
				}
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"models": items})
}

func (h *Handler) handleComponents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"components": h.registry.ListDescriptors(),
	})
}

func (h *Handler) handlePipelines(w http.ResponseWriter, r *http.Request, id core.Identity, snap *kernel.Snapshot) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	chains := snap.DescribeChains()
	if id.Role != core.RolePlatformAdmin {
		filtered := make([]kernel.ChainDescription, 0, len(chains))
		for _, ch := range chains {
			if id.AllowsPipeline(ch.PipelineID) {
				filtered = append(filtered, ch)
			}
		}
		chains = filtered
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"version": snap.Version,
		"chains":  chains,
	})
}

func (h *Handler) handleConfigActive(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if id.Role != core.RolePlatformAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "platform_admin role required")
		return
	}
	h.mu.Lock()
	cfg := h.activeCfg
	h.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{
		"version": cfg.Version,
		"config":  cfg,
	})
}

func (h *Handler) handleConfigValidate(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if id.Role != core.RolePlatformAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "platform_admin role required")
		return
	}
	cfg, err := decodeBoundedConfig(r.Body)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
		return
	}
	snap, err := kernel.CompileSnapshot(cfg, h.registry, h.deps)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"valid":   true,
		"version": snap.Version,
		"chains":  snap.DescribeChains(),
	})
}

func (h *Handler) handleConfigPublish(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if id.Role != core.RolePlatformAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "platform_admin role required")
		return
	}
	cfg, err := decodeBoundedConfig(r.Body)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
		return
	}
	if err := h.snapshots.Reload(r.Context(), cfg, 5*time.Second); err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
		return
	}

	h.mu.Lock()
	h.activeCfg = cfg
	h.history = append(h.history, ConfigVersion{
		Version:     cfg.Version,
		PublishedAt: time.Now().UTC(),
		PublishedBy: id.SubjectID,
		Config:      cfg,
	})
	h.mu.Unlock()

	h.syncDesiredState(r.Context(), cfg, id.SubjectID)
	h.syncRolloutsFromPublishedConfig(r.Context(), cfg, id.SubjectID)

	h.mu.Lock()
	pubVer := h.activeCfg.Version
	h.mu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{
		"published": true,
		"version":   pubVer,
	})
}

func (h *Handler) handleConfigRollback(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if id.Role != core.RolePlatformAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "platform_admin role required")
		return
	}
	var req struct {
		Version string `json:"version"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&req); err != nil || req.Version == "" {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "version is required")
		return
	}

	h.mu.Lock()
	var target *ConfigVersion
	for i := len(h.history) - 1; i >= 0; i-- {
		if h.history[i].Version == req.Version {
			cv := h.history[i]
			target = &cv
			break
		}
	}
	// Preserve currently revoked keys so rollback NEVER resurrects revoked credentials!
	revokedMap := make(map[string]bool)
	for _, k := range h.activeCfg.APIKeys {
		if k.Revoked {
			revokedMap[k.ID] = true
		}
	}
	h.mu.Unlock()

	if target == nil {
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "target config version not found in history")
		return
	}
	rbCfg := target.Config
	rbKeys := append([]kernel.APIKeyConfig(nil), rbCfg.APIKeys...)
	for i := range rbKeys {
		if revokedMap[rbKeys[i].ID] {
			rbKeys[i].Revoked = true
		}
	}
	rbCfg.APIKeys = rbKeys

	if err := h.snapshots.Reload(r.Context(), rbCfg, 5*time.Second); err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
		return
	}

	h.mu.Lock()
	h.activeCfg = rbCfg
	h.mu.Unlock()

	h.syncDesiredState(r.Context(), rbCfg, id.SubjectID)

	writeJSON(w, http.StatusOK, map[string]any{
		"rolled_back": true,
		"version":     rbCfg.Version,
	})
}

func (h *Handler) handleConfigVersions(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if id.Role != core.RolePlatformAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "platform_admin role required")
		return
	}
	h.mu.Lock()
	items := make([]map[string]any, 0, len(h.history))
	for _, v := range h.history {
		items = append(items, map[string]any{
			"version":      v.Version,
			"published_at": v.PublishedAt,
			"published_by": v.PublishedBy,
		})
	}
	h.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{
		"active_version": h.snapshots.Current().Version,
		"versions":       items,
	})
}

func (h *Handler) handleTenants(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	h.mu.Lock()
	cfg := h.activeCfg
	h.mu.Unlock()

	var tenants []kernel.TenantConfig
	for _, t := range cfg.Tenants {
		if id.Role != core.RolePlatformAdmin && t.ID != id.TenantID {
			continue
		}
		tenants = append(tenants, t)
	}
	var groups []kernel.UserGroupConfig
	for _, g := range cfg.UserGroups {
		if id.Role != core.RolePlatformAdmin && g.TenantID != "" && g.TenantID != id.TenantID {
			continue
		}
		groups = append(groups, g)
	}
	type maskedKey struct {
		ID                string    `json:"id"`
		TenantID          string    `json:"tenant_id"`
		SubjectID         string    `json:"subject_id"`
		Role              core.Role `json:"role"`
		Revoked           bool      `json:"revoked"`
		KeyDigestPrefix   string    `json:"key_digest_prefix"`
		GroupIDs          []string  `json:"group_ids,omitempty"`
		DefaultPipelineID string    `json:"default_pipeline_id,omitempty"`
		AllowedPipelines  []string  `json:"allowed_pipelines,omitempty"`
	}
	var keys []maskedKey
	for _, k := range cfg.APIKeys {
		if id.Role != core.RolePlatformAdmin && k.TenantID != id.TenantID {
			continue
		}
		prefix := k.KeySHA256
		if len(prefix) > 8 {
			prefix = prefix[:8] + "..."
		}
		keys = append(keys, maskedKey{
			ID:                k.ID,
			TenantID:          k.TenantID,
			SubjectID:         k.SubjectID,
			Role:              k.Role,
			Revoked:           k.Revoked,
			KeyDigestPrefix:   prefix,
			GroupIDs:          k.GroupIDs,
			DefaultPipelineID: k.DefaultPipelineID,
			AllowedPipelines:  k.AllowedPipelines,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"default_pipeline_id": cfg.DefaultPipelineID,
		"tenants":             tenants,
		"user_groups":         groups,
		"api_keys":            keys,
	})
}

func (h *Handler) handleKeyRevoke(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	var req struct {
		KeyID string `json:"key_id"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req); err != nil || req.KeyID == "" {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "key_id is required")
		return
	}

	h.mu.Lock()
	cfgCopy := h.activeCfg
	keysCopy := append([]kernel.APIKeyConfig(nil), cfgCopy.APIKeys...)
	foundIdx := -1
	for i := range keysCopy {
		if keysCopy[i].ID == req.KeyID {
			foundIdx = i
			break
		}
	}
	if foundIdx < 0 {
		h.mu.Unlock()
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "api key not found")
		return
	}
	if id.Role != core.RolePlatformAdmin && keysCopy[foundIdx].TenantID != id.TenantID {
		h.mu.Unlock()
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "cannot revoke API key of another tenant")
		return
	}
	keysCopy[foundIdx].Revoked = true
	cfgCopy.APIKeys = keysCopy
	cfgCopy.Version = nextConfigVersion(cfgCopy.Version, "rev")
	h.mu.Unlock()

	if err := h.snapshots.Reload(r.Context(), cfgCopy, 2*time.Second); err != nil {
		writeJSONError(w, http.StatusInternalServerError, string(core.CodeInternalError), err.Error())
		return
	}

	h.mu.Lock()
	h.activeCfg = cfgCopy
	h.history = append(h.history, ConfigVersion{
		Version:     cfgCopy.Version,
		PublishedAt: time.Now().UTC(),
		PublishedBy: id.SubjectID,
		Config:      cfgCopy,
	})
	// Immediately invalidate any web sessions belonging to the revoked API key.
	for sid, sess := range h.sessions {
		if sess.Identity.APIKeyID == req.KeyID {
			delete(h.sessions, sid)
		}
	}
	h.mu.Unlock()

	if h.engine != nil {
		h.engine.CancelByAPIKey(req.KeyID, "api key revoked")
	}
	h.syncDesiredState(r.Context(), cfgCopy, id.SubjectID)

	writeJSON(w, http.StatusOK, map[string]any{
		"revoked":          true,
		"key_id":           req.KeyID,
		"snapshot_version": cfgCopy.Version,
	})
}

func (h *Handler) handleTenantUpsert(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if id.Role != core.RolePlatformAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "platform_admin role required")
		return
	}
	var req kernel.TenantConfig
	if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "invalid tenant JSON payload")
		return
	}
	req.ID = strings.TrimSpace(req.ID)
	req.DefaultPipelineID = strings.TrimSpace(req.DefaultPipelineID)
	if req.ID == "" || strings.ContainsAny(req.ID, " \t\n\r") {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "valid tenant id without whitespace is required")
		return
	}
	if req.DefaultPipelineID == "" {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "default_pipeline_id is required")
		return
	}

	h.mu.Lock()
	cfgCopy := h.activeCfg
	tenantsCopy := append([]kernel.TenantConfig(nil), cfgCopy.Tenants...)
	updated := false
	for i := range tenantsCopy {
		if tenantsCopy[i].ID == req.ID {
			tenantsCopy[i] = req
			updated = true
			break
		}
	}
	if !updated {
		tenantsCopy = append(tenantsCopy, req)
	}
	cfgCopy.Tenants = tenantsCopy
	cfgCopy.Version = nextConfigVersion(cfgCopy.Version, "ten")
	h.mu.Unlock()

	if err := h.snapshots.Reload(r.Context(), cfgCopy, 2*time.Second); err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
		return
	}

	h.mu.Lock()
	h.activeCfg = cfgCopy
	h.history = append(h.history, ConfigVersion{
		Version:     cfgCopy.Version,
		PublishedAt: time.Now().UTC(),
		PublishedBy: id.SubjectID,
		Config:      cfgCopy,
	})
	h.mu.Unlock()

	h.syncDesiredState(r.Context(), cfgCopy, id.SubjectID)

	writeJSON(w, http.StatusOK, map[string]any{
		"upserted":         true,
		"updated":          updated,
		"tenant":           req,
		"snapshot_version": cfgCopy.Version,
	})
}

func (h *Handler) handleKeyCreate(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	var req struct {
		ID                string    `json:"id"`
		TenantID          string    `json:"tenant_id"`
		SubjectID         string    `json:"subject_id"`
		Role              core.Role `json:"role"`
		GroupIDs          []string  `json:"group_ids"`
		DefaultPipelineID string    `json:"default_pipeline_id"`
		AllowedPipelines  []string  `json:"allowed_pipelines"`
		AllowedModels     []string  `json:"allowed_models"`
		AllowedChannels   []string  `json:"allowed_channels"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 32*1024)).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "invalid api key JSON payload")
		return
	}
	req.ID = strings.TrimSpace(req.ID)
	req.TenantID = strings.TrimSpace(req.TenantID)
	req.SubjectID = strings.TrimSpace(req.SubjectID)
	req.DefaultPipelineID = strings.TrimSpace(req.DefaultPipelineID)
	if req.Role == "" {
		req.Role = core.RoleCaller
	}
	if req.TenantID == "" && id.Role != core.RolePlatformAdmin {
		req.TenantID = id.TenantID
	}
	if req.TenantID == "" || req.SubjectID == "" {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "tenant_id and subject_id are required")
		return
	}
	switch req.Role {
	case core.RoleCaller, core.RoleTenantAdmin, core.RolePlatformAdmin:
	default:
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "role must be caller, tenant_admin, or platform_admin")
		return
	}
	if id.Role != core.RolePlatformAdmin {
		if req.TenantID != id.TenantID {
			writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "cannot create API key for another tenant")
			return
		}
		if req.Role == core.RolePlatformAdmin {
			writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "tenant_admin cannot create platform_admin API key")
			return
		}
	}

	rawSuffix, err := randomHexToken(20)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, string(core.CodeInternalError), "failed to generate key material")
		return
	}
	rawKey := "gw-sk-" + rawSuffix
	if req.ID == "" {
		req.ID = "key-" + rawSuffix[:8]
	}

	h.mu.Lock()
	cfgCopy := h.activeCfg
	tenantExists := false
	for _, t := range cfgCopy.Tenants {
		if t.ID == req.TenantID {
			tenantExists = true
			break
		}
	}
	if !tenantExists {
		h.mu.Unlock()
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), fmt.Sprintf("tenant %q not found", req.TenantID))
		return
	}
	for _, k := range cfgCopy.APIKeys {
		if k.ID == req.ID {
			h.mu.Unlock()
			writeJSONError(w, http.StatusConflict, "KEY_EXISTS", fmt.Sprintf("api key id %q already exists", req.ID))
			return
		}
	}
	newKey := kernel.APIKeyConfig{
		ID:                req.ID,
		TenantID:          req.TenantID,
		SubjectID:         req.SubjectID,
		Role:              req.Role,
		KeySHA256:         kernel.HashAPIKey(rawKey),
		Revoked:           false,
		GroupIDs:          req.GroupIDs,
		DefaultPipelineID: req.DefaultPipelineID,
		AllowedPipelines:  req.AllowedPipelines,
		AllowedModels:     req.AllowedModels,
		AllowedChannels:   req.AllowedChannels,
	}
	keysCopy := append([]kernel.APIKeyConfig(nil), cfgCopy.APIKeys...)
	keysCopy = append(keysCopy, newKey)
	cfgCopy.APIKeys = keysCopy
	cfgCopy.Version = nextConfigVersion(cfgCopy.Version, "key")
	h.mu.Unlock()

	if err := h.snapshots.Reload(r.Context(), cfgCopy, 2*time.Second); err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
		return
	}

	h.mu.Lock()
	h.activeCfg = cfgCopy
	h.history = append(h.history, ConfigVersion{
		Version:     cfgCopy.Version,
		PublishedAt: time.Now().UTC(),
		PublishedBy: id.SubjectID,
		Config:      cfgCopy,
	})
	h.mu.Unlock()

	h.syncDesiredState(r.Context(), cfgCopy, id.SubjectID)

	writeJSON(w, http.StatusCreated, map[string]any{
		"created":          true,
		"key_id":           newKey.ID,
		"tenant_id":        newKey.TenantID,
		"subject_id":       newKey.SubjectID,
		"role":             newKey.Role,
		"api_key":          rawKey,
		"snapshot_version": cfgCopy.Version,
	})
}

func (h *Handler) handleKeyUpdate(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	var req struct {
		KeyID             string   `json:"key_id"`
		GroupIDs          []string `json:"group_ids"`
		DefaultPipelineID *string  `json:"default_pipeline_id"`
		AllowedPipelines  []string `json:"allowed_pipelines"`
		UpdateGroups      bool     `json:"update_groups"`
		UpdatePipelines   bool     `json:"update_pipelines"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 32*1024)).Decode(&req); err != nil || strings.TrimSpace(req.KeyID) == "" {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "key_id is required")
		return
	}

	h.mu.Lock()
	cfgCopy := h.activeCfg
	keysCopy := make([]kernel.APIKeyConfig, len(cfgCopy.APIKeys))
	copy(keysCopy, cfgCopy.APIKeys)
	idx := -1
	for i := range keysCopy {
		if keysCopy[i].ID == req.KeyID {
			idx = i
			break
		}
	}
	if idx < 0 {
		h.mu.Unlock()
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", fmt.Sprintf("api key %q not found", req.KeyID))
		return
	}
	if id.Role != core.RolePlatformAdmin && keysCopy[idx].TenantID != id.TenantID {
		h.mu.Unlock()
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "cannot update api key from another tenant")
		return
	}
	if keysCopy[idx].Revoked {
		h.mu.Unlock()
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "cannot modify a revoked api key")
		return
	}
	if req.UpdateGroups || req.GroupIDs != nil {
		keysCopy[idx].GroupIDs = append([]string(nil), req.GroupIDs...)
	}
	if req.DefaultPipelineID != nil {
		keysCopy[idx].DefaultPipelineID = strings.TrimSpace(*req.DefaultPipelineID)
	}
	if req.UpdatePipelines || req.AllowedPipelines != nil {
		keysCopy[idx].AllowedPipelines = append([]string(nil), req.AllowedPipelines...)
	}
	cfgCopy.APIKeys = keysCopy
	cfgCopy.Version = nextConfigVersion(cfgCopy.Version, "key")
	h.mu.Unlock()

	if err := h.snapshots.Reload(r.Context(), cfgCopy, 2*time.Second); err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
		return
	}

	h.mu.Lock()
	h.activeCfg = cfgCopy
	h.history = append(h.history, ConfigVersion{
		Version:     cfgCopy.Version,
		PublishedAt: time.Now().UTC(),
		PublishedBy: id.SubjectID,
		Config:      cfgCopy,
	})
	h.mu.Unlock()

	h.syncDesiredState(r.Context(), cfgCopy, id.SubjectID)
	if h.audit != nil {
		h.audit.Record(r.Context(), core.AuditEvent{
			Timestamp: time.Now().UTC(), TenantID: id.TenantID, APIKeyID: id.APIKeyID,
			EventType: "key_update", Outcome: "ok", Metadata: map[string]string{"key_id": req.KeyID},
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"updated":          true,
		"key_id":           req.KeyID,
		"snapshot_version": cfgCopy.Version,
	})
}

func (h *Handler) handleGroupUpsert(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	var req struct {
		ID                string   `json:"id"`
		Name              string   `json:"name"`
		TenantID          string   `json:"tenant_id"`
		Description       string   `json:"description"`
		DefaultPipelineID string   `json:"default_pipeline_id"`
		AllowedPipelines  []string `json:"allowed_pipelines"`
		AllowedModels     []string `json:"allowed_models"`
		AllowedChannels   []string `json:"allowed_channels"`
		MemberKeyIDs      []string `json:"member_key_ids"`
		SyncMembers       bool     `json:"sync_members"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "invalid user group JSON payload")
		return
	}
	req.ID = strings.TrimSpace(req.ID)
	req.Name = strings.TrimSpace(req.Name)
	req.TenantID = strings.TrimSpace(req.TenantID)
	req.DefaultPipelineID = strings.TrimSpace(req.DefaultPipelineID)
	if req.ID == "" || strings.ContainsAny(req.ID, " \t\n\r") {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "valid group id without whitespace is required")
		return
	}
	if id.Role != core.RolePlatformAdmin {
		if req.TenantID == "" {
			req.TenantID = id.TenantID
		} else if req.TenantID != id.TenantID {
			writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "tenant_admin cannot create group for another tenant")
			return
		}
	}

	grp := kernel.UserGroupConfig{
		ID:                req.ID,
		Name:              req.Name,
		TenantID:          req.TenantID,
		Description:       req.Description,
		DefaultPipelineID: req.DefaultPipelineID,
		AllowedPipelines:  req.AllowedPipelines,
		AllowedModels:     req.AllowedModels,
		AllowedChannels:   req.AllowedChannels,
	}

	h.mu.Lock()
	cfgCopy := h.activeCfg
	groupsCopy := append([]kernel.UserGroupConfig(nil), cfgCopy.UserGroups...)
	updated := false
	for i := range groupsCopy {
		if groupsCopy[i].ID == grp.ID {
			if id.Role != core.RolePlatformAdmin && groupsCopy[i].TenantID != id.TenantID {
				h.mu.Unlock()
				writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "cannot overwrite user group of another tenant")
				return
			}
			groupsCopy[i] = grp
			updated = true
			break
		}
	}
	if !updated {
		groupsCopy = append(groupsCopy, grp)
	}
	cfgCopy.UserGroups = groupsCopy

	if req.SyncMembers || req.MemberKeyIDs != nil {
		memberSet := make(map[string]bool, len(req.MemberKeyIDs))
		for _, kid := range req.MemberKeyIDs {
			memberSet[kid] = true
		}
		keysCopy := make([]kernel.APIKeyConfig, len(cfgCopy.APIKeys))
		copy(keysCopy, cfgCopy.APIKeys)
		for i := range keysCopy {
			if id.Role != core.RolePlatformAdmin && keysCopy[i].TenantID != id.TenantID {
				continue
			}
			keysCopy[i].GroupIDs = removeStringItem(keysCopy[i].GroupIDs, grp.ID)
			if memberSet[keysCopy[i].ID] {
				keysCopy[i].GroupIDs = append(keysCopy[i].GroupIDs, grp.ID)
			}
		}
		cfgCopy.APIKeys = keysCopy
	}
	cfgCopy.Version = nextConfigVersion(cfgCopy.Version, "grp")
	h.mu.Unlock()

	if err := h.snapshots.Reload(r.Context(), cfgCopy, 2*time.Second); err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
		return
	}

	h.mu.Lock()
	h.activeCfg = cfgCopy
	h.history = append(h.history, ConfigVersion{
		Version:     cfgCopy.Version,
		PublishedAt: time.Now().UTC(),
		PublishedBy: id.SubjectID,
		Config:      cfgCopy,
	})
	h.mu.Unlock()

	h.syncDesiredState(r.Context(), cfgCopy, id.SubjectID)
	if h.audit != nil {
		h.audit.Record(r.Context(), core.AuditEvent{
			Timestamp: time.Now().UTC(), TenantID: id.TenantID, APIKeyID: id.APIKeyID,
			EventType: "group_upsert", Outcome: "ok", Metadata: map[string]string{"group_id": grp.ID},
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"upserted":         true,
		"updated":          updated,
		"group":            grp,
		"snapshot_version": cfgCopy.Version,
	})
}

func (h *Handler) handleGroupDelete(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	var req struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req); err != nil || strings.TrimSpace(req.ID) == "" {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "id is required")
		return
	}
	req.ID = strings.TrimSpace(req.ID)

	h.mu.Lock()
	cfgCopy := h.activeCfg
	foundIdx := -1
	for i, g := range cfgCopy.UserGroups {
		if g.ID == req.ID {
			foundIdx = i
			break
		}
	}
	if foundIdx < 0 {
		h.mu.Unlock()
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", fmt.Sprintf("group %q not found", req.ID))
		return
	}
	if id.Role != core.RolePlatformAdmin && cfgCopy.UserGroups[foundIdx].TenantID != id.TenantID {
		h.mu.Unlock()
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "cannot delete group outside your tenant")
		return
	}
	groupsCopy := make([]kernel.UserGroupConfig, 0, len(cfgCopy.UserGroups)-1)
	groupsCopy = append(groupsCopy, cfgCopy.UserGroups[:foundIdx]...)
	groupsCopy = append(groupsCopy, cfgCopy.UserGroups[foundIdx+1:]...)
	cfgCopy.UserGroups = groupsCopy

	keysCopy := make([]kernel.APIKeyConfig, len(cfgCopy.APIKeys))
	copy(keysCopy, cfgCopy.APIKeys)
	for i := range keysCopy {
		keysCopy[i].GroupIDs = removeStringItem(keysCopy[i].GroupIDs, req.ID)
	}
	cfgCopy.APIKeys = keysCopy
	cfgCopy.Version = nextConfigVersion(cfgCopy.Version, "grp")
	h.mu.Unlock()

	if err := h.snapshots.Reload(r.Context(), cfgCopy, 2*time.Second); err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
		return
	}

	h.mu.Lock()
	h.activeCfg = cfgCopy
	h.history = append(h.history, ConfigVersion{
		Version:     cfgCopy.Version,
		PublishedAt: time.Now().UTC(),
		PublishedBy: id.SubjectID,
		Config:      cfgCopy,
	})
	h.mu.Unlock()

	h.syncDesiredState(r.Context(), cfgCopy, id.SubjectID)
	if h.audit != nil {
		h.audit.Record(r.Context(), core.AuditEvent{
			Timestamp: time.Now().UTC(), TenantID: id.TenantID, APIKeyID: id.APIKeyID,
			EventType: "group_delete", Outcome: "ok", Metadata: map[string]string{"group_id": req.ID},
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"deleted":          true,
		"group_id":         req.ID,
		"snapshot_version": cfgCopy.Version,
	})
}

func removeStringItem(list []string, target string) []string {
	var out []string
	for _, s := range list {
		if s != target {
			out = append(out, s)
		}
	}
	return out
}

func (h *Handler) handleUsageAttempts(w http.ResponseWriter, r *http.Request, id core.Identity, statusFilter string) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if h.ledger == nil {
		writeJSON(w, http.StatusOK, map[string]any{"attempts": []any{}})
		return
	}
	tenantFilter := id.TenantID
	if id.Role == core.RolePlatformAdmin {
		if q := strings.TrimSpace(r.URL.Query().Get("tenant_id")); q != "" {
			tenantFilter = q
		} else {
			tenantFilter = ""
		}
	} else if q := strings.TrimSpace(r.URL.Query().Get("tenant_id")); q != "" && q != id.TenantID {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "cannot query another tenant usage")
		return
	}
	recs, err := h.ledger.ListRecords(r.Context(), tenantFilter, statusFilter)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, string(core.CodeInternalError), err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"attempts": recs,
	})
}

func (h *Handler) handleAudit(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if h.audit == nil {
		writeJSON(w, http.StatusOK, map[string]any{"events": []any{}})
		return
	}
	all := h.audit.SnapshotEvents()
	out := make([]core.AuditEvent, 0, len(all))
	for _, ev := range all {
		if id.Role != core.RolePlatformAdmin && ev.TenantID != id.TenantID {
			continue
		}
		out = append(out, ev)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"events": out,
	})
}

func (h *Handler) handleCluster(w http.ResponseWriter, r *http.Request, id core.Identity, snap *kernel.Snapshot) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	h.mu.Lock()
	verCount := len(h.history)
	h.mu.Unlock()
	workerCount := 0
	if h.sup != nil {
		workerCount = len(h.sup.Statuses())
	}
	var compileStats any
	if h.snapshots != nil {
		compileStats = h.snapshots.Stats()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"mode":             h.mode,
		"snapshot_version": snap.Version,
		"policy_version":   snap.PolicyVersion,
		"compiled_at":      snap.CompiledAt,
		"uptime_seconds":   int(time.Since(h.startedAt).Seconds()),
		"pipeline_count":   len(snap.Pipelines),
		"version_count":    verCount,
		"worker_count":     workerCount,
		"compile_stats":    compileStats,
		"role":             id.Role,
	})
}

func (h *Handler) handleCredentialsList(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if h.creds == nil {
		writeJSON(w, http.StatusOK, map[string]any{"credentials": []any{}})
		return
	}
	tenantFilter := id.TenantID
	if id.Role == core.RolePlatformAdmin {
		tenantFilter = ""
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"credentials": h.creds.ListMetadata(tenantFilter),
	})
}

func (h *Handler) handleCredentialUpsert(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if h.creds == nil {
		writeJSONError(w, http.StatusServiceUnavailable, string(core.CodeServiceUnavailable), "credential store not configured")
		return
	}
	var req struct {
		Ref      string `json:"ref"`
		TenantID string `json:"tenant_id"`
		Secret   string `json:"secret"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 32*1024)).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "invalid credential JSON payload")
		return
	}
	req.Ref = strings.TrimSpace(req.Ref)
	req.TenantID = strings.TrimSpace(req.TenantID)
	if req.TenantID == "" && id.Role != core.RolePlatformAdmin {
		req.TenantID = id.TenantID
	}
	if req.Ref == "" || strings.ContainsAny(req.Ref, " \t\n\r") {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "valid credential ref without whitespace is required")
		return
	}
	if req.TenantID == "" || strings.TrimSpace(req.Secret) == "" {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "tenant_id and secret are required")
		return
	}
	if id.Role != core.RolePlatformAdmin && req.TenantID != id.TenantID {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "cannot manage credentials for another tenant")
		return
	}
	if owner, exists := h.creds.OwnerTenant(req.Ref); exists && id.Role != core.RolePlatformAdmin && owner != id.TenantID {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "cannot overwrite credential owned by another tenant")
		return
	}

	tenantExists := req.TenantID == "*" && id.Role == core.RolePlatformAdmin
	if !tenantExists {
		h.mu.Lock()
		for _, t := range h.activeCfg.Tenants {
			if t.ID == req.TenantID {
				tenantExists = true
				break
			}
		}
		h.mu.Unlock()
	}
	if !tenantExists {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), fmt.Sprintf("tenant %q not found", req.TenantID))
		return
	}

	if err := h.creds.SetForTenant(req.TenantID, req.Ref, req.Secret); err != nil {
		writeJSONError(w, http.StatusInternalServerError, string(core.CodeInternalError), err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"saved":     true,
		"ref":       req.Ref,
		"tenant_id": req.TenantID,
	})
}

func (h *Handler) handleCredentialDelete(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if h.creds == nil {
		writeJSONError(w, http.StatusServiceUnavailable, string(core.CodeServiceUnavailable), "credential store not configured")
		return
	}
	var req struct {
		Ref string `json:"ref"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "invalid JSON payload")
		return
	}
	req.Ref = strings.TrimSpace(req.Ref)
	if req.Ref == "" {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "ref is required")
		return
	}
	if err := h.creds.DeleteForTenant(id.TenantID, req.Ref, id.Role == core.RolePlatformAdmin); err != nil {
		if gwe, ok := err.(*core.GatewayError); ok {
			status := http.StatusBadRequest
			if gwe.Code == core.CodePolicyViolation {
				status = http.StatusForbidden
			} else if gwe.Code == core.CodeAuthFailed {
				status = http.StatusNotFound
			}
			writeJSONError(w, status, string(gwe.Code), gwe.Message)
			return
		}
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"deleted": true,
		"ref":     req.Ref,
	})
}

func (h *Handler) syncDesiredState(ctx context.Context, cfg kernel.GatewayConfig, actor string) {
	if h.replicaStore == nil {
		return
	}
	b, err := json.Marshal(cfg)
	if err != nil {
		return
	}
	_, _ = h.replicaStore.PublishDesiredRevision(ctx, cfg.Version, string(b), actor)
}

func (h *Handler) handlePackagesList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if h.bundles == nil {
		writeJSON(w, http.StatusOK, map[string]any{"packages": []any{}})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"packages": h.bundles.List(),
	})
}

func (h *Handler) handlePackagesUpload(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if id.Role != core.RolePlatformAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "only platform_admin may upload component packages")
		return
	}
	if h.bundles == nil {
		writeJSONError(w, http.StatusServiceUnavailable, string(core.CodeServiceUnavailable), "bundle store not configured")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, bundle.MaxZipUploadBytes+(1<<20))
	var zipBytes []byte
	ct := r.Header.Get("Content-Type")
	if strings.HasPrefix(ct, "multipart/form-data") {
		if err := r.ParseMultipartForm(bundle.MaxZipUploadBytes); err != nil {
			writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "invalid multipart upload: "+err.Error())
			return
		}
		f, _, err := r.FormFile("file")
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "multipart field 'file' is required")
			return
		}
		defer f.Close()
		zipBytes, err = io.ReadAll(io.LimitReader(f, bundle.MaxZipUploadBytes+1))
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "read uploaded zip failed: "+err.Error())
			return
		}
	} else {
		var err error
		zipBytes, err = io.ReadAll(io.LimitReader(r.Body, bundle.MaxZipUploadBytes+1))
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "read zip body failed: "+err.Error())
			return
		}
	}
	rec, err := h.bundles.UploadZIP(zipBytes, id.SubjectID)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
		return
	}
	if h.audit != nil {
		h.audit.Record(r.Context(), core.AuditEvent{
			Timestamp: time.Now().UTC(), TenantID: id.TenantID, APIKeyID: id.APIKeyID,
			EventType: "package_upload", Outcome: "ok", Metadata: map[string]string{"package": rec.ID + "@" + rec.Version, "digest": rec.PackageDigest},
		})
	}
	writeJSON(w, http.StatusCreated, map[string]any{"uploaded": true, "package": rec})
}

func (h *Handler) handlePackagesApprove(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if id.Role != core.RolePlatformAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "only platform_admin may approve component packages")
		return
	}
	if h.bundles == nil {
		writeJSONError(w, http.StatusServiceUnavailable, string(core.CodeServiceUnavailable), "bundle store not configured")
		return
	}
	var req struct {
		ID      string `json:"id"`
		Version string `json:"version"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req); err != nil || req.ID == "" || req.Version == "" {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "id and version are required")
		return
	}
	rec, err := h.bundles.Approve(req.ID, req.Version, id.SubjectID)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
		return
	}
	if h.audit != nil {
		h.audit.Record(r.Context(), core.AuditEvent{
			Timestamp: time.Now().UTC(), TenantID: id.TenantID, APIKeyID: id.APIKeyID,
			EventType: "package_approve", Outcome: "ok", Metadata: map[string]string{"package": rec.ID + "@" + rec.Version},
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"approved": true, "package": rec})
}

func (h *Handler) handlePackagesInstall(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if id.Role != core.RolePlatformAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "only platform_admin may install component packages")
		return
	}
	if h.bundles == nil {
		writeJSONError(w, http.StatusServiceUnavailable, string(core.CodeServiceUnavailable), "bundle store not configured")
		return
	}
	var req struct {
		ID      string `json:"id"`
		Version string `json:"version"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req); err != nil || req.ID == "" || req.Version == "" {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "id and version are required")
		return
	}
	rec, err := h.bundles.Install(r.Context(), req.ID, req.Version, id.SubjectID)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"installed": true, "package": rec})
}

func (h *Handler) handlePackagesDefaultConfig(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if id.Role != core.RolePlatformAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "only platform_admin may set package default config")
		return
	}
	if h.bundles == nil {
		writeJSONError(w, http.StatusServiceUnavailable, string(core.CodeServiceUnavailable), "bundle store not configured")
		return
	}
	var req struct {
		ID      string         `json:"id"`
		Version string         `json:"version"`
		Config  map[string]any `json:"config"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 256*1024)).Decode(&req); err != nil || req.ID == "" || req.Version == "" {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "id and version are required")
		return
	}
	rec, err := h.bundles.SetDefaultConfig(req.ID, req.Version, req.Config)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
		return
	}
	if h.audit != nil {
		h.audit.Record(r.Context(), core.AuditEvent{
			Timestamp: time.Now().UTC(), TenantID: id.TenantID, APIKeyID: id.APIKeyID,
			EventType: "package_default_config", Outcome: "ok", Metadata: map[string]string{"package": rec.ID + "@" + rec.Version},
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"updated": true, "package": rec})
}

func (h *Handler) handlePackagesUninstall(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if id.Role != core.RolePlatformAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "only platform_admin may uninstall component packages")
		return
	}
	if h.bundles == nil {
		writeJSONError(w, http.StatusServiceUnavailable, string(core.CodeServiceUnavailable), "bundle store not configured")
		return
	}
	var req struct {
		ID      string `json:"id"`
		Version string `json:"version"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req); err != nil || req.ID == "" || req.Version == "" {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "id and version are required")
		return
	}
	err := h.bundles.Uninstall(req.ID, req.Version, h.snapshots.HasPackageReference)
	if err != nil {
		writeJSONError(w, http.StatusConflict, "PACKAGE_IN_USE", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"uninstalled": true, "id": req.ID, "version": req.Version})
}

func (h *Handler) handleWorkersList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if h.sup == nil {
		writeJSON(w, http.StatusOK, map[string]any{"workers": []any{}})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workers": h.sup.Statuses()})
}

func (h *Handler) handleResourcesList(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if h.resources == nil {
		writeJSON(w, http.StatusOK, map[string]any{"resources": []any{}})
		return
	}
	tf := id.TenantID
	if id.Role == core.RolePlatformAdmin {
		tf = strings.TrimSpace(r.URL.Query().Get("tenant_id"))
	}
	typeFilter := strings.TrimSpace(r.URL.Query().Get("type"))
	writeJSON(w, http.StatusOK, map[string]any{"resources": h.resources.List(tf, typeFilter)})
}

func (h *Handler) handleResourcesUpsert(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if h.resources == nil {
		writeJSONError(w, http.StatusServiceUnavailable, string(core.CodeServiceUnavailable), "resource registry not configured")
		return
	}
	var req resources.ApprovedResource
	if err := json.NewDecoder(io.LimitReader(r.Body, 32*1024)).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "invalid resource JSON payload")
		return
	}
	if id.Role != core.RolePlatformAdmin {
		if req.TenantID == "" {
			req.TenantID = id.TenantID
		}
		if req.TenantID != id.TenantID {
			writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "tenant_admin can only manage own-tenant resources")
			return
		}
		if req.AllowPrivate {
			writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "only platform_admin may enable allow_private on external resources")
			return
		}
		if req.Approved {
			writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "only platform_admin may approve external resources")
			return
		}
		if ref := strings.TrimSpace(req.CredentialRef); ref != "" && h.creds != nil {
			owner, exists := h.creds.OwnerTenant(ref)
			if !exists || (owner != id.TenantID && owner != "*") {
				writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "credential_ref not found or owned by another tenant")
				return
			}
		}
	}
	if err := h.resources.UpsertScoped(req, id.TenantID, id.Role == core.RolePlatformAdmin); err != nil {
		if errors.Is(err, resources.ErrResourceForbidden) {
			writeJSONError(w, http.StatusForbidden, "FORBIDDEN", err.Error())
			return
		}
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
		return
	}
	saved, _ := h.resources.Get(req.ID)
	writeJSON(w, http.StatusOK, map[string]any{"saved": true, "resource": saved})
}

func (h *Handler) handleResourcesDelete(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if h.resources == nil {
		writeJSONError(w, http.StatusServiceUnavailable, string(core.CodeServiceUnavailable), "resource registry not configured")
		return
	}
	var req struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req); err != nil || strings.TrimSpace(req.ID) == "" {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "resource id is required")
		return
	}
	if err := h.resources.Delete(id.TenantID, strings.TrimSpace(req.ID), id.Role == core.RolePlatformAdmin); err != nil {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "id": req.ID})
}

func (h *Handler) handleReplicasList(w http.ResponseWriter, r *http.Request, snap *kernel.Snapshot) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if h.replicaStore != nil {
		if list, err := h.replicaStore.ListReplicaStatuses(r.Context()); err == nil {
			desired, _, _ := h.replicaStore.GetDesiredRevision(r.Context())
			writeJSON(w, http.StatusOK, map[string]any{"desired": desired, "replicas": list})
			return
		}
	}
	repID := h.replicaID
	if repID == "" {
		repID = "local-standalone"
	}
	workerCount := 0
	if h.sup != nil {
		workerCount = len(h.sup.Statuses())
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"desired": map[string]any{"version": snap.Version},
		"replicas": []replica.ReplicaStatus{{
			ReplicaID: repID, DesiredVersion: snap.Version, ActiveVersion: snap.Version,
			Ready: true, WorkerCount: workerCount, UpdatedAt: time.Now().UTC(),
		}},
	})
}

func decodeBoundedConfig(r io.Reader) (kernel.GatewayConfig, error) {
	raw, err := io.ReadAll(io.LimitReader(r, 2<<20))
	if err != nil {
		return kernel.GatewayConfig{}, err
	}
	return config.ParseGatewayConfig(raw)
}

func isStateChangingMethod(m string) bool {
	switch m {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	}
	return false
}

func randomHexToken(numBytes int) (string, error) {
	b := make([]byte, numBytes)
	if _, err := io.ReadFull(rand.Reader, b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func nextConfigVersion(current, tag string) string {
	base := strings.Split(current, "+")[0]
	for _, marker := range []string{"-rev-", "-ten-", "-key-"} {
		if idx := strings.Index(base, marker); idx > 0 {
			base = base[:idx]
		}
	}
	if base == "" {
		base = "cfg"
	}
	return fmt.Sprintf("%s-%s-%d", base, tag, time.Now().UnixMilli())
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeJSONError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]any{
			"code":    code,
			"message": core.RedactSecrets(msg),
		},
	})
}
