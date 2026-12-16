package admin

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"llm-gateway/internal/core"
	"llm-gateway/internal/kernel"
)

// ConfigVersion stores an immutable configuration snapshot version for audit and rollback.
type ConfigVersion struct {
	Version     string               `json:"version"`
	PublishedAt time.Time            `json:"published_at"`
	PublishedBy string               `json:"published_by"`
	Config      kernel.GatewayConfig `json:"config"`
}

// Handler implements the authenticated, RBAC-enforced, rate-limited Control Plane / Management API.
type Handler struct {
	snapshots *kernel.SnapshotManager
	registry  *kernel.Registry
	deps      kernel.ComponentDeps
	metrics   *core.InMemoryMetrics
	audit     *core.InMemoryAudit
	ledger    core.AttemptLedger

	mu         sync.Mutex
	history    []ConfigVersion
	activeCfg  kernel.GatewayConfig
	rateWindow map[string]*rateBucket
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
		activeCfg:  initialCfg,
		rateWindow: make(map[string]*rateBucket),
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

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Security-Policy", "default-src 'none'")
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

	// Prometheus metrics endpoint (requires authenticated admin/tenant_admin or internal scrape key)
	if r.URL.Path == "/metrics" {
		if r.Method != http.MethodGet {
			writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
			return
		}
		snap := h.snapshots.Current()
		id, authErr := kernel.BindIdentity(r.Header, snap)
		if authErr != nil {
			writeJSONError(w, http.StatusUnauthorized, string(authErr.Code), authErr.Message)
			return
		}
		if id.Role != core.RolePlatformAdmin && id.Role != core.RoleTenantAdmin {
			writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "admin role required")
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if h.metrics != nil {
			_, _ = w.Write([]byte(h.metrics.PrometheusText()))
		}
		return
	}

	// All /api/v1/* endpoints require authentication, rate limiting, and RBAC.
	snap := h.snapshots.Current()
	id, authErr := kernel.BindIdentity(r.Header, snap)
	if authErr != nil {
		writeJSONError(w, http.StatusUnauthorized, string(authErr.Code), authErr.Message)
		return
	}
	if !h.allowRate(id.APIKeyID) {
		writeJSONError(w, http.StatusTooManyRequests, string(core.CodeRateLimited), "management API rate limit exceeded")
		return
	}
	if id.Role != core.RolePlatformAdmin && id.Role != core.RoleTenantAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "management API requires admin role")
		return
	}

	switch r.URL.Path {
	case "/api/v1/overview":
		h.handleOverview(w, r, id, snap)
	case "/api/v1/components":
		h.handleComponents(w, r)
	case "/api/v1/pipelines":
		h.handlePipelines(w, r, id, snap)
	case "/api/v1/config/validate":
		h.handleConfigValidate(w, r, id)
	case "/api/v1/config/publish":
		h.handleConfigPublish(w, r, id)
	case "/api/v1/config/rollback":
		h.handleConfigRollback(w, r, id)
	case "/api/v1/config/versions":
		h.handleConfigVersions(w, r, id)
	case "/api/v1/keys/revoke":
		h.handleKeyRevoke(w, r, id)
	case "/api/v1/usage/attempts":
		h.handleUsageAttempts(w, r, id, "")
	case "/api/v1/usage/pending":
		h.handleUsageAttempts(w, r, id, string(core.AttemptStatusPendingReconcile))
	case "/api/v1/audit":
		h.handleAudit(w, r, id)
	default:
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "endpoint not found")
	}
}

func (h *Handler) allowRate(keyID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	b, ok := h.rateWindow[keyID]
	if !ok || now.Sub(b.windowStart) >= time.Minute {
		h.rateWindow[keyID] = &rateBucket{windowStart: now, count: 1}
		return true
	}
	if b.count >= 120 {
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
		"snapshot_version":   snap.Version,
		"policy_version":     snap.PolicyVersion,
		"compiled_at":        snap.CompiledAt,
		"pipeline_count":     len(snap.Pipelines),
		"total_attempts":     totalAttempts,
		"pending_reconcile":  pendingCount,
		"role":               id.Role,
		"tenant_scope":       id.TenantID,
	})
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

	writeJSON(w, http.StatusOK, map[string]any{
		"published": true,
		"version":   cfg.Version,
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
	h.mu.Unlock()

	if target == nil {
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "target config version not found in history")
		return
	}
	if err := h.snapshots.Reload(r.Context(), target.Config, 5*time.Second); err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
		return
	}

	h.mu.Lock()
	h.activeCfg = target.Config
	h.mu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{
		"rolled_back": true,
		"version":     target.Version,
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
	cfgCopy.Version = fmt.Sprintf("%s-rev-%d", cfgCopy.Version, time.Now().Unix())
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
	h.mu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{
		"revoked":          true,
		"key_id":           req.KeyID,
		"snapshot_version": cfgCopy.Version,
	})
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

func decodeBoundedConfig(r io.Reader) (kernel.GatewayConfig, error) {
	var cfg kernel.GatewayConfig
	dec := json.NewDecoder(io.LimitReader(r, 2<<20))
	if err := dec.Decode(&cfg); err != nil {
		return kernel.GatewayConfig{}, err
	}
	return cfg, nil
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
