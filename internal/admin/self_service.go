package admin

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
)

const maxSelfActiveKeys = 10

type selfModelInfo struct {
	LogicalModel    string  `json:"logical_model"`
	Provider        string  `json:"provider"`
	Strategy        string  `json:"strategy"`
	CostPer1KTokens float64 `json:"cost_per_1k_tokens"`
}

type selfUsageSummary struct {
	TotalAttempts     int   `json:"total_attempts"`
	SettledAttempts   int   `json:"settled_attempts"`
	FailedAttempts    int   `json:"failed_attempts"`
	PromptTokens      int64 `json:"prompt_tokens"`
	CompletionTokens  int64 `json:"completion_tokens"`
	CachedTokens      int64 `json:"cached_tokens"`
	TotalTokens       int64 `json:"total_tokens"`
	ActiveKeys        int   `json:"active_keys,omitempty"`
	RevokedKeys       int   `json:"revoked_keys,omitempty"`
}

type selfModelUsage struct {
	Model            string `json:"model"`
	Attempts         int    `json:"attempts"`
	PromptTokens     int64  `json:"prompt_tokens"`
	CompletionTokens int64  `json:"completion_tokens"`
	CachedTokens     int64  `json:"cached_tokens"`
	TotalTokens      int64  `json:"total_tokens"`
}

type selfAttemptView struct {
	AttemptID        string    `json:"attempt_id"`
	RequestID        string    `json:"request_id"`
	APIKeyID         string    `json:"api_key_id"`
	LogicalModel     string    `json:"logical_model"`
	Provider         string    `json:"provider"`
	Status           string    `json:"status"`
	Outcome          string    `json:"outcome,omitempty"`
	ErrorCode        string    `json:"error_code,omitempty"`
	PromptTokens     int64     `json:"prompt_tokens"`
	CompletionTokens int64     `json:"completion_tokens"`
	CachedTokens     int64     `json:"cached_tokens"`
	TotalTokens      int64     `json:"total_tokens"`
	CreatedAt        time.Time `json:"created_at"`
}

func (h *Handler) ownedKeysLocked(id core.Identity) ([]kernel.APIKeyConfig, map[string]bool) {
	var owned []kernel.APIKeyConfig
	set := make(map[string]bool)
	for _, k := range h.activeCfg.APIKeys {
		if k.TenantID == id.TenantID && k.SubjectID == id.SubjectID {
			owned = append(owned, k)
			set[k.ID] = true
		}
	}
	return owned, set
}

func (h *Handler) collectAuthorizedSelfModels(id core.Identity, snap *kernel.Snapshot) []selfModelInfo {
	if snap == nil {
		return nil
	}
	byModel := make(map[string]selfModelInfo)
	addCandidate := func(logicalModel, provider, strategy string, cost float64) {
		lm := strings.TrimSpace(logicalModel)
		if lm == "" {
			return
		}
		if id.Role != core.RolePlatformAdmin && !id.AllowsModel(lm) {
			return
		}
		if _, exists := byModel[lm]; !exists {
			if strategy == "" {
				strategy = "catalog"
			}
			byModel[lm] = selfModelInfo{
				LogicalModel:    lm,
				Provider:        provider,
				Strategy:        strategy,
				CostPer1KTokens: cost,
			}
		}
	}

	for _, cat := range snap.ModelCatalog {
		if id.Role != core.RolePlatformAdmin && (!id.AllowsModel(cat.Model) && !id.AllowsModel(cat.LogicalModel)) {
			continue
		}
		if id.Role != core.RolePlatformAdmin && !id.AllowsChannel(cat.Channel) {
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
		lm := cat.LogicalModel
		if lm == "" {
			lm = cat.Model
		}
		addCandidate(lm, cat.Provider, "catalog", cat.CostPer1KTokens)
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
				if id.Role != core.RolePlatformAdmin && (!id.AllowsModel(m) || !id.AllowsChannel(c)) {
					continue
				}
				addCandidate(m, p, "basic", 0)
			}
			if comp.Type == "router_catalog" {
				strat, _ := comp.Config["strategy"].(string)
				if strat == "" {
					strat = "catalog"
				}
				rawRoutes, _ := comp.Config["routes"].(map[string]any)
				for lm, listRaw := range rawRoutes {
					b, _ := json.Marshal(listRaw)
					var cands []map[string]any
					_ = json.Unmarshal(b, &cands)
					for _, cand := range cands {
						m, _ := cand["model"].(string)
						c, _ := cand["channel"].(string)
						p, _ := cand["provider"].(string)
						cost, _ := cand["cost_per_1k_tokens"].(float64)
						if id.Role != core.RolePlatformAdmin && ((!id.AllowsModel(lm) && !id.AllowsModel(m)) || !id.AllowsChannel(c)) {
							continue
						}
						targetName := lm
						if targetName == "" {
							targetName = m
						}
						addCandidate(targetName, p, strat, cost)
					}
				}
			}
		}
	}

	out := make([]selfModelInfo, 0, len(byModel))
	for _, item := range byModel {
		out = append(out, item)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].LogicalModel < out[j].LogicalModel })
	return out
}

func (h *Handler) handleSelfProfile(w http.ResponseWriter, r *http.Request, id core.Identity, snap *kernel.Snapshot) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}

	h.mu.Lock()
	owned, ownedSet := h.ownedKeysLocked(id)
	groupSet := make(map[string]bool, len(id.GroupIDs))
	for _, gid := range id.GroupIDs {
		groupSet[gid] = true
	}
	type selfGroupView struct {
		ID                string `json:"id"`
		Name              string `json:"name"`
		Description       string `json:"description,omitempty"`
		DefaultPipelineID string `json:"default_pipeline_id,omitempty"`
	}
	var groups []selfGroupView
	for _, g := range h.activeCfg.UserGroups {
		if g.TenantID == id.TenantID && groupSet[g.ID] {
			groups = append(groups, selfGroupView{
				ID:                g.ID,
				Name:              g.Name,
				Description:       g.Description,
				DefaultPipelineID: g.DefaultPipelineID,
			})
		}
	}
	h.mu.Unlock()

	var summary selfUsageSummary
	for _, k := range owned {
		if k.Revoked {
			summary.RevokedKeys++
		} else {
			summary.ActiveKeys++
		}
	}

	if h.ledger != nil {
		if recs, err := h.ledger.ListRecords(r.Context(), id.TenantID, ""); err == nil {
			for _, rec := range recs {
				if !ownedSet[rec.Intent.APIKeyID] {
					continue
				}
				summary.TotalAttempts++
				if rec.Settlement != nil {
					if rec.Settlement.Outcome == core.AttemptSuccess {
						summary.SettledAttempts++
					} else if rec.Settlement.Outcome == core.AttemptFailed || rec.Settlement.ErrorCode != "" {
						summary.FailedAttempts++
					}
					summary.PromptTokens += int64(rec.Settlement.Usage.PromptTokens)
					summary.CompletionTokens += int64(rec.Settlement.Usage.CompletionTokens)
					summary.CachedTokens += int64(rec.Settlement.Usage.CachedTokens)
					tot := rec.Settlement.Usage.TotalTokens
					if tot == 0 {
						tot = rec.Settlement.Usage.PromptTokens + rec.Settlement.Usage.CompletionTokens
					}
					summary.TotalTokens += int64(tot)
				}
			}
		}
	}

	var quotaView map[string]any
	if snap != nil {
		targetPipe := id.DefaultPipelineID
		if targetPipe == "" {
			if tc, ok := snap.Tenants[id.TenantID]; ok {
				targetPipe = tc.DefaultPipelineID
			}
		}
		if targetPipe == "" {
			targetPipe = snap.DefaultPipelineID
		}
		for _, ch := range snap.DescribeChains() {
			if ch.PipelineID != targetPipe {
				continue
			}
			for _, comp := range ch.Components {
				if comp.Type == "quota_guard" || comp.Type == "model_ratelimit" {
					quotaView = map[string]any{
						"rpm_limit":              comp.Config["rpm_limit"],
						"tpm_limit":              comp.Config["tpm_limit"],
						"concurrency_limit":      comp.Config["concurrency_limit"],
						"daily_budget_micro_usd": comp.Config["daily_budget_micro_usd"],
					}
					break
				}
			}
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"identity": map[string]any{
			"api_key_id":          id.APIKeyID,
			"subject_id":          id.SubjectID,
			"tenant_id":           id.TenantID,
			"role":                id.Role,
			"group_ids":           id.GroupIDs,
			"default_pipeline_id": id.DefaultPipelineID,
			"allowed_pipelines":   id.AllowedPipelines,
			"allowed_models":      id.AllowedModels,
			"allowed_channels":    id.AllowedChannels,
		},
		"tenant_quota": quotaView,
		"groups":       groups,
		"models":       h.collectAuthorizedSelfModels(id, snap),
		"summary":      summary,
	})
}

func (h *Handler) handleSelfKeys(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	h.mu.Lock()
	owned, _ := h.ownedKeysLocked(id)
	maxKeys := h.maxSelfKeys
	if maxKeys <= 0 {
		maxKeys = maxSelfActiveKeys
	}
	h.mu.Unlock()

	type selfKeyView struct {
		ID                string    `json:"id"`
		TenantID          string    `json:"tenant_id"`
		SubjectID         string    `json:"subject_id"`
		Role              core.Role `json:"role"`
		Revoked           bool      `json:"revoked"`
		GroupIDs          []string  `json:"group_ids,omitempty"`
		DefaultPipelineID string    `json:"default_pipeline_id,omitempty"`
		AllowedPipelines  []string  `json:"allowed_pipelines,omitempty"`
		AllowedModels     []string  `json:"allowed_models,omitempty"`
		IsCurrent         bool      `json:"is_current"`
	}
	out := make([]selfKeyView, 0, len(owned))
	for _, k := range owned {
		out = append(out, selfKeyView{
			ID:                k.ID,
			TenantID:          k.TenantID,
			SubjectID:         k.SubjectID,
			Role:              k.Role,
			Revoked:           k.Revoked,
			GroupIDs:          append([]string(nil), k.GroupIDs...),
			DefaultPipelineID: k.DefaultPipelineID,
			AllowedPipelines:  append([]string(nil), k.AllowedPipelines...),
			AllowedModels:     append([]string(nil), k.AllowedModels...),
			IsCurrent:         k.ID == id.APIKeyID,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	writeJSON(w, http.StatusOK, map[string]any{
		"api_keys":        out,
		"max_active_keys": maxKeys,
	})
}

func (h *Handler) handleSelfKeyCreate(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	var req struct {
		ID string `json:"id"`
	}
	if r.Body != nil {
		if err := json.NewDecoder(io.LimitReader(r.Body, 8*1024)).Decode(&req); err != nil && err != io.EOF {
			writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "invalid JSON payload")
			return
		}
	}
	req.ID = strings.TrimSpace(req.ID)
	if strings.ContainsAny(req.ID, " \t\n\r") {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "key id must not contain whitespace")
		return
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
	owned, _ := h.ownedKeysLocked(id)
	activeCount := 0
	for _, k := range owned {
		if !k.Revoked {
			activeCount++
		}
	}
	maxKeys := h.maxSelfKeys
	if maxKeys <= 0 {
		maxKeys = maxSelfActiveKeys
	}
	if activeCount >= maxKeys {
		h.mu.Unlock()
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), fmt.Sprintf("active self-service API key limit (%d) reached; please revoke unused keys first", maxKeys))
		return
	}
	for _, k := range cfgCopy.APIKeys {
		if k.ID == req.ID {
			h.mu.Unlock()
			writeJSONError(w, http.StatusConflict, "KEY_EXISTS", fmt.Sprintf("api key id %q already exists", req.ID))
			return
		}
	}

	// Strictly inherit scope from the caller's authenticating API key (never widen privileges or escalate role).
	var baseKey *kernel.APIKeyConfig
	for i := range cfgCopy.APIKeys {
		if cfgCopy.APIKeys[i].ID == id.APIKeyID {
			cp := cfgCopy.APIKeys[i]
			baseKey = &cp
			break
		}
	}
	newKey := kernel.APIKeyConfig{
		ID:                req.ID,
		TenantID:          id.TenantID,
		SubjectID:         id.SubjectID,
		Role:              core.RoleCaller,
		KeySHA256:         kernel.HashAPIKey(rawKey),
		Revoked:           false,
		GroupIDs:          append([]string(nil), id.GroupIDs...),
		DefaultPipelineID: id.DefaultPipelineID,
		AllowedPipelines:  append([]string(nil), id.AllowedPipelines...),
		AllowedModels:     append([]string(nil), id.AllowedModels...),
		AllowedChannels:   append([]string(nil), id.AllowedChannels...),
	}
	if baseKey != nil {
		newKey.GroupIDs = append([]string(nil), baseKey.GroupIDs...)
		newKey.DefaultPipelineID = baseKey.DefaultPipelineID
		newKey.AllowedPipelines = append([]string(nil), baseKey.AllowedPipelines...)
		newKey.AllowedModels = append([]string(nil), baseKey.AllowedModels...)
		newKey.AllowedChannels = append([]string(nil), baseKey.AllowedChannels...)
	}

	keysCopy := append([]kernel.APIKeyConfig(nil), cfgCopy.APIKeys...)
	keysCopy = append(keysCopy, newKey)
	cfgCopy.APIKeys = keysCopy
	cfgCopy.Version = nextConfigVersion(cfgCopy.Version, "skey")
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
			Timestamp: time.Now().UTC(),
			TenantID:  id.TenantID,
			APIKeyID:  id.APIKeyID,
			EventType: "self_key_create",
			Outcome:   "ok",
			Metadata:  map[string]string{"new_key_id": newKey.ID},
		})
	}

	writeJSON(w, http.StatusCreated, map[string]any{
		"created":    true,
		"key_id":     newKey.ID,
		"api_key":    rawKey,
		"tenant_id":  newKey.TenantID,
		"subject_id": newKey.SubjectID,
		"role":       newKey.Role,
	})
}

func (h *Handler) handleSelfKeyRevoke(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	var req struct {
		KeyID string `json:"key_id"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 8*1024)).Decode(&req); err != nil || strings.TrimSpace(req.KeyID) == "" {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "key_id is required")
		return
	}
	req.KeyID = strings.TrimSpace(req.KeyID)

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
	if keysCopy[foundIdx].TenantID != id.TenantID || keysCopy[foundIdx].SubjectID != id.SubjectID {
		h.mu.Unlock()
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "cannot revoke api key belonging to another subject")
		return
	}
	keysCopy[foundIdx].Revoked = true
	cfgCopy.APIKeys = keysCopy
	cfgCopy.Version = nextConfigVersion(cfgCopy.Version, "srev")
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
	for sid, sess := range h.sessions {
		if sess.Identity.APIKeyID == req.KeyID {
			delete(h.sessions, sid)
		}
	}
	h.mu.Unlock()

	if h.engine != nil {
		h.engine.CancelByAPIKey(req.KeyID, "api key revoked by owner")
	}
	h.syncDesiredState(r.Context(), cfgCopy, id.SubjectID)
	if h.audit != nil {
		h.audit.Record(r.Context(), core.AuditEvent{
			Timestamp: time.Now().UTC(),
			TenantID:  id.TenantID,
			APIKeyID:  id.APIKeyID,
			EventType: "self_key_revoke",
			Outcome:   "ok",
			Metadata:  map[string]string{"revoked_key_id": req.KeyID},
		})
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"revoked":      true,
		"key_id":       req.KeyID,
		"self_revoked": req.KeyID == id.APIKeyID,
	})
}

func (h *Handler) handleSelfUsage(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	modelFilter := strings.TrimSpace(r.URL.Query().Get("model"))

	h.mu.Lock()
	_, ownedSet := h.ownedKeysLocked(id)
	h.mu.Unlock()

	var summary selfUsageSummary
	byModelMap := make(map[string]*selfModelUsage)
	var attempts []selfAttemptView

	if h.ledger != nil {
		if recs, err := h.ledger.ListRecords(r.Context(), id.TenantID, ""); err == nil {
			for _, rec := range recs {
				if !ownedSet[rec.Intent.APIKeyID] {
					continue
				}
				modelName := rec.Intent.LogicalModel
				if modelName == "" {
					modelName = rec.Intent.Model
				}
				if modelFilter != "" && modelName != modelFilter {
					continue
				}
				view := selfAttemptView{
					AttemptID:    rec.Intent.AttemptID,
					RequestID:    rec.Intent.RequestID,
					APIKeyID:     rec.Intent.APIKeyID,
					LogicalModel: modelName,
					Provider:     rec.Intent.Provider,
					Status:       string(rec.Status),
					CreatedAt:    rec.Intent.CreatedAt,
				}
				summary.TotalAttempts++
				if rec.Settlement != nil {
					view.Outcome = string(rec.Settlement.Outcome)
					view.ErrorCode = string(rec.Settlement.ErrorCode)
					view.PromptTokens = int64(rec.Settlement.Usage.PromptTokens)
					view.CompletionTokens = int64(rec.Settlement.Usage.CompletionTokens)
					view.CachedTokens = int64(rec.Settlement.Usage.CachedTokens)
					tot := int64(rec.Settlement.Usage.TotalTokens)
					if tot == 0 {
						tot = view.PromptTokens + view.CompletionTokens
					}
					view.TotalTokens = tot
					if rec.Settlement.Outcome == core.AttemptSuccess {
						summary.SettledAttempts++
					} else if rec.Settlement.Outcome == core.AttemptFailed || rec.Settlement.ErrorCode != "" {
						summary.FailedAttempts++
					}
					summary.PromptTokens += view.PromptTokens
					summary.CompletionTokens += view.CompletionTokens
					summary.CachedTokens += view.CachedTokens
					summary.TotalTokens += view.TotalTokens
				}
				mu, ok := byModelMap[modelName]
				if !ok {
					mu = &selfModelUsage{Model: modelName}
					byModelMap[modelName] = mu
				}
				mu.Attempts++
				mu.PromptTokens += view.PromptTokens
				mu.CompletionTokens += view.CompletionTokens
				mu.CachedTokens += view.CachedTokens
				mu.TotalTokens += view.TotalTokens

				attempts = append(attempts, view)
			}
		}
	}

	sort.Slice(attempts, func(i, j int) bool {
		return attempts[i].CreatedAt.After(attempts[j].CreatedAt)
	})
	if len(attempts) > 100 {
		attempts = attempts[:100]
	}

	byModel := make([]selfModelUsage, 0, len(byModelMap))
	for _, m := range byModelMap {
		byModel = append(byModel, *m)
	}
	sort.Slice(byModel, func(i, j int) bool { return byModel[i].Model < byModel[j].Model })

	writeJSON(w, http.StatusOK, map[string]any{
		"summary":  summary,
		"by_model": byModel,
		"attempts": attempts,
	})
}
