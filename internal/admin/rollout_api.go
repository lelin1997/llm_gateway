package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/rollout"
)

func (h *Handler) SetRolloutController(ctrl *rollout.Controller) {
	h.rolloutCtrl = ctrl
}

func isManagedRuleConfig(m map[string]any) bool {
	if m == nil {
		return false
	}
	if b, ok := m["managed_by_controller"].(bool); ok && b {
		return true
	}
	if rm, _ := m["rollout_mode"].(string); rm == "progressive" {
		return true
	}
	return false
}

func (h *Handler) syncRolloutsFromPublishedConfig(ctx context.Context, cfg kernel.GatewayConfig, actor string) {
	if h.rolloutCtrl == nil {
		return
	}
	for _, p := range cfg.Pipelines {
		for _, c := range p.Components {
			if c.Enabled != nil && !*c.Enabled {
				continue
			}
			if c.Config == nil {
				continue
			}
			if rawRules, ok := c.Config["rules"].([]any); ok && len(rawRules) > 0 {
				for idx, item := range rawRules {
					rm, ok := item.(map[string]any)
					if !ok || !isManagedRuleConfig(rm) {
						continue
					}
					srcModel, _ := rm["source_model"].(string)
					srcModel = strings.TrimSpace(srcModel)
					ruleID, _ := rm["id"].(string)
					ruleID = strings.TrimSpace(ruleID)
					if ruleID == "" {
						if srcModel != "" && srcModel != "*" {
							ruleID = srcModel
						} else {
							ruleID = fmt.Sprintf("rule-%d", idx+1)
						}
					}
					_, _ = h.rolloutCtrl.SyncFromComponentConfig(ctx, p.ID, c.ID, c.Type, ruleID, srcModel, rm, actor)
				}
				continue
			}
			if isManagedRuleConfig(c.Config) {
				_, _ = h.rolloutCtrl.SyncFromComponentConfig(ctx, p.ID, c.ID, c.Type, "", "", c.Config, actor)
			}
		}
	}
}

// PatchComponentConfig atomically updates one mounted component's Config via SnapshotManager.Reload (0 Worker restarts).
// If patch["_rule_id"] is set and c.Config["rules"] exists, only the matching rule entry is updated.
func (h *Handler) PatchComponentConfig(
	ctx context.Context,
	pipelineID, instanceID, expectedCfgVer string,
	patch map[string]any,
	actor, reason string,
) (string, error) {
	if len(patch) == 0 {
		return "", fmt.Errorf("patch must not be empty")
	}
	h.patchMu.Lock()
	defer h.patchMu.Unlock()

	h.mu.Lock()
	if expectedCfgVer != "" && h.activeCfg.Version != expectedCfgVer {
		curVer := h.activeCfg.Version
		h.mu.Unlock()
		return "", fmt.Errorf("%w: active config version %q != expected %q", rollout.ErrRevisionConflict, curVer, expectedCfgVer)
	}
	raw, err := json.Marshal(h.activeCfg)
	if err != nil {
		h.mu.Unlock()
		return "", err
	}
	baseVer := h.activeCfg.Version
	h.mu.Unlock()

	var nextCfg kernel.GatewayConfig
	if err := json.Unmarshal(raw, &nextCfg); err != nil {
		return "", err
	}

	ruleID, _ := patch["_rule_id"].(string)
	ruleID = strings.TrimSpace(ruleID)
	applyPatch := make(map[string]any, len(patch))
	for k, v := range patch {
		if k == "_rule_id" {
			continue
		}
		applyPatch[k] = v
	}

	found := false
	for pIdx := range nextCfg.Pipelines {
		p := &nextCfg.Pipelines[pIdx]
		if pipelineID != "" && p.ID != pipelineID {
			continue
		}
		for cIdx := range p.Components {
			c := &p.Components[cIdx]
			if c.ID != instanceID {
				continue
			}
			if c.Config == nil {
				c.Config = make(map[string]any)
			}
			patchedRule := false
			if ruleID != "" {
				if rawRules, ok := c.Config["rules"].([]any); ok && len(rawRules) > 0 {
					for idx, item := range rawRules {
						rm, ok := item.(map[string]any)
						if !ok {
							continue
						}
						rID, _ := rm["id"].(string)
						srcM, _ := rm["source_model"].(string)
						fallbackID := fmt.Sprintf("rule-%d", idx+1)
						if strings.TrimSpace(rID) == ruleID || (strings.TrimSpace(rID) == "" && strings.TrimSpace(srcM) == ruleID) || ruleID == fallbackID {
							for k, v := range applyPatch {
								if v == nil {
									delete(rm, k)
								} else {
									rm[k] = v
								}
							}
							rawRules[idx] = rm
							patchedRule = true
							break
						}
					}
					if patchedRule {
						c.Config["rules"] = rawRules
					}
				}
			}
			if !patchedRule {
				for k, v := range applyPatch {
					if v == nil {
						delete(c.Config, k)
					} else {
						c.Config[k] = v
					}
				}
			}
			found = true
			break
		}
		if found {
			break
		}
	}
	if !found {
		return "", fmt.Errorf("component instance %q not found in pipeline %q", instanceID, pipelineID)
	}

	baseRoot := strings.Split(baseVer, "+patch-")[0]
	nextCfg.Version = fmt.Sprintf("%s+patch-%d", baseRoot, time.Now().UTC().UnixNano())
	if err := h.snapshots.Reload(ctx, nextCfg, 5*time.Second); err != nil {
		return "", err
	}

	h.mu.Lock()
	h.activeCfg = nextCfg
	h.history = append(h.history, ConfigVersion{
		Version:     nextCfg.Version,
		PublishedAt: time.Now().UTC(),
		PublishedBy: actor,
		Config:      nextCfg,
	})
	h.mu.Unlock()

	h.syncDesiredState(ctx, nextCfg, actor)
	if h.audit != nil {
		patchB, _ := json.Marshal(patch)
		h.audit.Record(ctx, core.AuditEvent{
			Timestamp:       time.Now().UTC(),
			EventType:       "component_config_patch",
			PipelineID:      pipelineID,
			SnapshotVersion: nextCfg.Version,
			Outcome:         "ok",
			Metadata: map[string]string{
				"actor":       actor,
				"instance_id": instanceID,
				"patch":       string(patchB),
				"reason":      reason,
			},
		})
	}
	return nextCfg.Version, nil
}

func (h *Handler) handleComponentConfigPatch(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "POST required")
		return
	}
	if id.Role != core.RolePlatformAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "platform_admin role required")
		return
	}
	var req struct {
		PipelineID      string         `json:"pipeline_id"`
		InstanceID      string         `json:"instance_id"`
		ExpectedVersion string         `json:"expected_version,omitempty"`
		Patch           map[string]any `json:"patch"`
		Reason          string         `json:"reason,omitempty"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 128*1024)).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "invalid JSON payload")
		return
	}
	if strings.TrimSpace(req.InstanceID) == "" || len(req.Patch) == 0 {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "instance_id and patch are required")
		return
	}
	ver, err := h.PatchComponentConfig(r.Context(), strings.TrimSpace(req.PipelineID), strings.TrimSpace(req.InstanceID), strings.TrimSpace(req.ExpectedVersion), req.Patch, id.SubjectID, req.Reason)
	if err != nil {
		code := http.StatusBadRequest
		if errors.Is(err, rollout.ErrRevisionConflict) {
			code = http.StatusConflict
		}
		writeJSONError(w, code, string(core.CodeInvalidRequest), err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"patched": true, "version": ver})
}

func (h *Handler) handleRollouts(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if id.Role != core.RolePlatformAdmin && id.Role != core.RoleTenantAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "admin role required")
		return
	}
	if h.rolloutCtrl == nil {
		if r.Method == http.MethodGet {
			writeJSON(w, http.StatusOK, map[string]any{"rollouts": []any{}})
			return
		}
		writeJSONError(w, http.StatusServiceUnavailable, string(core.CodeServiceUnavailable), "rollout controller unavailable")
		return
	}
	switch r.Method {
	case http.MethodGet:
		q := r.URL.Query()
		list, err := h.rolloutCtrl.List(r.Context(), strings.TrimSpace(q.Get("pipeline_id")), strings.TrimSpace(q.Get("instance_id")))
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, "INTERNAL_ERROR", err.Error())
			return
		}
		if list == nil {
			list = []rollout.RolloutRecord{}
		}
		writeJSON(w, http.StatusOK, map[string]any{"rollouts": list})
	case http.MethodPost:
		if id.Role != core.RolePlatformAdmin {
			writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "platform_admin required to create rollout")
			return
		}
		var in rollout.CreateRolloutInput
		if err := json.NewDecoder(io.LimitReader(r.Body, 128*1024)).Decode(&in); err != nil {
			writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "invalid rollout JSON")
			return
		}
		rec, err := h.rolloutCtrl.CreateRollout(r.Context(), in, id.SubjectID)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"rollout": rec})
	default:
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "GET or POST required")
	}
}

func (h *Handler) handleRolloutDetail(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "GET required")
		return
	}
	if id.Role != core.RolePlatformAdmin && id.Role != core.RoleTenantAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "admin role required")
		return
	}
	if h.rolloutCtrl == nil {
		writeJSONError(w, http.StatusServiceUnavailable, string(core.CodeServiceUnavailable), "rollout controller unavailable")
		return
	}
	rid := strings.TrimSpace(r.URL.Query().Get("id"))
	if rid == "" {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "id required")
		return
	}
	rec, m, evs, err := h.rolloutCtrl.GetWithMetrics(r.Context(), rid)
	if err != nil {
		code := http.StatusBadRequest
		if errors.Is(err, rollout.ErrNotFound) {
			code = http.StatusNotFound
		}
		writeJSONError(w, code, string(core.CodeInvalidRequest), err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"rollout": rec,
		"metrics": m,
		"events":  evs,
	})
}

func (h *Handler) handleRolloutAction(w http.ResponseWriter, r *http.Request, id core.Identity, action string) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "POST required")
		return
	}
	if id.Role != core.RolePlatformAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "platform_admin required for rollout mutations")
		return
	}
	if h.rolloutCtrl == nil {
		writeJSONError(w, http.StatusServiceUnavailable, string(core.CodeServiceUnavailable), "rollout controller unavailable")
		return
	}
	var req struct {
		ID      string  `json:"id"`
		Percent float64 `json:"percent,omitempty"`
		Full    bool    `json:"full,omitempty"`
		Reason  string  `json:"reason,omitempty"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&req); err != nil || strings.TrimSpace(req.ID) == "" {
		writeJSONError(w, http.StatusBadRequest, string(core.CodeInvalidRequest), "valid JSON with id required")
		return
	}
	var rec rollout.RolloutRecord
	var err error
	switch action {
	case "start":
		rec, err = h.rolloutCtrl.StartRollout(r.Context(), req.ID, id.SubjectID)
	case "pause":
		rec, err = h.rolloutCtrl.PauseRollout(r.Context(), req.ID, id.SubjectID, req.Reason)
	case "resume":
		rec, err = h.rolloutCtrl.ResumeRollout(r.Context(), req.ID, id.SubjectID, req.Reason)
	case "promote":
		rec, err = h.rolloutCtrl.PromoteRollout(r.Context(), req.ID, req.Full, id.SubjectID, req.Reason)
	case "rollback":
		rec, err = h.rolloutCtrl.RollbackRollout(r.Context(), req.ID, id.SubjectID, req.Reason)
	case "weight":
		rec, err = h.rolloutCtrl.SetWeight(r.Context(), req.ID, req.Percent, id.SubjectID, req.Reason)
	default:
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "unknown rollout action")
		return
	}
	if err != nil {
		code := http.StatusBadRequest
		if errors.Is(err, rollout.ErrNotFound) {
			code = http.StatusNotFound
		} else if errors.Is(err, rollout.ErrRevisionConflict) {
			code = http.StatusConflict
		}
		writeJSONError(w, code, string(core.CodeInvalidRequest), err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rollout": rec})
}
