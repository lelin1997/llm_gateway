package main

import (
	"encoding/json"
	"fmt"
	"strings"

	sdk "llm-gateway/pkg/componentsdk"
)

type secretGuardWorker struct {
	instanceID    string
	detector      string
	policyVersion string
	threshold     float64
	failClosed    bool
}

type guardCache struct {
	LogicalRev    int64
	NativeRev     int64
	PolicyVersion string
	Allowed       bool
}

func (s *secretGuardWorker) Register(r sdk.Registrar) {
	r.OnRequestReadyWith(func(ctx *sdk.HookContext) sdk.Action {
		req := ctx.LogicalRequest()
		if req == nil {
			return sdk.Continue()
		}
		var sb strings.Builder
		for _, m := range req.Messages {
			sb.WriteString(m.Role)
			sb.WriteString(": ")
			sb.WriteString(fmt.Sprintf("%v\n", m.Content))
		}
		if act := s.inspect(ctx, sb.String()); act.Kind != sdk.ActionContinue {
			return act
		}
		lRev, nRev := ctx.ContentRevisions()
		ctx.SetRequestState("sg_cache", guardCache{
			LogicalRev: lRev, NativeRev: nRev, PolicyVersion: s.policyVersion, Allowed: true,
		})
		return sdk.Continue()
	}, sdk.WithFields(sdk.FieldLogicalRequestBody))

	r.OnUpstreamRequestReadyWith(func(ctx *sdk.HookContext) sdk.Action {
		lRev, nRev := ctx.ContentRevisions()
		if v, ok := ctx.GetRequestState("sg_cache"); ok {
			if gc, ok2 := v.(guardCache); ok2 && gc.Allowed && gc.LogicalRev == lRev && gc.NativeRev == nRev && gc.PolicyVersion == s.policyVersion {
				ctx.IncMetric("secret_guard_worker_reused_total", map[string]string{"instance": s.instanceID}, 1)
				return sdk.Continue()
			}
		}
		nr, ok := ctx.NativeRequest()
		if !ok || nr == nil {
			return sdk.Reject("SERVICE_UNAVAILABLE", "native request unavailable for secret_guard_worker", false)
		}
		if act := s.inspect(ctx, string(nr.Body)); act.Kind != sdk.ActionContinue {
			return act
		}
		ctx.SetRequestState("sg_cache", guardCache{
			LogicalRev: lRev, NativeRev: nRev, PolicyVersion: s.policyVersion, Allowed: true,
		})
		return sdk.Continue()
	}, sdk.WithFields(sdk.FieldNativeRequestBody))
}

func (s *secretGuardWorker) inspect(ctx *sdk.HookContext, content string) sdk.Action {
	payload, _ := json.Marshal(map[string]any{
		"policy_version": s.policyVersion,
		"threshold":      s.threshold,
		"content":        content,
	})
	status, body, err := ctx.CallApprovedDetector(s.detector, payload)
	ctx.IncMetric("secret_guard_worker_calls_total", map[string]string{"instance": s.instanceID}, 1)
	if err != nil || status < 200 || status >= 300 {
		if s.failClosed {
			return sdk.Reject("SERVICE_UNAVAILABLE", "approved secret_guard detector unavailable (fail closed)", false)
		}
		return sdk.Continue()
	}
	var resp struct {
		Action string `json:"action"`
		Reason string `json:"reason"`
	}
	if jerr := json.Unmarshal(body, &resp); jerr != nil || (resp.Action != "allow" && resp.Action != "block") {
		if s.failClosed {
			return sdk.Reject("SERVICE_UNAVAILABLE", "invalid detector response (fail closed)", false)
		}
		return sdk.Continue()
	}
	if resp.Action == "block" {
		msg := "blocked by SecretGuard Worker"
		if resp.Reason != "" {
			msg += ": " + resp.Reason
		}
		return sdk.Reject("POLICY_VIOLATION", msg, false)
	}
	return sdk.Continue()
}

func main() {
	schema := map[string]any{
		"type":     "object",
		"required": []string{"detector", "timeout_ms"},
		"properties": map[string]any{
			"detector": map[string]any{
				"type":            "string",
				"title":           "受信检测服务资源",
				"x-resource-type": "detector",
				"description":     "选择已在资源目录审批通过的外部检测服务或安全模型",
			},
			"timeout_ms": map[string]any{
				"type":    "integer",
				"title":   "检测超时 (ms)",
				"minimum": 50,
				"maximum": 30000,
				"default": 500,
			},
			"threshold": map[string]any{
				"type":    "number",
				"title":   "检测阈值",
				"minimum": 0.0,
				"maximum": 1.0,
				"default": 0.8,
			},
			"policy_version": map[string]any{
				"type":    "string",
				"title":   "策略版本",
				"default": "v1",
			},
			"fail_closed": map[string]any{
				"type":    "boolean",
				"title":   "故障时拒绝放行 (Fail-Closed)",
				"default": true,
			},
		},
		"additionalProperties": false,
	}

	sdk.Serve(sdk.ComponentSpec{
		ID:          "secret_guard_worker",
		Version:     "1.0.0",
		Description: "Independent Worker SecretGuard consuming approved detector resources with H02->H11 revision check",
		Schema:      schema,
		Services:    []string{"approved_detector_call", "inc_metric", "record_audit"},
		Factory: func(instanceID string, cfg map[string]any) (sdk.Component, error) {
			det, _ := cfg["detector"].(string)
			pv, _ := cfg["policy_version"].(string)
			if pv == "" {
				pv = "v1"
			}
			th := 0.8
			if v, ok := cfg["threshold"].(float64); ok {
				th = v
			}
			fc := true
			if b, ok := cfg["fail_closed"].(bool); ok {
				fc = b
			}
			return &secretGuardWorker{
				instanceID:    instanceID,
				detector:      det,
				policyVersion: pv,
				threshold:     th,
				failClosed:    fc,
			}, nil
		},
	})
}
