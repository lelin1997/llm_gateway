package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	sdk "llm-gateway/pkg/componentsdk"
)

var componentVersion = "1.0.0"

type echoGuardComp struct {
	instanceID   string
	detector     string
	mode         string
	threshold    float64
	blockedTags  []string
	rules        map[string]any
	tagHeader    string
	sleepMS      int
}

func (e *echoGuardComp) Register(r sdk.Registrar) {
	r.OnRequestHeadersWith(func(ctx *sdk.HookContext) sdk.Action {
		hdrs := ctx.RequestHeaders()
		if hdrs.Get("x-test-illegal-patch") == "1" {
			// Intentionally attempt both a legal header and an immutable Authorization header to test zero partial patch.
			ctx.SetRequestHeader("x-legal-before-illegal", "should-not-apply")
			ctx.SetRequestHeader("Authorization", "Bearer hijacked")
			return sdk.Continue()
		}
		if hdrs.Get("x-test-slow-ms") != "" {
			time.Sleep(time.Duration(maxInt(e.sleepMS, 250)) * time.Millisecond)
		}
		ctx.SetRequestHeader(e.tagHeader, "echo-guard@"+componentVersion)
		ctx.SetRequestState("seen_h01", true)
		ctx.IncMetric("echo_guard_h01_total", map[string]string{"version": componentVersion}, 1)
		return sdk.Continue()
	}, sdk.WithFields(sdk.FieldRequestHeaders))

	r.OnRequestReadyWith(func(ctx *sdk.HookContext) sdk.Action {
		if e.sleepMS > 0 {
			select {
			case <-time.After(time.Duration(e.sleepMS) * time.Millisecond):
			case <-ctx.Context().Done():
				return sdk.Cancel("worker hook canceled during sleep")
			}
		}
		req := ctx.LogicalRequest()
		if req != nil {
			for _, m := range req.Messages {
				txt := fmt.Sprintf("%v", m.Content)
				for _, tag := range e.blockedTags {
					if tag != "" && strings.Contains(txt, tag) {
						ctx.RecordAudit("echo_guard_block", "blocked", map[string]string{"tag": tag, "version": componentVersion})
						return sdk.Reject("POLICY_VIOLATION", "blocked by echo_guard tag: "+tag, false)
					}
				}
			}
		}
		if e.detector != "" && e.detector != "none" && req != nil && len(req.Messages) > 0 {
			payload, _ := json.Marshal(map[string]any{
				"policy_version": componentVersion,
				"content":        fmt.Sprintf("%v", req.Messages[len(req.Messages)-1].Content),
			})
			st, body, err := ctx.CallApprovedDetector(e.detector, payload)
			if err != nil || st < 200 || st >= 300 {
				return sdk.Reject("SERVICE_UNAVAILABLE", "approved detector unavailable", false)
			}
			var dec struct {
				Action string `json:"action"`
				Reason string `json:"reason"`
			}
			if jerr := json.Unmarshal(body, &dec); jerr != nil || dec.Action == "block" {
				reason := dec.Reason
				if reason == "" {
					reason = "blocked by approved detector"
				}
				return sdk.Reject("POLICY_VIOLATION", reason, false)
			}
		}
		return sdk.Continue()
	}, sdk.WithFields(sdk.FieldLogicalRequestBody))

	r.OnResponseDataWith(func(ctx *sdk.HookContext, ev sdk.StreamEvent) ([]sdk.StreamEvent, sdk.Action) {
		ev.Content = strings.ReplaceAll(ev.Content, "\r", "")
		return []sdk.StreamEvent{ev}, sdk.Continue()
	}, sdk.WithFields(sdk.FieldResponseEventMeta))

	r.OnResponseEndWith(func(ctx *sdk.HookContext) ([]sdk.StreamEvent, sdk.Action) {
		return nil, sdk.Continue()
	})

	r.OnRequestCompleteWith(func(ctx *sdk.HookContext) sdk.Action {
		ctx.IncMetric("echo_guard_completed_total", map[string]string{"instance": e.instanceID, "version": componentVersion}, 1)
		return sdk.Continue()
	})
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func main() {
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"detector": map[string]any{
				"type":            "string",
				"title":           "受信外部检测器",
				"x-resource-type": "detector",
				"default":         "none",
			},
			"api_secret_ref": map[string]any{
				"type":         "string",
				"title":        "可选加密凭证引用",
				"x-secret-ref": true,
			},
			"mode": map[string]any{
				"type":    "string",
				"title":   "校验模式",
				"enum":    []string{"audit", "strict"},
				"default": "strict",
			},
			"threshold": map[string]any{
				"type":    "number",
				"title":   "风险阈值",
				"minimum": 0.0,
				"maximum": 1.0,
				"default": 0.8,
			},
			"tag_header": map[string]any{
				"type":    "string",
				"title":   "标记请求头",
				"default": "X-Echo-Guard",
			},
			"blocked_tags": map[string]any{
				"type":    "array",
				"title":   "拦截关键词列表",
				"items":   map[string]any{"type": "string"},
				"default": []string{"ECHO_BLOCK"},
			},
			"rules": map[string]any{
				"type":  "object",
				"title": "高级规则配置",
				"properties": map[string]any{
					"strict_mode": map[string]any{"type": "boolean", "title": "严格匹配", "default": true},
				},
				"default": map[string]any{"strict_mode": true},
			},
			"sleep_ms": map[string]any{
				"type":    "integer",
				"title":   "模拟处理延时 (ms)",
				"minimum": 0,
				"maximum": 10000,
				"default": 0,
			},
		},
		"additionalProperties": false,
	}

	sdk.Serve(sdk.ComponentSpec{
		ID:          "echo_guard",
		Version:     componentVersion,
		Description: "Independent Worker component demonstrating multi-hook IPC, JSON Schema forms, detector RPC, and v1/v2 upgrades",
		Schema:      schema,
		Services:    []string{"approved_detector_call", "inc_metric", "record_audit"},
		Factory: func(instanceID string, cfg map[string]any) (sdk.Component, error) {
			det, _ := cfg["detector"].(string)
			mode, _ := cfg["mode"].(string)
			tagHdr, _ := cfg["tag_header"].(string)
			if tagHdr == "" {
				tagHdr = "X-Echo-Guard"
			}
			th := 0.8
			if v, ok := cfg["threshold"].(float64); ok {
				th = v
			}
			sleepMS := 0
			switch v := cfg["sleep_ms"].(type) {
			case int:
				sleepMS = v
			case float64:
				sleepMS = int(v)
			}
			var tags []string
			switch arr := cfg["blocked_tags"].(type) {
			case []any:
				for _, it := range arr {
					if s, ok := it.(string); ok {
						tags = append(tags, s)
					}
				}
			case []string:
				tags = arr
			}
			rules, _ := cfg["rules"].(map[string]any)
			return &echoGuardComp{
				instanceID:  instanceID,
				detector:    det,
				mode:        mode,
				threshold:   th,
				blockedTags: tags,
				rules:       rules,
				tagHeader:   tagHdr,
				sleepMS:     sleepMS,
			}, nil
		},
	})
}
