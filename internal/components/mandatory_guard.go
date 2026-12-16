package components

import (
	"encoding/json"
	"fmt"
	"strings"

	"llm-gateway/internal/core"
	"llm-gateway/internal/kernel"
)

const MandatoryGuardType = "mandatory_guard"

// MandatoryGuard enforces platform-wide input/output safety checks that cannot be disabled or bypassed.
type MandatoryGuard struct {
	id            string
	policyVersion string
	blockedWords  []string
	deps          kernel.ComponentDeps
}

func MandatoryGuardDescriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{
		Type:        MandatoryGuardType,
		Version:     "1.0.0",
		Description: "Mandatory safety guard validating request and streaming output content",
		Schema: core.ConfigSchema{
			Fields: []core.FieldSchema{
				{Name: "policy_version", Type: core.FieldString, Default: "v1", Description: "Active security policy version"},
				{Name: "blocked_patterns", Type: core.FieldStringSlice, Default: []string{"BLOCK_ME"}, Description: "Forbidden content patterns"},
			},
		},
		MountedHooks: []core.HookID{
			core.H02OnRequestReady,
			core.H11OnUpstreamRequestReady,
			core.H08OnResponseData,
			core.H09OnResponseEnd,
		},
	}
}

func NewMandatoryGuard(id string, cfg map[string]any, deps kernel.ComponentDeps) (kernel.Component, error) {
	pv, _ := cfg["policy_version"].(string)
	if pv == "" {
		pv = "v1"
	}
	patterns, _ := cfg["blocked_patterns"].([]string)
	return &MandatoryGuard{
		id:            id,
		policyVersion: pv,
		blockedWords:  patterns,
		deps:          deps,
	}, nil
}

func (g *MandatoryGuard) Descriptor() core.ComponentDescriptor {
	return MandatoryGuardDescriptor()
}

func (g *MandatoryGuard) Register(r kernel.Registrar) {
	r.OnRequestReady(g.onRequestReady)
	r.OnUpstreamRequestReady(g.onUpstreamRequestReady)
	r.OnResponseData(g.onResponseData)
	r.OnResponseEnd(g.onResponseEnd)
}

func (g *MandatoryGuard) onRequestReady(rctx *kernel.RequestContext) kernel.Action {
	req := rctx.LogicalRequest()
	if req == nil {
		return kernel.Reject(core.NewError(core.CodeInvalidRequest, core.SourceComponent, "missing logical request", false))
	}
	for _, msg := range req.Messages {
		text := fmt.Sprintf("%v", msg.Content)
		if pat, blocked := g.matchBlocked(text); blocked {
			return kernel.Reject(core.NewError(core.CodePolicyViolation, core.SourceComponent, fmt.Sprintf("request blocked by mandatory guard (%s)", pat), false))
		}
	}
	rctx.ApproveContent(g.policyVersion, req.ContentHash())
	return kernel.Continue()
}

func (g *MandatoryGuard) onUpstreamRequestReady(actx *kernel.AttemptContext) kernel.Action {
	native, err := actx.NativeRequest()
	if err != nil {
		return kernel.Reject(err)
	}
	// Inspect native body text (catches any H11 modification before dispatch!).
	if pat, blocked := g.matchBlocked(string(native.Body)); blocked {
		return kernel.Reject(core.NewError(core.CodePolicyViolation, core.SourceComponent, fmt.Sprintf("native upstream body blocked by mandatory guard (%s)", pat), false))
	}
	// Ensure valid JSON body if modified.
	if len(native.Body) > 0 && !json.Valid(native.Body) {
		return kernel.Reject(core.NewError(core.CodeInvalidRequest, core.SourceComponent, "native body is not valid JSON", false))
	}
	actx.Request().ApproveContent(g.policyVersion, actx.NativeBodyDigest())
	return kernel.Continue()
}

func (g *MandatoryGuard) onResponseData(_ *kernel.StreamContext, ev core.StreamEvent) ([]core.StreamEvent, kernel.Action) {
	if pat, blocked := g.matchBlocked(ev.Content); blocked {
		return nil, kernel.Reject(core.NewError(core.CodePolicyViolation, core.SourceComponent, fmt.Sprintf("response content blocked by mandatory guard (%s)", pat), false))
	}
	return []core.StreamEvent{ev}, kernel.Continue()
}

func (g *MandatoryGuard) onResponseEnd(_ *kernel.StreamContext) ([]core.StreamEvent, kernel.Action) {
	return nil, kernel.Continue()
}

func (g *MandatoryGuard) matchBlocked(text string) (string, bool) {
	lower := strings.ToLower(text)
	for _, pat := range g.blockedWords {
		if pat == "" {
			continue
		}
		if strings.Contains(lower, strings.ToLower(pat)) {
			return pat, true
		}
	}
	return "", false
}
