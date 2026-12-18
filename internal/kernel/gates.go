package kernel

import (
	"crypto/subtle"
	"net/http"
	"strings"

	"github.com/lelin1997/llm_gateway/internal/core"
)

// BindIdentity authenticates the caller from HTTP headers using constant-time SHA-256 comparison.
// On failure, tenant hooks MUST NOT run.
func BindIdentity(headers http.Header, snap *Snapshot) (core.Identity, *core.GatewayError) {
	rawKey := extractAPIKey(headers)
	if rawKey == "" {
		return core.Identity{}, core.NewError(core.CodeAuthFailed, core.SourceKernel, "missing API key", false)
	}
	digest := HashAPIKey(rawKey)

	var matchedKey *APIKeyConfig
	for candidateDigest, kcfg := range snap.KeysBySHA256 {
		if len(candidateDigest) == len(digest) && subtle.ConstantTimeCompare([]byte(candidateDigest), []byte(digest)) == 1 {
			kc := kcfg
			matchedKey = &kc
		}
	}
	if matchedKey == nil {
		return core.Identity{}, core.NewError(core.CodeAuthFailed, core.SourceKernel, "invalid API key", false)
	}
	if matchedKey.Revoked {
		return core.Identity{}, core.NewError(core.CodeAuthFailed, core.SourceKernel, "API key has been revoked", false)
	}

	tenant, ok := snap.Tenants[matchedKey.TenantID]
	if !ok {
		return core.Identity{}, core.NewError(core.CodeAuthFailed, core.SourceKernel, "tenant not found for API key", false)
	}

	// Default pipeline precedence: per-user > per-group > tenant > global default.
	defaultPipe := snap.DefaultPipelineID
	if tenant.DefaultPipelineID != "" {
		defaultPipe = tenant.DefaultPipelineID
	}
	for _, gid := range matchedKey.GroupIDs {
		if grp, ok := snap.UserGroups[gid]; ok && (grp.TenantID == "" || grp.TenantID == tenant.ID) {
			if grp.DefaultPipelineID != "" {
				defaultPipe = grp.DefaultPipelineID
				break
			}
		}
	}
	if matchedKey.DefaultPipelineID != "" {
		defaultPipe = matchedKey.DefaultPipelineID
	}

	// Authorized pipelines: tenant grants + global default route + group grants + user grants.
	allowedPipes := append([]string(nil), tenant.AllowedPipelines...)
	if snap.DefaultPipelineID != "" {
		allowedPipes = appendUniqueString(allowedPipes, snap.DefaultPipelineID)
	}
	for _, gid := range matchedKey.GroupIDs {
		if grp, ok := snap.UserGroups[gid]; ok && (grp.TenantID == "" || grp.TenantID == tenant.ID) {
			for _, pid := range grp.AllowedPipelines {
				allowedPipes = appendUniqueString(allowedPipes, pid)
			}
			if grp.DefaultPipelineID != "" {
				allowedPipes = appendUniqueString(allowedPipes, grp.DefaultPipelineID)
			}
		}
	}
	for _, pid := range matchedKey.AllowedPipelines {
		allowedPipes = appendUniqueString(allowedPipes, pid)
	}
	if matchedKey.DefaultPipelineID != "" {
		allowedPipes = appendUniqueString(allowedPipes, matchedKey.DefaultPipelineID)
	}

	allowedModels := tenant.AllowedModels
	if len(matchedKey.AllowedModels) > 0 {
		allowedModels = intersectStrings(tenant.AllowedModels, matchedKey.AllowedModels)
	}
	allowedChannels := tenant.AllowedChannels
	if len(matchedKey.AllowedChannels) > 0 {
		allowedChannels = intersectStrings(tenant.AllowedChannels, matchedKey.AllowedChannels)
	}

	return core.Identity{
		TenantID:          tenant.ID,
		SubjectID:         matchedKey.SubjectID,
		APIKeyID:          matchedKey.ID,
		Role:              matchedKey.Role,
		GroupIDs:          append([]string(nil), matchedKey.GroupIDs...),
		DefaultPipelineID: defaultPipe,
		AllowedPipelines:  allowedPipes,
		AllowedModels:     allowedModels,
		AllowedChannels:   allowedChannels,
	}, nil
}

func extractAPIKey(headers http.Header) string {
	auth := strings.TrimSpace(headers.Get("Authorization"))
	if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		return strings.TrimSpace(auth[7:])
	}
	if xk := strings.TrimSpace(headers.Get("X-Api-Key")); xk != "" {
		return xk
	}
	return ""
}

func intersectStrings(a, b []string) []string {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	// Support wildcard "*" in either set.
	hasWildA := slicesContains(a, "*")
	hasWildB := slicesContains(b, "*")
	if hasWildA {
		return append([]string(nil), b...)
	}
	if hasWildB {
		return append([]string(nil), a...)
	}
	setB := make(map[string]bool, len(b))
	for _, x := range b {
		setB[x] = true
	}
	var out []string
	for _, x := range a {
		if setB[x] {
			out = append(out, x)
		}
	}
	return out
}

func slicesContains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

func appendUniqueString(list []string, v string) []string {
	if v == "" || slicesContains(list, v) {
		return list
	}
	return append(list, v)
}

// SelectPipeline deterministically selects and authorizes a Pipeline before H01 runs.
// Clients cannot arbitrarily pick pipelines via X-Gateway-Pipeline; explicit overrides conflict -> 409.
func SelectPipeline(id core.Identity, headers http.Header, snap *Snapshot) (*CompiledPipeline, *core.GatewayError) {
	if clientPipe := strings.TrimSpace(headers.Get("X-Gateway-Pipeline")); clientPipe != "" {
		return nil, core.NewError(core.CodePipelineUnauthorized, core.SourceKernel, "clients cannot arbitrarily specify pipeline", false)
	}

	entrypoint := strings.TrimSpace(headers.Get("X-Gateway-Entrypoint"))
	trustedModel := strings.TrimSpace(headers.Get("X-Gateway-Model"))

	var explicitEntryPipe, explicitModelPipe string
	if entrypoint != "" {
		explicitEntryPipe = snap.EntrypointMappings[entrypoint]
	}
	if trustedModel != "" {
		explicitModelPipe = snap.ModelMappings[trustedModel]
	}

	if explicitEntryPipe != "" && explicitModelPipe != "" && explicitEntryPipe != explicitModelPipe {
		return nil, core.NewError(core.CodePipelineConflict, core.SourceKernel, "conflicting explicit pipeline mappings for entrypoint and model", false)
	}

	selectedID := id.DefaultPipelineID
	if explicitEntryPipe != "" {
		selectedID = explicitEntryPipe
	}
	if explicitModelPipe != "" {
		selectedID = explicitModelPipe
	}

	if selectedID == "" {
		return nil, core.NewError(core.CodePipelineNotFound, core.SourceKernel, "no pipeline configured for identity", false)
	}
	if !id.AllowsPipeline(selectedID) {
		return nil, core.NewError(core.CodePipelineUnauthorized, core.SourceKernel, "identity is not authorized for selected pipeline", false)
	}

	compiled, ok := snap.Pipelines[selectedID]
	if !ok {
		return nil, core.NewError(core.CodePipelineNotFound, core.SourceKernel, "selected pipeline not found in active snapshot", false)
	}
	return compiled, nil
}

// VerifyMandatoryShortCircuitGate ensures RespondLocal in H02/H03 never bypasses mandatory security checks.
func VerifyMandatoryShortCircuitGate(rctx *RequestContext, snap *Snapshot) *core.GatewayError {
	if len(snap.MandatoryComponents) == 0 {
		return nil
	}
	if !rctx.IsContentApproved(snap.PolicyVersion, "") {
		return core.NewError(core.CodePolicyViolation, core.SourceKernel, "short-circuit response blocked: mandatory content approval missing or stale", false).WithRequestID(rctx.RequestID())
	}
	return nil
}

// VerifyPreDispatchGate runs immediately after H11 and before Sealing/Dispatch.
// Fails closed if target is missing/unauthorized, quota/auth stamps are stale, or H11 mutated content without re-approval.
func VerifyPreDispatchGate(actx *AttemptContext, snap *Snapshot) *core.GatewayError {
	rctx := actx.Request()
	target, ok := actx.Target()
	if !ok || target.Model == "" || target.Channel == "" || target.EndpointURL == "" {
		return core.NewError(core.CodeTargetMissing, core.SourceKernel, "upstream target missing before dispatch", false).WithRequestID(rctx.RequestID())
	}
	id := rctx.Identity()
	if !id.AllowsModel(target.Model) {
		return core.NewError(core.CodeModelUnauthorized, core.SourceKernel, "identity is not authorized for target model", false).WithRequestID(rctx.RequestID())
	}
	if !id.AllowsChannel(target.Channel) {
		return core.NewError(core.CodeModelUnauthorized, core.SourceKernel, "identity is not authorized for target channel", false).WithRequestID(rctx.RequestID())
	}
	if !actx.IsTargetApproved() {
		return core.NewError(core.CodePolicyViolation, core.SourceKernel, "target authorization or quota reservation missing or invalidated by target change", false).WithRequestID(rctx.RequestID())
	}
	if len(snap.MandatoryComponents) > 0 && !rctx.IsContentApproved(snap.PolicyVersion, "") {
		return core.NewError(core.CodePolicyViolation, core.SourceKernel, "mandatory content verification missing or invalidated after modification", false).WithRequestID(rctx.RequestID())
	}
	return nil
}
