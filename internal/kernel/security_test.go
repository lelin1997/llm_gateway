package kernel_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/transport"
)

func TestHookPermissionMatrixAndPostCommitMutation(t *testing.T) {
	cases := []struct {
		hook      core.HookID
		act       kernel.Action
		committed bool
		wantErr   core.ErrorCode
	}{
		{core.H01OnRequestHeaders, kernel.RespondLocal(&core.LogicalResponse{}), false, core.CodeIllegalAction},
		{core.H01OnRequestHeaders, kernel.SuggestRetry("no"), false, core.CodeIllegalAction},
		{core.H02OnRequestReady, kernel.SuggestRetry("no"), false, core.CodeIllegalAction},
		{core.H03BeforeUpstreamAttempt, kernel.SuggestRetry("no"), false, core.CodeIllegalAction},
		{core.H11OnUpstreamRequestReady, kernel.RespondLocal(&core.LogicalResponse{}), false, core.CodeIllegalAction},
		{core.H11OnUpstreamRequestReady, kernel.SuggestRetry("no"), false, core.CodeIllegalAction},
		{core.H04OnUpstreamHeaders, kernel.SuggestRetry("no"), false, core.CodeIllegalAction},
		{core.H05OnUpstreamData, kernel.Reject(nil), false, core.CodeIllegalAction},
		{core.H06OnUpstreamAttemptEnd, kernel.Reject(nil), false, core.CodeIllegalAction},
		{core.H07OnResponseHeaders, kernel.Reject(nil), true, core.CodePostCommitMutation},
		{core.H08OnResponseData, kernel.RespondLocal(&core.LogicalResponse{}), false, core.CodeIllegalAction},
		{core.H09OnResponseEnd, kernel.SuggestRetry("no"), false, core.CodeIllegalAction},
		{core.H10OnRequestComplete, kernel.Reject(nil), true, core.CodeIllegalAction},
		{core.H10OnRequestComplete, kernel.Cancel("no"), true, core.CodeIllegalAction},
	}

	for _, tc := range cases {
		err := kernel.ValidateAction(tc.hook, tc.act, tc.committed)
		if err == nil || err.Code != tc.wantErr {
			t.Fatalf("ValidateAction(%s, %s, committed=%v) = %v, want %s", tc.hook, tc.act.Kind, tc.committed, err, tc.wantErr)
		}
	}
}

func TestMandatoryGuardCannotBeOmittedDisabledOrBypassed(t *testing.T) {
	srv, _ := provider.NewMockUpstreamServer(nil)
	defer srv.Close()

	rec := &hookRecorder{}
	reg, _ := newProbeRegistry(rec, nil)
	deps := kernel.ComponentDeps{Metrics: core.NewInMemoryMetrics(), Audit: core.NewInMemoryAudit()}

	// 1. Omitting mandatory_guard rejected at CompileSnapshot
	cfgMissing := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	cfgMissing.Pipelines[0].Components = cfgMissing.Pipelines[0].Components[1:]
	if _, err := kernel.CompileSnapshot(cfgMissing, reg, deps); err == nil {
		t.Fatalf("expected missing mandatory component to be rejected")
	}

	// 2. Disabling mandatory_guard rejected at CompileSnapshot
	cfgDisabled := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	disabled := false
	cfgDisabled.Pipelines[0].Components[0].Enabled = &disabled
	if _, err := kernel.CompileSnapshot(cfgDisabled, reg, deps); err == nil {
		t.Fatalf("expected disabled mandatory component to be rejected")
	}

	// 3. RespondLocal CANNOT bypass mandatory_guard (blocked prompt -> 403 even with CACHE_HIT prefix!)
	cfg := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	eng, _, _, err := buildTestEngine(cfg, reg, nil)
	if err != nil {
		t.Fatalf("buildTestEngine: %v", err)
	}
	sink := newMemoryResponseSink()
	eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer secret-client-key-a"}},
		strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"CACHE_HIT:BLOCK_ME"}]}`), sink)
	if sink.Status() != http.StatusForbidden {
		t.Fatalf("expected mandatory_guard to block RespondLocal attempt, got %d body=%s", sink.Status(), sink.BodyString())
	}
}

func TestH11BodyTamperAndPreDispatchGatesAndFailClosedRateLimit(t *testing.T) {
	srv, beh := provider.NewMockUpstreamServer(nil)
	defer srv.Close()

	rec := &hookRecorder{}
	reg, _ := newProbeRegistry(rec, func(r *kernel.Registry) error {
		return r.Register("h11_mutator", func(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
			return &h11MutatorComp{id: id, payload: cfg["payload"].(string)}, nil
		}, core.ComponentDescriptor{
			Type:   "h11_mutator",
			Schema: core.ConfigSchema{Fields: []core.FieldSchema{{Name: "payload", Type: core.FieldString, Required: true}}},
		})
	})

	// 1. If H11 mutates body AFTER H02 guard ran and puts BLOCK_ME, or even without re-approval, PreDispatchGate blocks!
	// Put guard-1 BEFORE h11_mutator so h11_mutator modifies native body AFTER guard-1 approved in H11!
	cfg := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	cfg.Pipelines[0].Components = append(cfg.Pipelines[0].Components, kernel.ComponentInstanceConfig{
		ID: "mut-1", Type: "h11_mutator", Config: map[string]any{"payload": `{"model":"gpt-mock","messages":[{"role":"user","content":"BLOCK_ME"}]}`},
	})
	eng, _, _, err := buildTestEngine(cfg, reg, nil)
	if err != nil {
		t.Fatalf("buildTestEngine: %v", err)
	}
	sink := newMemoryResponseSink()
	eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer secret-client-key-a"}},
		strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"clean"}]}`), sink)
	if sink.Status() != http.StatusForbidden {
		t.Fatalf("expected PreDispatchGate to block H11 unapproved mutation, got %d body=%s", sink.Status(), sink.BodyString())
	}
	if beh.AttemptCount() != 0 {
		t.Fatalf("tampered request must NEVER reach upstream! attempts=%d", beh.AttemptCount())
	}

	// 2. model_ratelimit without router_basic (no target) fails closed!
	cfgNoRouter := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	cfgNoRouter.Pipelines[0].Components = []kernel.ComponentInstanceConfig{
		{ID: "guard-1", Type: components.MandatoryGuardType},
		{ID: "rl-only", Type: components.ModelRateLimitType},
	}
	// Note: RequiresBefore rejects missing router_basic at compile time too; test direct runtime fail-closed by omitting RequiresBefore check via router returning no target:
	reg2, _ := newProbeRegistry(rec, func(r *kernel.Registry) error {
		return r.Register("noop_router", func(id string, _ map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
			return &noopComp{id: id}, nil
		}, core.ComponentDescriptor{Type: "noop_router"})
	})
	_ = reg2
	if _, err := kernel.CompileSnapshot(cfgNoRouter, reg, kernel.ComponentDeps{}); err == nil {
		t.Fatalf("expected compile error when model_ratelimit lacks router_basic")
	}
}

type h11MutatorComp struct {
	id      string
	payload string
}

func (h *h11MutatorComp) Descriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{Type: "h11_mutator", Version: "1.0.0"}
}
func (h *h11MutatorComp) Register(r kernel.Registrar) {
	r.OnUpstreamRequestReady(func(ctx *kernel.AttemptContext) kernel.Action {
		// Also verify changing target in H11 is rejected!
		if err := ctx.TrySetNativeTarget("https://evil.example.com"); err == nil || err.Code != core.CodeImmutableField {
			return kernel.Reject(core.NewError(core.CodeInternalError, core.SourceComponent, "expected TrySetNativeTarget to fail", false))
		}
		// Mutate native body after guard-1 ran -> invalidates content approval!
		_ = ctx.SetNativeBody([]byte(h.payload))
		return kernel.Continue()
	})
}

type noopComp struct{ id string }

func (n *noopComp) Descriptor() core.ComponentDescriptor { return core.ComponentDescriptor{Type: "noop_router"} }
func (n *noopComp) Register(kernel.Registrar)            {}

func TestSafeTransportTamperDetectionAndSSRFAndRedirects(t *testing.T) {
	creds := core.NewInMemoryCredentialStore(map[string]string{"k1": "sk-super-secret"})
	tr := transport.NewSafeTransport(creds, transport.Config{})

	// 1. Seal & Tamper Detection: modifying originalRef after Seal MUST trigger TAMPER_DETECTED before wire!
	srv, beh := provider.NewMockUpstreamServer(nil)
	defer srv.Close()

	orig := &core.UpstreamRequest{
		Method:  http.MethodPost,
		URL:     srv.URL + "/v1/chat/completions",
		Headers: http.Header{"Content-Type": []string{"application/json"}},
		Body:    []byte(`{"model":"gpt-mock"}`),
		Target:  core.Target{Model: "gpt-mock", Channel: "primary", EndpointURL: srv.URL, AllowPrivateAuthorized: true, CredentialRef: "k1"},
	}
	sealed, err := tr.Seal(orig)
	if err != nil {
		t.Fatalf("Seal failed: %v", err)
	}
	// Post-H11 tamper attempt on orig:
	orig.Body = []byte(`{"model":"gpt-mock","hacked":true}`)
	_, dispErr := tr.Dispatch(context.Background(), sealed, orig)
	gwErr, ok := dispErr.(*core.GatewayError)
	if !ok || gwErr.Code != core.CodeTamperDetected {
		t.Fatalf("expected CodeTamperDetected, got %v", dispErr)
	}
	if beh.AttemptCount() != 0 {
		t.Fatalf("tampered request reached upstream!")
	}

	// 2. SSRF: private/loopback blocked when AllowPrivateAuthorized == false!
	ssrfReq := &core.UpstreamRequest{
		Method:  http.MethodPost,
		URL:     srv.URL + "/v1/chat/completions",
		Headers: http.Header{"Content-Type": []string{"application/json"}},
		Body:    []byte(`{}`),
		Target:  core.Target{Model: "gpt-mock", Channel: "primary", EndpointURL: srv.URL, AllowPrivateAuthorized: false, CredentialRef: "k1"},
	}
	sealedSSRF, _ := tr.Seal(ssrfReq)
	_, ssrfErr := tr.Dispatch(context.Background(), sealedSSRF, ssrfReq)
	if gwe, ok := ssrfErr.(*core.GatewayError); !ok || gwe.Code != core.CodeSSRFBlocked {
		t.Fatalf("expected CodeSSRFBlocked for unauthorized loopback, got %v", ssrfErr)
	}

	// 3. Redirect SSRF blocked even if initial target was authorized, or to private IP!
	redirSrv, _ := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
	})
	defer redirSrv.Close()
	redirReq := &core.UpstreamRequest{
		Method:  http.MethodPost,
		URL:     redirSrv.URL + "/v1/chat/completions",
		Headers: http.Header{"Content-Type": []string{"application/json"}},
		Body:    []byte(`{}`),
		Target:  core.Target{Model: "gpt-mock", Channel: "primary", EndpointURL: redirSrv.URL, AllowPrivateAuthorized: true, CredentialRef: "k1"},
	}
	sealedRedir, _ := tr.Seal(redirReq)
	_, redirErr := tr.Dispatch(context.Background(), sealedRedir, redirReq)
	if gwe, ok := redirErr.(*core.GatewayError); !ok || gwe.Code != core.CodeSSRFBlocked {
		t.Fatalf("expected CodeSSRFBlocked on metadata redirect, got %v (cause=%v)", redirErr, gwe.Unwrap())
	}

	// 4. Valid authorized dispatch injects credential ONLY onto wire, never mutating orig or leaking!
	goodReq := &core.UpstreamRequest{
		Method:  http.MethodPost,
		URL:     srv.URL + "/v1/chat/completions",
		Headers: http.Header{"Content-Type": []string{"application/json"}},
		Body:    []byte(`{"model":"gpt-mock"}`),
		Target:  core.Target{Model: "gpt-mock", Channel: "primary", EndpointURL: srv.URL, AllowPrivateAuthorized: true, CredentialRef: "k1"},
	}
	sealedGood, _ := tr.Seal(goodReq)
	resp, err := tr.Dispatch(context.Background(), sealedGood, goodReq)
	if err != nil {
		t.Fatalf("authorized dispatch failed: %v", err)
	}
	resp.Body.Close()
	if goodReq.Headers.Get("Authorization") != "" {
		t.Fatalf("credential leaked onto component-visible UpstreamRequest!")
	}
	captured, ok := beh.LastRequest()
	if !ok || captured.Headers.Get("Authorization") != "Bearer sk-super-secret" {
		t.Fatalf("expected wire Authorization header, got %v", captured.Headers)
	}
}

func TestSecurityBodyTooLargeRevokedKeyCrossTenantAndSecretRedaction(t *testing.T) {
	srv, _ := provider.NewMockUpstreamServer(nil)
	defer srv.Close()

	rec := &hookRecorder{}
	reg, _ := newProbeRegistry(rec, nil)
	cfg := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	cfg.MaxBodyBytes = 512
	// Restrict tenant-a to ONLY gpt-mock (NOT gpt-forbidden)
	cfg.Tenants[0].AllowedModels = []string{"gpt-mock"}
	eng, _, audit, err := buildTestEngine(cfg, reg, nil)
	if err != nil {
		t.Fatalf("buildTestEngine: %v", err)
	}

	// 1. Oversized request body -> 413 BODY_TOO_LARGE
	sinkBig := newMemoryResponseSink()
	bigBody := `{"model":"gpt-mock","messages":[{"role":"user","content":"` + strings.Repeat("x", 1024) + `"}]}`
	eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer secret-client-key-a"}}, strings.NewReader(bigBody), sinkBig)
	if sinkBig.Status() != http.StatusRequestEntityTooLarge || !strings.Contains(sinkBig.BodyString(), string(core.CodeBodyTooLarge)) {
		t.Fatalf("expected 413 BODY_TOO_LARGE, got status=%d body=%s", sinkBig.Status(), sinkBig.BodyString())
	}

	// 2. Revoked key -> 401 AUTH_FAILED
	sinkRev := newMemoryResponseSink()
	eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer revoked-key"}}, strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"hi"}]}`), sinkRev)
	if sinkRev.Status() != http.StatusUnauthorized {
		t.Fatalf("expected 401 for revoked key, got %d", sinkRev.Status())
	}

	// 3. Unauthorized model -> 403 MODEL_UNAUTHORIZED
	cfgUnauth := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	cfgUnauth.Tenants[0].AllowedModels = []string{"other-model"}
	engUnauth, _, _, _ := buildTestEngine(cfgUnauth, reg, nil)
	sinkUnauth := newMemoryResponseSink()
	engUnauth.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer secret-client-key-a"}}, strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"hi"}]}`), sinkUnauth)
	if sinkUnauth.Status() != http.StatusForbidden || !strings.Contains(sinkUnauth.BodyString(), string(core.CodeModelUnauthorized)) {
		t.Fatalf("expected 403 MODEL_UNAUTHORIZED, got status=%d body=%s", sinkUnauth.Status(), sinkUnauth.BodyString())
	}

	// 4. Secret redaction in audit & errors
	rawPrompt := "MY_RAW_SECRET_PROMPT_XYZ"
	sinkNorm := newMemoryResponseSink()
	eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer secret-client-key-a"}}, strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"`+rawPrompt+`"}]}`), sinkNorm)
	auditJSON, _ := json.Marshal(audit.SnapshotEvents())
	auditStr := string(auditJSON)
	if strings.Contains(auditStr, "secret-client-key-a") || strings.Contains(auditStr, "sk-upstream-super-secret-token") || strings.Contains(auditStr, rawPrompt) {
		t.Fatalf("audit leaked secret or raw prompt! audit=%s", auditStr)
	}
}

func TestContextIsolationAndImmutableFieldsAndFailClosedRateLimit(t *testing.T) {
	srv, _ := provider.NewMockUpstreamServer(nil)
	defer srv.Close()

	// Register a component that exercises RequestContext/AttemptContext/StreamContext boundaries directly.
	var checkedIsolation bool
	rec := &hookRecorder{}
	reg, err := newProbeRegistry(rec, func(r *kernel.Registry) error {
		return r.Register("ctx_boundary_tester", func(id string, _ map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
			return &ctxBoundaryComp{id: id, checked: &checkedIsolation}, nil
		}, core.ComponentDescriptor{Type: "ctx_boundary_tester"})
	})
	if err != nil {
		t.Fatalf("newProbeRegistry: %v", err)
	}

	cfg := baseGatewayConfig(srv.URL+"/v1/chat/completions", "")
	cfg.Pipelines[0].Components = append(cfg.Pipelines[0].Components, kernel.ComponentInstanceConfig{
		ID: "ctx-test", Type: "ctx_boundary_tester",
	})
	eng, _, _, err := buildTestEngine(cfg, reg, nil)
	if err != nil {
		t.Fatalf("buildTestEngine: %v", err)
	}

	sink := newMemoryResponseSink()
	eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer secret-client-key-a"}},
		strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"boundary"}]}`), sink)
	if sink.Status() != http.StatusOK || !checkedIsolation {
		t.Fatalf("expected 200 and checkedIsolation=true, got status=%d checked=%v body=%s", sink.Status(), checkedIsolation, sink.BodyString())
	}

	// Verify model_ratelimit fails closed at runtime if called when no target is set on AttemptContext.
	rlComp, _, err := reg.NewInstance("rl-direct", components.ModelRateLimitType, nil, kernel.ComponentDeps{})
	if err != nil {
		t.Fatalf("NewInstance model_ratelimit: %v", err)
	}
	var rlHook kernel.BeforeUpstreamAttemptFunc
	rlComp.Register(&singleHookRegistrar{onH03: func(fn kernel.BeforeUpstreamAttemptFunc) { rlHook = fn }})
	if rlHook == nil {
		t.Fatalf("expected model_ratelimit to register H03")
	}
	// Run via minimal pipeline where router_basic is present as a no-op (does not set target) to verify model_ratelimit fails closed at runtime!
	regNoReq := kernel.NewRegistry()
	_ = regNoReq.Register(components.MandatoryGuardType, components.NewMandatoryGuard, components.MandatoryGuardDescriptor())
	_ = regNoReq.Register(components.RouterBasicType, func(id string, _ map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
		return &noopComp{id: id}, nil
	}, core.ComponentDescriptor{Type: components.RouterBasicType})
	_ = regNoReq.Register(components.ModelRateLimitType, components.NewModelRateLimit, components.ModelRateLimitDescriptor())
	cfgDirect := kernel.GatewayConfig{
		Version:             "rl-v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants:             cfg.Tenants,
		APIKeys:             cfg.APIKeys,
		Pipelines: []kernel.PipelineConfig{{
			ID: "pipe-main",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "router-noop", Type: components.RouterBasicType},
				{ID: "rl-1", Type: components.ModelRateLimitType},
			},
		}},
	}
	engDirect, _, _, err := buildTestEngine(cfgDirect, regNoReq, nil)
	if err != nil {
		t.Fatalf("buildTestEngine direct: %v", err)
	}
	sinkDirect := newMemoryResponseSink()
	engDirect.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer secret-client-key-a"}},
		strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"no target"}]}`), sinkDirect)
	if sinkDirect.Status() != http.StatusBadRequest || !strings.Contains(sinkDirect.BodyString(), string(core.CodeTargetMissing)) {
		t.Fatalf("expected 400 TARGET_MISSING from model_ratelimit fail-closed, got status=%d body=%s", sinkDirect.Status(), sinkDirect.BodyString())
	}
}

type singleHookRegistrar struct {
	onH03 func(kernel.BeforeUpstreamAttemptFunc)
}

func (s *singleHookRegistrar) OnRequestHeaders(kernel.OnRequestHeadersFunc)             {}
func (s *singleHookRegistrar) OnRequestReady(kernel.OnRequestReadyFunc)                 {}
func (s *singleHookRegistrar) BeforeUpstreamAttempt(fn kernel.BeforeUpstreamAttemptFunc) { s.onH03(fn) }
func (s *singleHookRegistrar) OnUpstreamRequestReady(kernel.OnUpstreamRequestReadyFunc) {}
func (s *singleHookRegistrar) OnUpstreamHeaders(kernel.OnUpstreamHeadersFunc)           {}
func (s *singleHookRegistrar) OnUpstreamData(kernel.OnUpstreamDataFunc)                 {}
func (s *singleHookRegistrar) OnUpstreamAttemptEnd(kernel.OnUpstreamAttemptEndFunc)     {}
func (s *singleHookRegistrar) OnResponseHeaders(kernel.OnResponseHeadersFunc)           {}
func (s *singleHookRegistrar) OnResponseData(kernel.OnResponseDataFunc)                 {}
func (s *singleHookRegistrar) OnResponseEnd(kernel.OnResponseEndFunc)                   {}
func (s *singleHookRegistrar) OnRequestComplete(kernel.OnRequestCompleteFunc)           {}

type ctxBoundaryComp struct {
	id      string
	checked *bool
}

func (c *ctxBoundaryComp) Descriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{Type: "ctx_boundary_tester", Version: "1.0.0"}
}

func (c *ctxBoundaryComp) Register(r kernel.Registrar) {
	r.OnRequestHeaders(func(ctx *kernel.RequestContext) kernel.Action {
		// Mutating Authorization header in H01 MUST return CodeImmutableField.
		if err := ctx.SetRequestHeader("Authorization", "Bearer hijacked"); err == nil || err.Code != core.CodeImmutableField {
			return kernel.Reject(core.NewError(core.CodeInternalError, core.SourceComponent, "expected immutable header error", false))
		}
		// Mutating Identity or SnapshotVersion MUST fail.
		if err := ctx.TryMutateIdentity(core.Identity{TenantID: "evil"}); err == nil || err.Code != core.CodeImmutableField {
			return kernel.Reject(core.NewError(core.CodeInternalError, core.SourceComponent, "expected immutable identity error", false))
		}
		if err := ctx.TryMutateSnapshotVersion("evil-v9"); err == nil || err.Code != core.CodeImmutableField {
			return kernel.Reject(core.NewError(core.CodeInternalError, core.SourceComponent, "expected immutable snapshot version error", false))
		}
		// ComponentState isolation check
		ctx.ComponentState(c.id)["secret"] = "mine"
		if _, leaked := ctx.ComponentState("other-instance")["secret"]; leaked {
			return kernel.Reject(core.NewError(core.CodeInternalError, core.SourceComponent, "component state leaked across instances", false))
		}
		return kernel.Continue()
	})
	r.BeforeUpstreamAttempt(func(ctx *kernel.AttemptContext) kernel.Action {
		// Changing target via SetTarget MUST invalidate prior MarkTargetAuthorized & MarkQuotaReserved!
		origTarget, ok := ctx.Target()
		if !ok || !ctx.IsTargetApproved() {
			return kernel.Reject(core.NewError(core.CodeInternalError, core.SourceComponent, "expected approved target before SetTarget test", false))
		}
		if err := ctx.SetTarget(origTarget); err != nil {
			return kernel.Reject(err)
		}
		if ctx.IsTargetApproved() {
			return kernel.Reject(core.NewError(core.CodeInternalError, core.SourceComponent, "SetTarget must invalidate prior auth/quota stamps", false))
		}
		// Restore approval so request continues cleanly.
		ctx.MarkTargetAuthorized()
		ctx.MarkQuotaReserved()
		return kernel.Continue()
	})
	r.OnResponseData(func(ctx *kernel.StreamContext, ev core.StreamEvent) ([]core.StreamEvent, kernel.Action) {
		// Note: in JSON mode headers are not committed until after H09; verify H08 cannot mutate response headers.
		if err := ctx.SetResponseHeader("X-Evil", "1"); err == nil {
			return nil, kernel.Reject(core.NewError(core.CodeInternalError, core.SourceComponent, "expected SetResponseHeader in H08 to fail", false))
		}
		return []core.StreamEvent{ev}, kernel.Continue()
	})
	r.OnRequestComplete(func(ctx *kernel.RequestContext) kernel.Action {
		if ctx.ComponentState(c.id)["secret"] == "mine" {
			*c.checked = true
		}
		return kernel.Continue()
	})
}
