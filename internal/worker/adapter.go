package worker

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	sdk "github.com/lelin1997/llm_gateway/pkg/componentsdk"
)

// WorkerComponent adapts a standalone UDS Worker process into Kernel's Component + Lifecycle contracts.
type WorkerComponent struct {
	instanceID string
	spec       WorkerSpec
	cfg        map[string]any
	desc       core.ComponentDescriptor
	sup        *Supervisor
	timeout    time.Duration
	failClosed bool

	mu      sync.RWMutex
	handle  *InstanceHandle
	invSeq  atomic.Uint64
}

func NewWorkerComponent(instanceID string, spec WorkerSpec, cfg map[string]any, desc core.ComponentDescriptor, sup *Supervisor) *WorkerComponent {
	tms := 2000
	switch v := cfg["timeout_ms"].(type) {
	case int:
		if v > 0 {
			tms = v
		}
	case float64:
		if v > 0 {
			tms = int(v)
		}
	}
	fc := true
	if b, ok := cfg["fail_closed"].(bool); ok {
		fc = b
	}
	return &WorkerComponent{
		instanceID: instanceID,
		spec:       spec,
		cfg:        cfg,
		desc:       desc,
		sup:        sup,
		timeout:    time.Duration(tms) * time.Millisecond,
		failClosed: fc,
	}
}

func (w *WorkerComponent) Descriptor() core.ComponentDescriptor {
	return w.desc
}

func (w *WorkerComponent) Start(ctx context.Context) error {
	if w.sup == nil {
		return fmt.Errorf("worker supervisor unavailable")
	}
	h, err := w.sup.AcquireInstance(ctx, w.spec, w.instanceID, w.cfg)
	if err != nil {
		return err
	}
	w.mu.Lock()
	w.handle = h
	w.mu.Unlock()
	return nil
}

func (w *WorkerComponent) Stop(_ context.Context) error {
	w.mu.Lock()
	h := w.handle
	w.handle = nil
	w.mu.Unlock()
	if h != nil && w.sup != nil {
		w.sup.ReleaseInstance(h)
	}
	return nil
}

func (w *WorkerComponent) WorkerPID() int {
	w.mu.RLock()
	h := w.handle
	w.mu.RUnlock()
	return h.WorkerPID()
}

func (w *WorkerComponent) Register(r kernel.Registrar) {
	hooks := w.spec.DeclaredHooks
	if len(hooks) == 0 {
		hooks = w.desc.MountedHooks
	}
	if slices.Contains(hooks, core.H01OnRequestHeaders) {
		r.OnRequestHeaders(func(ctx *kernel.RequestContext) kernel.Action {
			return w.invokeReq(ctx, core.H01OnRequestHeaders)
		})
	}
	if slices.Contains(hooks, core.H02OnRequestReady) {
		r.OnRequestReady(func(ctx *kernel.RequestContext) kernel.Action {
			return w.invokeReq(ctx, core.H02OnRequestReady)
		})
	}
	if slices.Contains(hooks, core.H03BeforeUpstreamAttempt) {
		r.BeforeUpstreamAttempt(func(ctx *kernel.AttemptContext) kernel.Action {
			return w.invokeAttempt(ctx, core.H03BeforeUpstreamAttempt, nil)
		})
	}
	if slices.Contains(hooks, core.H11OnUpstreamRequestReady) {
		r.OnUpstreamRequestReady(func(ctx *kernel.AttemptContext) kernel.Action {
			return w.invokeAttempt(ctx, core.H11OnUpstreamRequestReady, nil)
		})
	}
	if slices.Contains(hooks, core.H04OnUpstreamHeaders) {
		r.OnUpstreamHeaders(func(ctx *kernel.AttemptContext) kernel.Action {
			return w.invokeAttempt(ctx, core.H04OnUpstreamHeaders, nil)
		})
	}
	if slices.Contains(hooks, core.H05OnUpstreamData) {
		r.OnUpstreamData(func(ctx *kernel.AttemptContext, ev core.StreamEvent) kernel.Action {
			return w.invokeAttempt(ctx, core.H05OnUpstreamData, &ev)
		})
	}
	if slices.Contains(hooks, core.H06OnUpstreamAttemptEnd) {
		r.OnUpstreamAttemptEnd(func(ctx *kernel.AttemptContext) kernel.Action {
			return w.invokeAttempt(ctx, core.H06OnUpstreamAttemptEnd, nil)
		})
	}
	if slices.Contains(hooks, core.H07OnResponseHeaders) {
		r.OnResponseHeaders(func(ctx *kernel.StreamContext) kernel.Action {
			return w.invokeStreamHeaders(ctx)
		})
	}
	if slices.Contains(hooks, core.H08OnResponseData) {
		r.OnResponseData(func(ctx *kernel.StreamContext, ev core.StreamEvent) ([]core.StreamEvent, kernel.Action) {
			return w.invokeStreamData(ctx, core.H08OnResponseData, &ev)
		})
	}
	if slices.Contains(hooks, core.H09OnResponseEnd) {
		r.OnResponseEnd(func(ctx *kernel.StreamContext) ([]core.StreamEvent, kernel.Action) {
			return w.invokeStreamData(ctx, core.H09OnResponseEnd, nil)
		})
	}
	if slices.Contains(hooks, core.H10OnRequestComplete) {
		r.OnRequestComplete(func(ctx *kernel.RequestContext) kernel.Action {
			return w.invokeReq(ctx, core.H10OnRequestComplete)
		})
	}
}

func (w *WorkerComponent) getHandle() *InstanceHandle {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.handle
}

func (w *WorkerComponent) callContext(parent context.Context) (context.Context, context.CancelFunc, int64) {
	dl := time.Now().Add(w.timeout)
	if pdl, ok := parent.Deadline(); ok && pdl.Before(dl) {
		dl = pdl
	}
	cctx, cancel := context.WithDeadline(parent, dl)
	return cctx, cancel, dl.UnixMilli()
}

func (w *WorkerComponent) makeScope(rctx *kernel.RequestContext) ActiveCallScope {
	id := rctx.Identity()
	svMap := make(map[string]bool, len(w.spec.DeclaredServices))
	for _, s := range w.spec.DeclaredServices {
		svMap[s] = true
	}
	return ActiveCallScope{
		TenantID:        id.TenantID,
		RequestID:       rctx.RequestID(),
		APIKeyID:        id.APIKeyID,
		InstanceID:      w.instanceID,
		AllowedServices: svMap,
	}
}

func (w *WorkerComponent) handleIPCFailure(hook core.HookID, reqID string, err error) kernel.Action {
	// Security / mandatory components MUST fail closed when unavailable or timed out.
	if w.spec.Mandatory || w.failClosed {
		if hook == core.H10OnRequestComplete {
			return kernel.Continue()
		}
		if hook == core.H05OnUpstreamData || hook == core.H08OnResponseData || hook == core.H09OnResponseEnd {
			return kernel.Reject(core.NewError(core.CodeServiceUnavailable, core.SourceComponent, fmt.Sprintf("worker %s unavailable: %v", w.spec.ComponentID, err), true).WithRequestID(reqID))
		}
		return kernel.Reject(core.NewError(core.CodeServiceUnavailable, core.SourceComponent, fmt.Sprintf("worker %s unavailable: %v", w.spec.ComponentID, err), true).WithRequestID(reqID))
	}
	return kernel.Continue()
}

func (w *WorkerComponent) invokeReq(rctx *kernel.RequestContext, hook core.HookID) kernel.Action {
	h := w.getHandle()
	if h == nil {
		return w.handleIPCFailure(hook, rctx.RequestID(), fmt.Errorf("worker not started"))
	}
	cctx, cancel, dlMs := w.callContext(rctx.Context())
	defer cancel()

	id := rctx.Identity()
	mask := h.HookMask(hook)
	lRev, nRev := rctx.ContentRevisions()
	invID := fmt.Sprintf("inv-%s-%d", rctx.RequestID(), w.invSeq.Add(1))
	req := sdk.InvokeHookReq{
		Hook:              sdk.HookID(hook),
		RequestID:         rctx.RequestID(),
		TraceID:           rctx.TraceID(),
		InvocationID:      invID,
		DeadlineUnixMilli: dlMs,
		Identity:          toSDKIdentity(id),
		ContentRevision:   lRev,
		NativeRevision:    nRev,
	}
	if mask.Has(sdk.FieldElapsedTime) {
		req.ElapsedMillis = rctx.ElapsedMillis()
	}
	if (hook == core.H01OnRequestHeaders || hook == core.H02OnRequestReady) && mask.Has(sdk.FieldRequestHeaders) {
		req.RequestHeaders = rctx.RequestHeaders()
	}
	if hook == core.H02OnRequestReady {
		applyLogicalProjectionFromContext(&req, rctx, mask, lRev, h.WireVersion())
	}
	if hook == core.H10OnRequestComplete {
		if mask.Has(sdk.FieldLogicalModel) {
			req.LogicalModel = rctx.LogicalModel()
		}
		if mask.Has(sdk.FieldAttemptUsage) {
			u := rctx.Usage()
			req.AttemptUsage = toSDKUsage(&u)
		}
		if mask.Has(sdk.FieldAttemptOutcome) {
			if fe := rctx.FinalError(); fe != nil {
				req.AttemptErrorCode = string(fe.Code)
			}
		}
	}

	resp, err := h.InvokeHook(cctx, w.makeScope(rctx), req)
	if err != nil {
		return w.handleIPCFailure(hook, rctx.RequestID(), err)
	}
	if err := applyRequestPatch(rctx, hook, resp.Patch); err != nil {
		return kernel.Reject(err)
	}
	return toKernelAction(resp.Action, rctx.RequestID())
}

func (w *WorkerComponent) invokeAttempt(actx *kernel.AttemptContext, hook core.HookID, upEv *core.StreamEvent) kernel.Action {
	rctx := actx.Request()
	h := w.getHandle()
	if h == nil {
		return w.handleIPCFailure(hook, rctx.RequestID(), fmt.Errorf("worker not started"))
	}
	cctx, cancel, dlMs := w.callContext(rctx.Context())
	defer cancel()

	mask := h.HookMask(hook)
	lRev, nRev := rctx.ContentRevisions()
	invID := fmt.Sprintf("inv-%s-%d", rctx.RequestID(), w.invSeq.Add(1))
	attemptID := fmt.Sprintf("%s:%d", rctx.RequestID(), actx.AttemptIndex())
	req := sdk.InvokeHookReq{
		Hook:              sdk.HookID(hook),
		RequestID:         rctx.RequestID(),
		TraceID:           rctx.TraceID(),
		InvocationID:      invID,
		AttemptID:         attemptID,
		AttemptIndex:      actx.AttemptIndex(),
		DeadlineUnixMilli: dlMs,
		Identity:          toSDKIdentity(rctx.Identity()),
		ContentRevision:   lRev,
		NativeRevision:    nRev,
	}
	if mask.Has(sdk.FieldElapsedTime) {
		req.ElapsedMillis = rctx.ElapsedMillis()
	}
	if mask.Has(sdk.FieldLogicalModel) {
		req.LogicalModel = rctx.LogicalModel()
	}
	if mask.Has(sdk.FieldTarget) {
		if t, ok := actx.Target(); ok {
			req.Target = &sdk.Target{
				LogicalModel: t.LogicalModel, Model: t.Model, Channel: t.Channel, Provider: t.Provider,
			}
		}
	}
	if hook == core.H03BeforeUpstreamAttempt {
		applyLogicalProjectionFromContext(&req, rctx, mask, lRev, h.WireVersion())
	}
	if hook == core.H11OnUpstreamRequestReady && (mask.Has(sdk.FieldNativeHeaders) || mask.Has(sdk.FieldNativeRequestBody)) {
		needHeaders := mask.Has(sdk.FieldNativeHeaders)
		needBody := mask.Has(sdk.FieldNativeRequestBody)
		if gerr := actx.ReadNativeRequest(func(nr *core.UpstreamRequest) {
			if nr == nil {
				return
			}
			nv := &sdk.NativeRequestView{
				Method: nr.Method,
				URL:    nr.URL,
			}
			if needHeaders {
				nv.Headers = core.RedactHeaders(nr.Headers)
			}
			if needBody && len(nr.Body) > 0 {
				if h.WireVersion() == sdk.WireVersion2 {
					nv.Body = nr.Body // immutable view; v2 encoder copies directly into wire frame without extra clone
				} else {
					nv.Body = append([]byte(nil), nr.Body...)
				}
			}
			req.NativeRequest = nv
		}); gerr != nil {
			// Skip if unavailable outside H11
		}
	}
	if hook == core.H04OnUpstreamHeaders && mask.Has(sdk.FieldUpstreamHeaders) {
		req.UpstreamHeaders = actx.UpstreamHeaders()
	}
	if hook == core.H05OnUpstreamData && upEv != nil {
		if mask.Has(sdk.FieldUpstreamEventMeta) || mask.Has(sdk.FieldUpstreamEventRaw) {
			req.UpstreamEvent = toSDKStreamEventProjected(*upEv, mask.Has(sdk.FieldUpstreamEventMeta), mask.Has(sdk.FieldUpstreamEventRaw))
		}
	}
	if hook == core.H06OnUpstreamAttemptEnd {
		if mask.Has(sdk.FieldAttemptOutcome) {
			req.AttemptOutcome = string(actx.Outcome())
			if ae := actx.Error(); ae != nil {
				req.AttemptErrorCode = string(ae.Code)
			}
		}
		if mask.Has(sdk.FieldAttemptUsage) {
			u := actx.AttemptUsage()
			req.AttemptUsage = toSDKUsage(&u)
		}
	}

	resp, err := h.InvokeHook(cctx, w.makeScope(rctx), req)
	if err != nil {
		return w.handleIPCFailure(hook, rctx.RequestID(), err)
	}
	if err := applyAttemptPatch(actx, hook, resp.Patch); err != nil {
		return kernel.Reject(err)
	}
	return toKernelAction(resp.Action, rctx.RequestID())
}

func (w *WorkerComponent) invokeStreamHeaders(sctx *kernel.StreamContext) kernel.Action {
	rctx := sctx.Request()
	h := w.getHandle()
	if h == nil {
		return w.handleIPCFailure(core.H07OnResponseHeaders, rctx.RequestID(), fmt.Errorf("worker not started"))
	}
	cctx, cancel, dlMs := w.callContext(rctx.Context())
	defer cancel()

	mask := h.HookMask(core.H07OnResponseHeaders)
	req := sdk.InvokeHookReq{
		Hook:              sdk.H07OnResponseHeaders,
		RequestID:         rctx.RequestID(),
		StreamID:          fmt.Sprintf("%p", sctx),
		DeadlineUnixMilli: dlMs,
		Identity:          toSDKIdentity(rctx.Identity()),
		ResponseStatus:    sctx.ResponseStatus(),
		Committed:         sctx.Committed(),
	}
	if mask.Has(sdk.FieldResponseHeaders) {
		req.ResponseHeaders = sctx.ResponseHeaders()
	}
	if mask.Has(sdk.FieldElapsedTime) {
		req.ElapsedMillis = rctx.ElapsedMillis()
	}
	resp, err := h.InvokeHook(cctx, w.makeScope(rctx), req)
	if err != nil {
		return w.handleIPCFailure(core.H07OnResponseHeaders, rctx.RequestID(), err)
	}
	if err := applyStreamHeaderPatch(sctx, core.H07OnResponseHeaders, resp.Patch); err != nil {
		return kernel.Reject(err)
	}
	return toKernelAction(resp.Action, rctx.RequestID())
}

func (w *WorkerComponent) invokeStreamData(sctx *kernel.StreamContext, hook core.HookID, ev *core.StreamEvent) ([]core.StreamEvent, kernel.Action) {
	rctx := sctx.Request()
	h := w.getHandle()
	if h == nil {
		return nil, w.handleIPCFailure(hook, rctx.RequestID(), fmt.Errorf("worker not started"))
	}
	cctx, cancel, dlMs := w.callContext(rctx.Context())
	defer cancel()

	mask := h.HookMask(hook)
	req := sdk.InvokeHookReq{
		Hook:              sdk.HookID(hook),
		RequestID:         rctx.RequestID(),
		StreamID:          fmt.Sprintf("%p", sctx),
		DeadlineUnixMilli: dlMs,
		Identity:          toSDKIdentity(rctx.Identity()),
		Committed:         sctx.Committed(),
		MaxBufferEvents:   sctx.MaxBufferEvents(),
		MaxBufferBytes:    sctx.MaxBufferBytes(),
	}
	if mask.Has(sdk.FieldElapsedTime) {
		req.ElapsedMillis = rctx.ElapsedMillis()
	}
	if ev != nil && (mask.Has(sdk.FieldResponseEventMeta) || mask.Has(sdk.FieldResponseEventRaw)) {
		req.StreamEvent = toSDKStreamEventProjected(*ev, mask.Has(sdk.FieldResponseEventMeta), mask.Has(sdk.FieldResponseEventRaw))
	}

	resp, err := h.InvokeHook(cctx, w.makeScope(rctx), req)
	if err != nil {
		return nil, w.handleIPCFailure(hook, rctx.RequestID(), err)
	}
	if err := rejectForbiddenNonStreamPatch(rctx.RequestID(), hook, resp.Patch); err != nil {
		return nil, kernel.Reject(err)
	}
	act := toKernelAction(resp.Action, rctx.RequestID())
	if resp.Patch != nil && resp.Patch.EmitEventsSet {
		out := make([]core.StreamEvent, 0, len(resp.Patch.OutputEvents))
		for _, sev := range resp.Patch.OutputEvents {
			out = append(out, fromSDKStreamEvent(sev))
		}
		return out, act
	}
	if ev != nil {
		return []core.StreamEvent{*ev}, act
	}
	return nil, act
}

// Strict Kernel Hook Patch Validator (rejects illegal mutations with ZERO partial application).
func applyRequestPatch(rctx *kernel.RequestContext, hook core.HookID, patch *sdk.HookPatch) *core.GatewayError {
	if patch == nil {
		return nil
	}
	reqID := rctx.RequestID()
	if patch.Target != nil || len(patch.NativeBody) > 0 || len(patch.SetNativeHeaders) > 0 || patch.SetRespStatus != nil || len(patch.SetRespHeaders) > 0 {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, fmt.Sprintf("worker returned forbidden target/native/response patch at %s", hook), false).WithRequestID(reqID)
	}
	if hook != core.H01OnRequestHeaders && (len(patch.SetReqHeaders) > 0 || len(patch.DelReqHeaders) > 0) {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, fmt.Sprintf("request headers patch forbidden at %s", hook), false).WithRequestID(reqID)
	}
	if hook != core.H02OnRequestReady && (patch.LogicalRequest != nil || patch.SetLogicalModel != "") {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, fmt.Sprintf("logical request patch forbidden at %s", hook), false).WithRequestID(reqID)
	}
	if hook != core.H02OnRequestReady && patch.ApproveContent != nil {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, fmt.Sprintf("content approval forbidden at %s", hook), false).WithRequestID(reqID)
	}

	if hook == core.H01OnRequestHeaders {
		// Pre-validate all headers before mutating anything (zero partial patch).
		for k := range patch.SetReqHeaders {
			if isProtectedReqHeader(k) {
				return core.NewError(core.CodeImmutableField, core.SourceKernel, fmt.Sprintf("cannot modify immutable header %q in H01", k), false).WithRequestID(reqID)
			}
		}
		for _, k := range patch.DelReqHeaders {
			if isProtectedReqHeader(k) {
				return core.NewError(core.CodeImmutableField, core.SourceKernel, fmt.Sprintf("cannot delete immutable header %q in H01", k), false).WithRequestID(reqID)
			}
		}
		for k := range patch.SetReqHeaders {
			if err := rctx.SetRequestHeader(k, patch.SetReqHeaders[k]); err != nil {
				return err
			}
		}
		for _, k := range patch.DelReqHeaders {
			if err := rctx.DelRequestHeader(k); err != nil {
				return err
			}
		}
	}
	if hook == core.H02OnRequestReady {
		if patch.LogicalRequest != nil {
			if err := rctx.SetLogicalRequest(fromSDKLogicalReq(patch.LogicalRequest)); err != nil {
				return err
			}
		} else if patch.SetLogicalModel != "" {
			if err := rctx.SetLogicalModel(patch.SetLogicalModel); err != nil {
				return err
			}
		}
		if patch.ApproveContent != nil {
			rctx.ApproveContent(patch.ApproveContent.PolicyVersion, patch.ApproveContent.Digest)
		}
	}
	return nil
}

func applyAttemptPatch(actx *kernel.AttemptContext, hook core.HookID, patch *sdk.HookPatch) *core.GatewayError {
	if patch == nil {
		return nil
	}
	reqID := actx.Request().RequestID()
	if len(patch.SetReqHeaders) > 0 || len(patch.DelReqHeaders) > 0 || patch.LogicalRequest != nil || patch.SetRespStatus != nil || len(patch.SetRespHeaders) > 0 {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, fmt.Sprintf("worker returned forbidden request/response patch at %s", hook), false).WithRequestID(reqID)
	}
	if hook != core.H03BeforeUpstreamAttempt && patch.Target != nil {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, fmt.Sprintf("target mutation forbidden at %s", hook), false).WithRequestID(reqID)
	}
	if hook != core.H11OnUpstreamRequestReady && (len(patch.NativeBody) > 0 || len(patch.SetNativeHeaders) > 0 || patch.ApproveContent != nil) {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, fmt.Sprintf("native body/header/approval patch forbidden at %s", hook), false).WithRequestID(reqID)
	}

	if hook == core.H03BeforeUpstreamAttempt && patch.Target != nil {
		cur, hasCur := actx.Target()
		wantLogical := patch.Target.LogicalModel
		if wantLogical == "" {
			wantLogical = actx.Request().LogicalModel()
		}
		wantChannel := patch.Target.Channel
		// When Worker switches channel or no upstream endpoint has been resolved yet, resolve strictly from Kernel's authorized ModelCatalog().
		if wantChannel != "" && (!hasCur || cur.EndpointURL == "" || cur.Channel != wantChannel) {
			catalog := actx.ModelCatalog()
			var matched *core.ModelCatalogEntry
			for i := range catalog {
				e := &catalog[i]
				if e.Channel != wantChannel {
					continue
				}
				if e.LogicalModel == wantLogical {
					matched = e
					break
				}
				if matched == nil && e.LogicalModel == "*" {
					matched = e
				}
			}
			if matched == nil {
				return core.NewError(core.CodePolicyViolation, core.SourceComponent, fmt.Sprintf("worker selected unauthorized or unknown channel %q for model %q", wantChannel, wantLogical), false).WithRequestID(reqID)
			}
			id := actx.Request().Identity()
			if !id.AllowsModel(matched.Model) || !id.AllowsChannel(matched.Channel) {
				return core.NewError(core.CodeModelUnauthorized, core.SourceComponent, fmt.Sprintf("tenant %q not authorized for channel %q / model %q", id.TenantID, matched.Channel, matched.Model), false).WithRequestID(reqID)
			}
			cur = core.Target{
				LogicalModel:           wantLogical,
				Model:                  matched.Model,
				Channel:                matched.Channel,
				Provider:               matched.Provider,
				EndpointURL:            matched.EndpointURL,
				CredentialRef:          matched.CredentialRef,
				AuthHeader:             matched.AuthHeader,
				AuthPrefix:             matched.AuthPrefix,
				AllowPrivateAuthorized: matched.AllowPrivate,
			}
			if err := actx.SetTarget(cur); err != nil {
				return err
			}
			// Re-establish target authorization strictly from Kernel's authorized ModelCatalog entry; quota reservation still requires downstream ModelRateLimit.
			actx.MarkTargetAuthorized()
		} else {
			cur.LogicalModel = wantLogical
			if patch.Target.Model != "" {
				cur.Model = patch.Target.Model
			}
			if patch.Target.Channel != "" {
				cur.Channel = patch.Target.Channel
			}
			if patch.Target.Provider != "" {
				cur.Provider = patch.Target.Provider
			}
			if err := actx.SetTarget(cur); err != nil {
				return err
			}
		}
	}
	if hook == core.H11OnUpstreamRequestReady {
		for k := range patch.SetNativeHeaders {
			lk := strings.ToLower(strings.TrimSpace(k))
			if lk == "authorization" || lk == "host" || lk == "x-api-key" {
				return core.NewError(core.CodeImmutableField, core.SourceKernel, fmt.Sprintf("cannot modify protected native header %q in H11", k), false).WithRequestID(reqID)
			}
		}
		for k, v := range patch.SetNativeHeaders {
			if err := actx.SetNativeHeader(k, v); err != nil {
				return err
			}
		}
		if len(patch.NativeBody) > 0 {
			if err := actx.SetNativeBody(patch.NativeBody); err != nil {
				return err
			}
		}
		if patch.ApproveContent != nil {
			actx.Request().ApproveContent(patch.ApproveContent.PolicyVersion, patch.ApproveContent.Digest)
		}
	}
	return nil
}

func applyStreamHeaderPatch(sctx *kernel.StreamContext, hook core.HookID, patch *sdk.HookPatch) *core.GatewayError {
	if patch == nil {
		return nil
	}
	reqID := sctx.Request().RequestID()
	if len(patch.SetReqHeaders) > 0 || len(patch.DelReqHeaders) > 0 || patch.LogicalRequest != nil || patch.Target != nil || len(patch.NativeBody) > 0 || len(patch.SetNativeHeaders) > 0 {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, fmt.Sprintf("forbidden patch in %s", hook), false).WithRequestID(reqID)
	}
	if patch.SetRespStatus != nil {
		if err := sctx.SetResponseStatus(*patch.SetRespStatus); err != nil {
			return err
		}
	}
	for k, v := range patch.SetRespHeaders {
		if err := sctx.SetResponseHeader(k, v); err != nil {
			return err
		}
	}
	return nil
}

func rejectForbiddenNonStreamPatch(reqID string, hook core.HookID, patch *sdk.HookPatch) *core.GatewayError {
	if patch == nil {
		return nil
	}
	if len(patch.SetReqHeaders) > 0 || len(patch.DelReqHeaders) > 0 || patch.LogicalRequest != nil || patch.Target != nil || len(patch.NativeBody) > 0 || len(patch.SetNativeHeaders) > 0 || patch.SetRespStatus != nil || len(patch.SetRespHeaders) > 0 {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, fmt.Sprintf("forbidden mutation patch in stream hook %s", hook), false).WithRequestID(reqID)
	}
	return nil
}

func isProtectedReqHeader(key string) bool {
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "authorization", "x-api-key", "proxy-authorization", "x-gateway-pipeline", "x-gateway-entrypoint", "x-gateway-model", "host":
		return true
	}
	return false
}

func toKernelAction(act sdk.Action, reqID string) kernel.Action {
	switch act.Kind {
	case sdk.ActionContinue, "":
		return kernel.Continue()
	case sdk.ActionReject:
		code := core.CodePolicyViolation
		msg := "rejected by worker component"
		retryable := false
		if act.Error != nil {
			if act.Error.Code != "" {
				code = core.ErrorCode(act.Error.Code)
			}
			if act.Error.Message != "" {
				msg = core.RedactSecrets(act.Error.Message)
			}
			retryable = act.Error.Retryable
		}
		return kernel.Reject(core.NewError(code, core.SourceComponent, msg, retryable).WithRequestID(reqID))
	case sdk.ActionRespondLocal:
		if act.LocalResponse == nil {
			return kernel.Reject(core.NewError(core.CodeIllegalAction, core.SourceKernel, "worker RespondLocal missing local_response", false).WithRequestID(reqID))
		}
		lr := act.LocalResponse
		status := lr.StatusCode
		if status <= 0 {
			status = http.StatusOK
		}
		return kernel.RespondLocal(&core.LogicalResponse{
			StatusCode:   status,
			Headers:      lr.Headers.Clone(),
			Model:        lr.Model,
			Content:      lr.Content,
			Reasoning:    lr.Reasoning,
			FinishReason: lr.FinishReason,
			Usage: core.Usage{
				PromptTokens:     lr.Usage.PromptTokens,
				CompletionTokens: lr.Usage.CompletionTokens,
				TotalTokens:      lr.Usage.TotalTokens,
				CachedTokens:     lr.Usage.CachedTokens,
				Estimated:        lr.Usage.Estimated,
				Unknown:          lr.Usage.Unknown,
			},
		})
	case sdk.ActionSuggestRetry:
		return kernel.SuggestRetry(act.Reason)
	case sdk.ActionCancel:
		return kernel.Cancel(act.Reason)
	default:
		return kernel.Reject(core.NewError(core.CodeIllegalAction, core.SourceKernel, fmt.Sprintf("unknown action %q", act.Kind), false).WithRequestID(reqID))
	}
}

func toSDKIdentity(id core.Identity) sdk.Identity {
	return sdk.Identity{
		TenantID:          id.TenantID,
		SubjectID:         id.SubjectID,
		APIKeyID:          id.APIKeyID,
		Role:              string(id.Role),
		GroupIDs:          append([]string(nil), id.GroupIDs...),
		DefaultPipelineID: id.DefaultPipelineID,
		AllowedModels:     append([]string(nil), id.AllowedModels...),
		AllowedChannels:   append([]string(nil), id.AllowedChannels...),
	}
}

func applyLogicalProjectionFromContext(req *sdk.InvokeHookReq, rctx *kernel.RequestContext, mask sdk.FieldMask, logicalRev int64, wireVer uint8) {
	if rctx == nil || req == nil {
		return
	}
	needModel := mask.Has(sdk.FieldLogicalModel)
	needMeta := mask.Has(sdk.FieldLogicalMetadata)
	needBody := mask.Has(sdk.FieldLogicalRequestBody)
	if !needModel && !needMeta && !needBody {
		return
	}
	if !needBody {
		if !needMeta {
			req.LogicalModel = rctx.LogicalModel()
			return
		}
		if model, stream, maxTokens, temp, vext, extra, ok := rctx.LogicalMetadata(); ok {
			req.LogicalModel = model
			req.LogicalRequest = &sdk.LogicalRequest{
				Model: model, Stream: stream, MaxTokens: maxTokens,
				Temperature: temp, VendorExtensions: vext, Extra: extra,
			}
		}
		return
	}
	if wireVer == sdk.WireVersion2 {
		req.LogicalModel = rctx.LogicalModel()
		cached, _, err := rctx.GetOrEncode(kernel.EncodeCacheKey{
			Kind:       "sdk_logical_body",
			Mask:       mask.CanonicalKey(),
			ContentRev: logicalRev,
			WireVer:    wireVer,
		}, func() ([]byte, error) {
			var out []byte
			var merr error
			rctx.ReadLogicalRequest(func(lr *core.LogicalRequest) {
				if lr == nil {
					return
				}
				out, merr = sdk.MarshalPayload(toSDKLogicalReq(lr))
			})
			return out, merr
		})
		if err == nil && len(cached) > 0 {
			req.PreEncodedLogical = cached
			return
		}
	}
	rctx.ReadLogicalRequest(func(lr *core.LogicalRequest) {
		applyLogicalProjection(req, lr, mask)
	})
}

func applyLogicalProjection(req *sdk.InvokeHookReq, lr *core.LogicalRequest, mask sdk.FieldMask) {
	if lr == nil || req == nil {
		return
	}
	if mask.Has(sdk.FieldLogicalModel) || mask.Has(sdk.FieldLogicalMetadata) || mask.Has(sdk.FieldLogicalRequestBody) {
		req.LogicalModel = lr.Model
	}
	if mask.Has(sdk.FieldLogicalRequestBody) {
		req.LogicalRequest = toSDKLogicalReq(lr)
		return
	}
	if mask.Has(sdk.FieldLogicalMetadata) {
		req.LogicalRequest = &sdk.LogicalRequest{
			Model: lr.Model, Stream: lr.Stream, MaxTokens: lr.MaxTokens,
			Temperature: lr.Temperature, VendorExtensions: lr.VendorExtensions, Extra: lr.Extra,
		}
	}
}

func toSDKLogicalReq(lr *core.LogicalRequest) *sdk.LogicalRequest {
	if lr == nil {
		return nil
	}
	msgs := make([]sdk.Message, len(lr.Messages))
	for i, m := range lr.Messages {
		msgs[i] = sdk.Message{Role: m.Role, Content: m.Content, Name: m.Name, ToolCallID: m.ToolCallID}
	}
	return &sdk.LogicalRequest{
		Model: lr.Model, Messages: msgs, Stream: lr.Stream, MaxTokens: lr.MaxTokens,
		Temperature: lr.Temperature, VendorExtensions: lr.VendorExtensions, Extra: lr.Extra,
	}
}

func fromSDKLogicalReq(sr *sdk.LogicalRequest) *core.LogicalRequest {
	if sr == nil {
		return nil
	}
	msgs := make([]core.Message, len(sr.Messages))
	for i, m := range sr.Messages {
		msgs[i] = core.Message{Role: m.Role, Content: m.Content, Name: m.Name, ToolCallID: m.ToolCallID}
	}
	return &core.LogicalRequest{
		Model: sr.Model, Messages: msgs, Stream: sr.Stream, MaxTokens: sr.MaxTokens,
		Temperature: sr.Temperature, VendorExtensions: sr.VendorExtensions, Extra: sr.Extra,
	}
}

func toSDKUsage(u *core.Usage) *sdk.Usage {
	if u == nil {
		return nil
	}
	return &sdk.Usage{
		PromptTokens: u.PromptTokens, CompletionTokens: u.CompletionTokens,
		TotalTokens: u.TotalTokens, CachedTokens: u.CachedTokens,
		Estimated: u.Estimated, Unknown: u.Unknown,
	}
}

func toSDKStreamEvent(ev core.StreamEvent) *sdk.StreamEvent {
	return toSDKStreamEventProjected(ev, true, true)
}

func toSDKStreamEventProjected(ev core.StreamEvent, includeMeta, includeRaw bool) *sdk.StreamEvent {
	out := &sdk.StreamEvent{EventType: ev.EventType}
	if includeMeta {
		out.ID = ev.ID
		out.Model = ev.Model
		out.Content = ev.Content
		out.Reasoning = ev.Reasoning
		out.FinishReason = ev.FinishReason
		out.Usage = toSDKUsage(ev.Usage)
		out.Meta = ev.Meta
	}
	if includeRaw && len(ev.RawData) > 0 {
		out.RawData = append([]byte(nil), ev.RawData...)
	}
	return out
}

func fromSDKStreamEvent(ev sdk.StreamEvent) core.StreamEvent {
	var u *core.Usage
	if ev.Usage != nil {
		u = &core.Usage{
			PromptTokens: ev.Usage.PromptTokens, CompletionTokens: ev.Usage.CompletionTokens,
			TotalTokens: ev.Usage.TotalTokens, CachedTokens: ev.Usage.CachedTokens,
			Estimated: ev.Usage.Estimated, Unknown: ev.Usage.Unknown,
		}
	}
	return core.StreamEvent{
		EventType: ev.EventType, ID: ev.ID, Model: ev.Model, Content: ev.Content,
		Reasoning: ev.Reasoning, FinishReason: ev.FinishReason,
		Usage: u, RawData: append([]byte(nil), ev.RawData...), Meta: ev.Meta,
	}
}
