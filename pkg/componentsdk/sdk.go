package componentsdk

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// ComponentSpec defines a standalone Worker component executable packaged for LLM Gateway v1.2+.
type ComponentSpec struct {
	ID                   string
	Version              string
	Description          string
	Schema               map[string]any
	Services             []string
	RequiredCapabilities []string
	RequiresBefore       []string
	Factory              func(instanceID string, cfg map[string]any) (Component, error)
}

// Component is implemented by independent Worker developers using only pkg/componentsdk.
type Component interface {
	Register(r Registrar)
}

type (
	RequestHookFunc      func(ctx *HookContext) Action
	AttemptHookFunc      func(ctx *HookContext) Action
	UpstreamDataFunc     func(ctx *HookContext, ev StreamEvent) Action
	ResponseHeadersFunc  func(ctx *HookContext) Action
	ResponseDataFunc     func(ctx *HookContext, ev StreamEvent) ([]StreamEvent, Action)
	ResponseEndFunc      func(ctx *HookContext) ([]StreamEvent, Action)
)

// Registrar lets a Component declare its Hook handlers and optional Handler-level field requirements at startup.
type Registrar interface {
	OnRequestHeaders(fn RequestHookFunc)
	OnRequestReady(fn RequestHookFunc)
	BeforeUpstreamAttempt(fn AttemptHookFunc)
	OnUpstreamRequestReady(fn AttemptHookFunc)
	OnUpstreamHeaders(fn AttemptHookFunc)
	OnUpstreamData(fn UpstreamDataFunc)
	OnUpstreamAttemptEnd(fn AttemptHookFunc)
	OnResponseHeaders(fn ResponseHeadersFunc)
	OnResponseData(fn ResponseDataFunc)
	OnResponseEnd(fn ResponseEndFunc)
	OnRequestComplete(fn RequestHookFunc)

	OnRequestHeadersWith(fn RequestHookFunc, opts ...HandlerOption)
	OnRequestReadyWith(fn RequestHookFunc, opts ...HandlerOption)
	BeforeUpstreamAttemptWith(fn AttemptHookFunc, opts ...HandlerOption)
	OnUpstreamRequestReadyWith(fn AttemptHookFunc, opts ...HandlerOption)
	OnUpstreamHeadersWith(fn AttemptHookFunc, opts ...HandlerOption)
	OnUpstreamDataWith(fn UpstreamDataFunc, opts ...HandlerOption)
	OnUpstreamAttemptEndWith(fn AttemptHookFunc, opts ...HandlerOption)
	OnResponseHeadersWith(fn ResponseHeadersFunc, opts ...HandlerOption)
	OnResponseDataWith(fn ResponseDataFunc, opts ...HandlerOption)
	OnResponseEndWith(fn ResponseEndFunc, opts ...HandlerOption)
	OnRequestCompleteWith(fn RequestHookFunc, opts ...HandlerOption)
}

// HookContext gives a Worker handler bounded access to Hook-scoped projection, typed patches, local state,
// Core Services, and v1.4/v1.5 Log / Trace / Metrics / Stats / Scoped State.
type HookContext struct {
	ctx     context.Context
	req     *InvokeHookReq
	patch   HookPatch
	mux     *MuxConn
	wireVer uint8
	state   *stateBucket
	stream  *stateBucket

	Log     *SDKLogger
	Trace   *SDKTracer
	Metrics *SDKMetrics
	Stats   *SDKMetrics
	State   *SDKStateClient
}

func (h *HookContext) Context() context.Context { return h.ctx }
func (h *HookContext) RequestID() string        { return h.req.RequestID }
func (h *HookContext) InstanceID() string       { return h.req.InstanceID }
func (h *HookContext) Generation() uint64       { return h.req.Generation }
func (h *HookContext) AttemptIndex() int        { return h.req.AttemptIndex }
func (h *HookContext) StreamID() string         { return h.req.StreamID }
func (h *HookContext) Hook() HookID             { return h.req.Hook }
func (h *HookContext) Identity() Identity       { return h.req.Identity }
func (h *HookContext) RequestHeaders() http.Header {
	if h.req.RequestHeaders == nil {
		return make(http.Header)
	}
	return h.req.RequestHeaders.Clone()
}
func (h *HookContext) LogicalModel() string {
	if h.req.LogicalModel != "" {
		return h.req.LogicalModel
	}
	if h.req.LogicalRequest != nil {
		return h.req.LogicalRequest.Model
	}
	return ""
}
func (h *HookContext) TraceID() string      { return h.req.TraceID }
func (h *HookContext) InvocationID() string { return h.req.InvocationID }
func (h *HookContext) AttemptID() string    { return h.req.AttemptID }
func (h *HookContext) ElapsedMillis() int64 { return h.req.ElapsedMillis }
func (h *HookContext) LogicalRequest() *LogicalRequest       { return h.req.LogicalRequest }
func (h *HookContext) Target() (*Target, bool)               { return h.req.Target, h.req.Target != nil }
func (h *HookContext) NativeRequest() (*NativeRequestView, bool) { return h.req.NativeRequest, h.req.NativeRequest != nil }
func (h *HookContext) UpstreamHeaders() http.Header          { return h.req.UpstreamHeaders }
func (h *HookContext) AttemptOutcome() string                { return h.req.AttemptOutcome }
func (h *HookContext) AttemptErrorCode() string              { return h.req.AttemptErrorCode }
func (h *HookContext) AttemptUsage() *Usage                  { return h.req.AttemptUsage }
func (h *HookContext) ResponseStatus() int                   { return h.req.ResponseStatus }
func (h *HookContext) ResponseHeaders() http.Header          { return h.req.ResponseHeaders }
func (h *HookContext) Committed() bool                       { return h.req.Committed }
func (h *HookContext) MaxBufferEvents() int                  { return h.req.MaxBufferEvents }
func (h *HookContext) MaxBufferBytes() int                   { return h.req.MaxBufferBytes }
func (h *HookContext) ContentRevisions() (int64, int64)      { return h.req.ContentRevision, h.req.NativeRevision }

// Patch mutations (validated strictly by Master Kernel against SPEC Hook permission matrix).
func (h *HookContext) SetRequestHeader(k, v string) {
	if h.patch.SetReqHeaders == nil {
		h.patch.SetReqHeaders = make(map[string]string)
	}
	h.patch.SetReqHeaders[k] = v
}
func (h *HookContext) DelRequestHeader(k string) {
	h.patch.DelReqHeaders = append(h.patch.DelReqHeaders, k)
}
func (h *HookContext) SetLogicalModel(model string)        { h.patch.SetLogicalModel = model }
func (h *HookContext) SetLogicalRequest(req *LogicalRequest) { h.patch.LogicalRequest = req }
func (h *HookContext) ApproveContent(policyVer, digest string) {
	h.patch.ApproveContent = &ApprovalStamp{PolicyVersion: policyVer, Digest: digest}
}
func (h *HookContext) SetTarget(t Target)          { h.patch.Target = &t }
func (h *HookContext) SetNativeBody(body []byte)   { h.patch.NativeBody = append([]byte(nil), body...) }
func (h *HookContext) SetNativeHeader(k, v string) {
	if h.patch.SetNativeHeaders == nil {
		h.patch.SetNativeHeaders = make(map[string]string)
	}
	h.patch.SetNativeHeaders[k] = v
}
func (h *HookContext) SetResponseStatus(code int) { h.patch.SetRespStatus = &code }
func (h *HookContext) SetResponseHeader(k, v string) {
	if h.patch.SetRespHeaders == nil {
		h.patch.SetRespHeaders = make(map[string]string)
	}
	h.patch.SetRespHeaders[k] = v
}

// Local bounded state isolated per (instance, request) and (instance, stream).
func (h *HookContext) GetRequestState(key string) (any, bool) { return h.state.get(key) }
func (h *HookContext) SetRequestState(key string, v any)      { h.state.set(key, v) }
func (h *HookContext) GetStreamState(key string) (any, bool)  { return h.stream.get(key) }
func (h *HookContext) SetStreamState(key string, v any)       { h.stream.set(key, v) }

// CallApprovedDetector invokes an authorized detector/external service through Master's SafeTransport.
func (h *HookContext) serviceWireVersion() uint8 {
	if h.wireVer == WireVersion2 {
		return WireVersion2
	}
	return WireVersion1
}

func (h *HookContext) CallApprovedDetector(resourceID string, body []byte) (int, []byte, error) {
	if h.mux == nil {
		return 0, nil, fmt.Errorf("ipc mux unavailable")
	}
	ver := h.serviceWireVersion()
	req := ServiceCallReq{
		Service:           "approved_detector_call",
		InstanceID:        h.req.InstanceID,
		RequestID:         h.req.RequestID,
		DeadlineUnixMilli: h.req.DeadlineUnixMilli,
		RecursionDepth:    1,
		ResourceID:        resourceID,
		Body:              body,
	}
	raw, err := EncodeServiceCallReq(ver, req)
	if err != nil {
		return 0, nil, err
	}
	frame, err := h.mux.CallRaw(h.ctx, FrameServiceReq, ver, raw)
	if err != nil {
		return 0, nil, err
	}
	resp, err := DecodeServiceCallResp(frame.Version, frame.Payload)
	if err != nil {
		return 0, nil, err
	}
	if !resp.OK {
		return resp.StatusCode, resp.Body, fmt.Errorf("%s: %s", resp.ErrorCode, resp.Error)
	}
	return resp.StatusCode, resp.Body, nil
}

// IncMetric reports a custom component metric to Master's Core Metrics sink.
func (h *HookContext) IncMetric(name string, labels map[string]string, value float64) {
	if h.mux == nil {
		return
	}
	ver := h.serviceWireVersion()
	raw, err := EncodeServiceCallReq(ver, ServiceCallReq{
		Service:           "inc_metric",
		InstanceID:        h.req.InstanceID,
		RequestID:         h.req.RequestID,
		DeadlineUnixMilli: h.req.DeadlineUnixMilli,
		MetricName:        name,
		Labels:            labels,
		Value:             value,
	})
	if err != nil {
		return
	}
	_, _ = h.mux.CallRaw(h.ctx, FrameServiceReq, ver, raw)
}

// RecordAudit writes a structured event into Master's Audit sink.
func (h *HookContext) RecordAudit(eventType, outcome string, meta map[string]string) {
	if h.mux == nil {
		return
	}
	ver := h.serviceWireVersion()
	raw, err := EncodeServiceCallReq(ver, ServiceCallReq{
		Service:           "record_audit",
		InstanceID:        h.req.InstanceID,
		RequestID:         h.req.RequestID,
		DeadlineUnixMilli: h.req.DeadlineUnixMilli,
		EventType:         eventType,
		Outcome:           outcome,
		Metadata:          meta,
	})
	if err != nil {
		return
	}
	_, _ = h.mux.CallRaw(h.ctx, FrameServiceReq, ver, raw)
}

func Continue() Action { return Action{Kind: ActionContinue} }
func Reject(code, msg string, retryable bool) Action {
	return Action{Kind: ActionReject, Error: &SDKError{Code: code, Message: msg, Retryable: retryable}}
}
func RespondLocal(resp *LogicalResponse) Action {
	return Action{Kind: ActionRespondLocal, LocalResponse: resp}
}
func SuggestRetry(reason string) Action { return Action{Kind: ActionSuggestRetry, Reason: reason} }
func Cancel(reason string) Action       { return Action{Kind: ActionCancel, Reason: reason} }

type stateBucket struct {
	mu   sync.RWMutex
	data map[string]any
}

func newStateBucket() *stateBucket { return &stateBucket{data: make(map[string]any)} }
func (b *stateBucket) get(k string) (any, bool) {
	if b == nil {
		return nil, false
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	v, ok := b.data[k]
	return v, ok
}
func (b *stateBucket) set(k string, v any) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.data[k] = v
}

type registrarImpl struct {
	h01 []RequestHookFunc
	h02 []RequestHookFunc
	h03 []AttemptHookFunc
	h11 []AttemptHookFunc
	h04 []AttemptHookFunc
	h05 []UpstreamDataFunc
	h06 []AttemptHookFunc
	h07 []ResponseHeadersFunc
	h08 []ResponseDataFunc
	h09 []ResponseEndFunc
	h10 []RequestHookFunc

	decls map[HookID]*HandlerFieldDecl
}

func (r *registrarImpl) recordDecl(hook HookID, legacy bool, opts ...HandlerOption) {
	if r.decls == nil {
		r.decls = make(map[HookID]*HandlerFieldDecl)
	}
	d, ok := r.decls[hook]
	if !ok {
		d = &HandlerFieldDecl{Hook: hook, Legacy: legacy}
		r.decls[hook] = d
	}
	if !legacy {
		d.Legacy = false
	}
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
}

func (r *registrarImpl) OnRequestHeaders(fn RequestHookFunc) {
	r.h01 = append(r.h01, fn)
	r.recordDecl(H01OnRequestHeaders, true)
}
func (r *registrarImpl) OnRequestReady(fn RequestHookFunc) {
	r.h02 = append(r.h02, fn)
	r.recordDecl(H02OnRequestReady, true)
}
func (r *registrarImpl) BeforeUpstreamAttempt(fn AttemptHookFunc) {
	r.h03 = append(r.h03, fn)
	r.recordDecl(H03BeforeUpstreamAttempt, true)
}
func (r *registrarImpl) OnUpstreamRequestReady(fn AttemptHookFunc) {
	r.h11 = append(r.h11, fn)
	r.recordDecl(H11OnUpstreamRequestReady, true)
}
func (r *registrarImpl) OnUpstreamHeaders(fn AttemptHookFunc) {
	r.h04 = append(r.h04, fn)
	r.recordDecl(H04OnUpstreamHeaders, true)
}
func (r *registrarImpl) OnUpstreamData(fn UpstreamDataFunc) {
	r.h05 = append(r.h05, fn)
	r.recordDecl(H05OnUpstreamData, true)
}
func (r *registrarImpl) OnUpstreamAttemptEnd(fn AttemptHookFunc) {
	r.h06 = append(r.h06, fn)
	r.recordDecl(H06OnUpstreamAttemptEnd, true)
}
func (r *registrarImpl) OnResponseHeaders(fn ResponseHeadersFunc) {
	r.h07 = append(r.h07, fn)
	r.recordDecl(H07OnResponseHeaders, true)
}
func (r *registrarImpl) OnResponseData(fn ResponseDataFunc) {
	r.h08 = append(r.h08, fn)
	r.recordDecl(H08OnResponseData, true)
}
func (r *registrarImpl) OnResponseEnd(fn ResponseEndFunc) {
	r.h09 = append(r.h09, fn)
	r.recordDecl(H09OnResponseEnd, true)
}
func (r *registrarImpl) OnRequestComplete(fn RequestHookFunc) {
	r.h10 = append(r.h10, fn)
	r.recordDecl(H10OnRequestComplete, true)
}

func (r *registrarImpl) OnRequestHeadersWith(fn RequestHookFunc, opts ...HandlerOption) {
	r.h01 = append(r.h01, fn)
	r.recordDecl(H01OnRequestHeaders, false, opts...)
}
func (r *registrarImpl) OnRequestReadyWith(fn RequestHookFunc, opts ...HandlerOption) {
	r.h02 = append(r.h02, fn)
	r.recordDecl(H02OnRequestReady, false, opts...)
}
func (r *registrarImpl) BeforeUpstreamAttemptWith(fn AttemptHookFunc, opts ...HandlerOption) {
	r.h03 = append(r.h03, fn)
	r.recordDecl(H03BeforeUpstreamAttempt, false, opts...)
}
func (r *registrarImpl) OnUpstreamRequestReadyWith(fn AttemptHookFunc, opts ...HandlerOption) {
	r.h11 = append(r.h11, fn)
	r.recordDecl(H11OnUpstreamRequestReady, false, opts...)
}
func (r *registrarImpl) OnUpstreamHeadersWith(fn AttemptHookFunc, opts ...HandlerOption) {
	r.h04 = append(r.h04, fn)
	r.recordDecl(H04OnUpstreamHeaders, false, opts...)
}
func (r *registrarImpl) OnUpstreamDataWith(fn UpstreamDataFunc, opts ...HandlerOption) {
	r.h05 = append(r.h05, fn)
	r.recordDecl(H05OnUpstreamData, false, opts...)
}
func (r *registrarImpl) OnUpstreamAttemptEndWith(fn AttemptHookFunc, opts ...HandlerOption) {
	r.h06 = append(r.h06, fn)
	r.recordDecl(H06OnUpstreamAttemptEnd, false, opts...)
}
func (r *registrarImpl) OnResponseHeadersWith(fn ResponseHeadersFunc, opts ...HandlerOption) {
	r.h07 = append(r.h07, fn)
	r.recordDecl(H07OnResponseHeaders, false, opts...)
}
func (r *registrarImpl) OnResponseDataWith(fn ResponseDataFunc, opts ...HandlerOption) {
	r.h08 = append(r.h08, fn)
	r.recordDecl(H08OnResponseData, false, opts...)
}
func (r *registrarImpl) OnResponseEndWith(fn ResponseEndFunc, opts ...HandlerOption) {
	r.h09 = append(r.h09, fn)
	r.recordDecl(H09OnResponseEnd, false, opts...)
}
func (r *registrarImpl) OnRequestCompleteWith(fn RequestHookFunc, opts ...HandlerOption) {
	r.h10 = append(r.h10, fn)
	r.recordDecl(H10OnRequestComplete, false, opts...)
}

func (r *registrarImpl) handlerSpecs() []HandlerFieldDecl {
	hooks := r.hooks()
	out := make([]HandlerFieldDecl, 0, len(hooks))
	for _, h := range hooks {
		if d, ok := r.decls[h]; ok {
			cp := HandlerFieldDecl{
				Hook:           d.Hook,
				RequiredFields: append([]FieldID(nil), d.RequiredFields...),
				OptionalFields: append([]FieldID(nil), d.OptionalFields...),
				Legacy:         d.Legacy,
			}
			out = append(out, cp)
		} else {
			out = append(out, HandlerFieldDecl{Hook: h, Legacy: true})
		}
	}
	return out
}

func (r *registrarImpl) hooks() []HookID {
	var out []HookID
	if len(r.h01) > 0 {
		out = append(out, H01OnRequestHeaders)
	}
	if len(r.h02) > 0 {
		out = append(out, H02OnRequestReady)
	}
	if len(r.h03) > 0 {
		out = append(out, H03BeforeUpstreamAttempt)
	}
	if len(r.h11) > 0 {
		out = append(out, H11OnUpstreamRequestReady)
	}
	if len(r.h04) > 0 {
		out = append(out, H04OnUpstreamHeaders)
	}
	if len(r.h05) > 0 {
		out = append(out, H05OnUpstreamData)
	}
	if len(r.h06) > 0 {
		out = append(out, H06OnUpstreamAttemptEnd)
	}
	if len(r.h07) > 0 {
		out = append(out, H07OnResponseHeaders)
	}
	if len(r.h08) > 0 {
		out = append(out, H08OnResponseData)
	}
	if len(r.h09) > 0 {
		out = append(out, H09OnResponseEnd)
	}
	if len(r.h10) > 0 {
		out = append(out, H10OnRequestComplete)
	}
	return out
}

type workerInstance struct {
	id         string
	generation uint64
	comp       Component
	reg        *registrarImpl
}

type workerServer struct {
	spec         ComponentSpec
	probeHooks   []HookID
	handlerSpecs []HandlerFieldDecl
	forcedProto  string
	wireVer      atomic.Uint32

	mu         sync.RWMutex
	instances  map[string]*workerInstance
	reqStates  map[string]*stateBucket
	strStates  map[string]*stateBucket
	callsMu    sync.Mutex
	activeCall map[uint64]context.CancelFunc
	inflight   atomic.Int64
	mux        *MuxConn
	telemetry  *telemetryCollector
	shutdownCh chan struct{}
	once       sync.Once
}

func newWorkerServer(spec ComponentSpec, probeHooks []HookID, specs []HandlerFieldDecl, forcedProto string) *workerServer {
	ws := &workerServer{
		spec:         spec,
		probeHooks:   probeHooks,
		handlerSpecs: specs,
		forcedProto:  forcedProto,
		instances:    make(map[string]*workerInstance),
		reqStates:    make(map[string]*stateBucket),
		strStates:    make(map[string]*stateBucket),
		activeCall:   make(map[uint64]context.CancelFunc),
		shutdownCh:   make(chan struct{}),
	}
	ws.wireVer.Store(uint32(WireVersion1))
	ws.telemetry = newTelemetryCollector(func() *MuxConn { return ws.mux }, func() uint8 { return uint8(ws.wireVer.Load()) })
	return ws
}

func (ws *workerServer) negotiateProtocol(req HandshakeReq) (string, error) {
	masterSet := make(map[string]bool)
	for _, p := range req.SupportedProtocols {
		if p != "" {
			masterSet[p] = true
		}
	}
	if req.ProtocolVersion != "" {
		masterSet[req.ProtocolVersion] = true
	}

	var workerOrder []string
	if ws.forcedProto == SDKProtocolVersion {
		workerOrder = []string{SDKProtocolVersion}
	} else {
		workerOrder = []string{SDKProtocolV2, SDKProtocolVersion}
	}
	for _, p := range workerOrder {
		if masterSet[p] {
			return p, nil
		}
	}
	return "", fmt.Errorf("protocol mismatch: master=%v (primary=%s) forced_worker=%q", req.SupportedProtocols, req.ProtocolVersion, ws.forcedProto)
}

func (ws *workerServer) instanceKey(id string, gen uint64) string {
	return fmt.Sprintf("%s#%d", id, gen)
}

func (ws *workerServer) getOrCreateReqState(instKey, reqID string) *stateBucket {
	k := instKey + "|" + reqID
	ws.mu.Lock()
	defer ws.mu.Unlock()
	b, ok := ws.reqStates[k]
	if !ok {
		if len(ws.reqStates) > 16384 {
			// Bounded cap eviction in case H10 missed during extreme churn
			for oldK := range ws.reqStates {
				delete(ws.reqStates, oldK)
				break
			}
		}
		b = newStateBucket()
		ws.reqStates[k] = b
	}
	return b
}

func (ws *workerServer) getOrCreateStreamState(instKey, streamID string) *stateBucket {
	if streamID == "" {
		return nil
	}
	k := instKey + "|" + streamID
	ws.mu.Lock()
	defer ws.mu.Unlock()
	b, ok := ws.strStates[k]
	if !ok {
		if len(ws.strStates) > 16384 {
			for oldK := range ws.strStates {
				delete(ws.strStates, oldK)
				break
			}
		}
		b = newStateBucket()
		ws.strStates[k] = b
	}
	return b
}

func (ws *workerServer) cleanupStates(instKey, reqID, streamID string) {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	if reqID != "" {
		delete(ws.reqStates, instKey+"|"+reqID)
	}
	if streamID != "" {
		delete(ws.strStates, instKey+"|"+streamID)
	}
}

func (ws *workerServer) handleFrame(_ context.Context, frame Frame) (Frame, bool, error) {
	switch frame.Type {
	case FrameHandshakeReq:
		var req HandshakeReq
		_ = UnmarshalPayload(frame.Payload, &req)
		negotiated, nerr := ws.negotiateProtocol(req)
		if nerr != nil {
			return Frame{}, false, nerr
		}
		ws.wireVer.Store(uint32(WireVersionForProtocol(negotiated)))
		resp := HandshakeResp{
			ComponentID:          ws.spec.ID,
			Version:              ws.spec.Version,
			ProtocolVersion:      negotiated,
			Description:          ws.spec.Description,
			Hooks:                ws.probeHooks,
			HandlerSpecs:         append([]HandlerFieldDecl(nil), ws.handlerSpecs...),
			Services:             append([]string(nil), ws.spec.Services...),
			RequiredCapabilities: append([]string(nil), ws.spec.RequiredCapabilities...),
			RequiresBefore:       append([]string(nil), ws.spec.RequiresBefore...),
			Schema:               ws.spec.Schema,
			PID:                  os.Getpid(),
		}
		b, _ := MarshalPayload(resp)
		return Frame{Type: FrameHandshakeResp, Payload: b}, true, nil

	case FrameHealthReq:
		ws.mu.RLock()
		nInst := len(ws.instances)
		ws.mu.RUnlock()
		resp := HealthResp{
			OK:              true,
			PID:             os.Getpid(),
			ActiveInstances: nInst,
			InflightCalls:   int(ws.inflight.Load()),
		}
		b, _ := MarshalPayload(resp)
		return Frame{Type: FrameHealthResp, Payload: b}, true, nil

	case FrameConfigureReq:
		var req ConfigureInstanceReq
		if err := UnmarshalPayload(frame.Payload, &req); err != nil {
			b, _ := MarshalPayload(ConfigureInstanceResp{OK: false, Error: err.Error()})
			return Frame{Type: FrameConfigureResp, Payload: b}, true, nil
		}
		comp, err := ws.spec.Factory(req.InstanceID, req.Config)
		if err != nil {
			b, _ := MarshalPayload(ConfigureInstanceResp{OK: false, Error: err.Error()})
			return Frame{Type: FrameConfigureResp, Payload: b}, true, nil
		}
		reg := &registrarImpl{}
		comp.Register(reg)

		ws.mu.Lock()
		ws.instances[ws.instanceKey(req.InstanceID, req.Generation)] = &workerInstance{
			id: req.InstanceID, generation: req.Generation, comp: comp, reg: reg,
		}
		ws.mu.Unlock()
		b, _ := MarshalPayload(ConfigureInstanceResp{OK: true})
		return Frame{Type: FrameConfigureResp, Payload: b}, true, nil

	case FrameReleaseReq:
		var req ReleaseInstanceReq
		_ = UnmarshalPayload(frame.Payload, &req)
		ws.mu.Lock()
		delete(ws.instances, ws.instanceKey(req.InstanceID, req.Generation))
		ws.mu.Unlock()
		b, _ := MarshalPayload(ReleaseInstanceResp{OK: true})
		return Frame{Type: FrameReleaseResp, Payload: b}, true, nil

	case FrameCancel:
		var msg CancelCallMsg
		_ = UnmarshalPayload(frame.Payload, &msg)
		ws.callsMu.Lock()
		cancel := ws.activeCall[msg.TargetCallID]
		ws.callsMu.Unlock()
		if cancel != nil {
			cancel()
		}
		return Frame{}, false, nil

	case FrameShutdownReq:
		if ws.telemetry != nil {
			ws.telemetry.Drain(sdkDrainTimeout)
		}
		b, _ := MarshalPayload(ShutdownResp{OK: true})
		ws.once.Do(func() { close(ws.shutdownCh) })
		return Frame{Type: FrameShutdownResp, Payload: b}, true, nil

	case FrameHookReq:
		ws.inflight.Add(1)
		defer ws.inflight.Add(-1)

		wireVer := uint8(ws.wireVer.Load())
		if frame.Version != 0 {
			wireVer = frame.Version
		}
		req, decErr := DecodeInvokeHookReq(frame.Version, frame.Payload)
		if decErr != nil {
			resp := InvokeHookResp{Action: Reject("INVALID_IPC_PAYLOAD", decErr.Error(), false)}
			b, _ := EncodeInvokeHookResp(wireVer, resp)
			return Frame{Type: FrameHookResp, Version: wireVer, Payload: b}, true, nil
		}

		ikey := ws.instanceKey(req.InstanceID, req.Generation)
		ws.mu.RLock()
		inst := ws.instances[ikey]
		ws.mu.RUnlock()
		if inst == nil {
			resp := InvokeHookResp{Action: Reject("INSTANCE_NOT_FOUND", fmt.Sprintf("instance %q gen %d not configured", req.InstanceID, req.Generation), false)}
			b, _ := EncodeInvokeHookResp(wireVer, resp)
			return Frame{Type: FrameHookResp, Version: wireVer, Payload: b}, true, nil
		}

		cctx := context.Background()
		var cancel context.CancelFunc
		if req.DeadlineUnixMilli > 0 {
			dl := time.UnixMilli(req.DeadlineUnixMilli)
			cctx, cancel = context.WithDeadline(cctx, dl)
		} else {
			cctx, cancel = context.WithCancel(cctx)
		}
		ws.callsMu.Lock()
		ws.activeCall[frame.CallID] = cancel
		ws.callsMu.Unlock()
		defer func() {
			cancel()
			ws.callsMu.Lock()
			delete(ws.activeCall, frame.CallID)
			ws.callsMu.Unlock()
		}()

		hWireVer := uint8(ws.wireVer.Load())
		metClient := &SDKMetrics{
			tc:          ws.telemetry,
			instanceID:  req.InstanceID,
			tenantScope: req.Identity.TenantID,
			candidate:   req.Candidate,
		}
		hctx := &HookContext{
			ctx:     cctx,
			req:     &req,
			mux:     ws.mux,
			wireVer: hWireVer,
			state:   ws.getOrCreateReqState(ikey, req.RequestID),
			stream:  ws.getOrCreateStreamState(ikey, req.StreamID),
			Log: &SDKLogger{
				tc:           ws.telemetry,
				reqID:        req.RequestID,
				traceID:      req.TraceID,
				invocationID: req.InvocationID,
				attemptID:    req.AttemptID,
				instanceID:   req.InstanceID,
				candidate:    req.Candidate,
			},
			Trace: &SDKTracer{
				tc:           ws.telemetry,
				reqID:        req.RequestID,
				traceID:      req.TraceID,
				invocationID: req.InvocationID,
				attemptID:    req.AttemptID,
				instanceID:   req.InstanceID,
				parentSpanID: req.ParentSpanID,
			},
			Metrics: metClient,
			Stats:   metClient,
			State: &SDKStateClient{
				ctx:        cctx,
				mux:        ws.mux,
				wireVer:    hWireVer,
				instanceID: req.InstanceID,
				requestID:  req.RequestID,
				tenantID:   req.Identity.TenantID,
			},
		}
		act := ws.dispatchHook(inst, hctx, &req)
		if req.Hook == H10OnRequestComplete {
			ws.cleanupStates(ikey, req.RequestID, req.StreamID)
		} else if req.Hook == H09OnResponseEnd {
			ws.cleanupStates(ikey, "", req.StreamID)
		}

		outVer := uint8(ws.wireVer.Load())
		resp := InvokeHookResp{Action: act, Patch: &hctx.patch}
		b, encErr := EncodeInvokeHookResp(outVer, resp)
		if encErr != nil {
			errResp := InvokeHookResp{Action: Reject("IPC_ENCODE_ERROR", encErr.Error(), false)}
			b, _ = EncodeInvokeHookResp(outVer, errResp)
		}
		return Frame{Type: FrameHookResp, Version: outVer, Payload: b}, true, nil

	default:
		return Frame{}, false, fmt.Errorf("unknown frame type %d", frame.Type)
	}
}

func (ws *workerServer) dispatchHook(inst *workerInstance, hctx *HookContext, req *InvokeHookReq) Action {
	switch req.Hook {
	case H01OnRequestHeaders:
		for _, fn := range inst.reg.h01 {
			if act := fn(hctx); act.Kind != ActionContinue {
				return act
			}
		}
	case H02OnRequestReady:
		for _, fn := range inst.reg.h02 {
			if act := fn(hctx); act.Kind != ActionContinue {
				return act
			}
		}
	case H03BeforeUpstreamAttempt:
		for _, fn := range inst.reg.h03 {
			if act := fn(hctx); act.Kind != ActionContinue {
				return act
			}
		}
	case H11OnUpstreamRequestReady:
		for _, fn := range inst.reg.h11 {
			if act := fn(hctx); act.Kind != ActionContinue {
				return act
			}
		}
	case H04OnUpstreamHeaders:
		for _, fn := range inst.reg.h04 {
			if act := fn(hctx); act.Kind != ActionContinue {
				return act
			}
		}
	case H05OnUpstreamData:
		ev := StreamEvent{}
		if req.UpstreamEvent != nil {
			ev = *req.UpstreamEvent
		}
		for _, fn := range inst.reg.h05 {
			if act := fn(hctx, ev); act.Kind != ActionContinue {
				return act
			}
		}
	case H06OnUpstreamAttemptEnd:
		for _, fn := range inst.reg.h06 {
			if act := fn(hctx); act.Kind != ActionContinue {
				return act
			}
		}
	case H07OnResponseHeaders:
		for _, fn := range inst.reg.h07 {
			if act := fn(hctx); act.Kind != ActionContinue {
				return act
			}
		}
	case H08OnResponseData:
		cur := make([]StreamEvent, 0, 1)
		if req.StreamEvent != nil {
			cur = append(cur, *req.StreamEvent)
		}
		for _, fn := range inst.reg.h08 {
			next := make([]StreamEvent, 0, len(cur))
			for _, item := range cur {
				out, act := fn(hctx, item)
				if len(out) > 0 {
					next = append(next, out...)
				}
				if act.Kind != ActionContinue {
					hctx.patch.OutputEvents = next
					hctx.patch.EmitEventsSet = true
					return act
				}
			}
			cur = next
		}
		hctx.patch.OutputEvents = cur
		hctx.patch.EmitEventsSet = true
	case H09OnResponseEnd:
		var emitted []StreamEvent
		for _, fn := range inst.reg.h09 {
			out, act := fn(hctx)
			if len(out) > 0 {
				emitted = append(emitted, out...)
			}
			if act.Kind != ActionContinue {
				hctx.patch.OutputEvents = emitted
				hctx.patch.EmitEventsSet = true
				return act
			}
		}
		hctx.patch.OutputEvents = emitted
		hctx.patch.EmitEventsSet = true
	case H10OnRequestComplete:
		for _, fn := range inst.reg.h10 {
			if act := fn(hctx); act.Kind != ActionContinue {
				return act
			}
		}
	default:
		return Reject("UNKNOWN_HOOK", fmt.Sprintf("unsupported hook %q", req.Hook), false)
	}
	return Continue()
}

// Serve runs the standalone Worker process connecting over UDS to Gateway Master.
func Serve(spec ComponentSpec) {
	socketPath := flag.String("socket", "", "Unix domain socket path managed by Gateway Master")
	protocol := flag.String("protocol", SDKProtocolV2, "Expected SDK IPC protocol version")
	flag.Parse()

	if *socketPath == "" {
		log.Fatalf("componentsdk: --socket flag is required")
	}
	if *protocol != SDKProtocolVersion && *protocol != SDKProtocolV2 {
		log.Fatalf("componentsdk: unsupported protocol version %q (supported %q, %q)", *protocol, SDKProtocolVersion, SDKProtocolV2)
	}
	if spec.Factory == nil {
		log.Fatalf("componentsdk: ComponentSpec.Factory is required")
	}

	probeCfg := buildProbeConfig(spec.Schema)
	probeComp, err := spec.Factory("_probe", probeCfg)
	if err != nil {
		log.Fatalf("componentsdk: factory probe failed: %v", err)
	}
	probeReg := &registrarImpl{}
	probeComp.Register(probeReg)
	probeHooks := probeReg.hooks()
	probeSpecs := probeReg.handlerSpecs()

	conn, err := net.DialTimeout("unix", *socketPath, 5*time.Second)
	if err != nil {
		log.Fatalf("componentsdk: dial unix socket %s: %v", *socketPath, err)
	}
	ws := newWorkerServer(spec, probeHooks, probeSpecs, *protocol)
	mux := NewMuxConn(conn, ws.handleFrame)
	ws.mux = mux

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)

	select {
	case <-sig:
		if ws.telemetry != nil {
			ws.telemetry.Drain(sdkDrainTimeout)
		}
	case <-ws.shutdownCh:
	case <-mux.Done():
	}
	_ = mux.Close()
}

func buildProbeConfig(schema map[string]any) map[string]any {
	out := make(map[string]any)
	if schema == nil {
		return out
	}
	props, _ := schema["properties"].(map[string]any)
	for name, rawProp := range props {
		prop, ok := rawProp.(map[string]any)
		if !ok {
			continue
		}
		if def, hasDef := prop["default"]; hasDef {
			out[name] = def
			continue
		}
		if enumVals, hasEnum := prop["enum"].([]any); hasEnum && len(enumVals) > 0 {
			out[name] = enumVals[0]
			continue
		}
		if enumStrs, hasEnum := prop["enum"].([]string); hasEnum && len(enumStrs) > 0 {
			out[name] = enumStrs[0]
			continue
		}
		typ, _ := prop["type"].(string)
		switch typ {
		case "string":
			out[name] = "probe"
		case "integer":
			if m, ok := prop["minimum"].(float64); ok {
				out[name] = int(m)
			} else if mi, ok := prop["minimum"].(int); ok {
				out[name] = mi
			} else {
				out[name] = 1
			}
		case "number":
			if m, ok := prop["minimum"].(float64); ok {
				out[name] = m
			} else {
				out[name] = 1.0
			}
		case "boolean":
			out[name] = true
		case "array":
			out[name] = []any{}
		case "object":
			out[name] = map[string]any{}
		}
	}
	return out
}
