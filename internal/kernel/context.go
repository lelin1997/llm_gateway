package kernel

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/telemetry"
)

const (
	encodeCacheMaxEntries   = 16
	encodeCacheMaxTotalBytes = 8 << 20
	encodeCacheMaxSingleBytes = 4 << 20
)

// EncodeCacheKey scopes per-request cached serialized bytes to exact field mask, content revisions, and wire protocol version.
type EncodeCacheKey struct {
	Kind         string
	Mask         uint32
	ContentRev   int64
	NativeRev    int64
	AttemptIndex int
	WireVer      uint8
}

// EncodeCacheStats tracks bounded request-scoped encoding reuse metrics.
type EncodeCacheStats struct {
	MarshalCount int64
	CacheHits    int64
	CacheMisses  int64
	Evictions    int64
	EncodedBytes int64
	ActiveBytes  int64
}

// RequestContext holds isolated per-request state, immutable trusted metadata, and revision stamps.
type RequestContext struct {
	mu              sync.RWMutex
	ctx             context.Context
	cancelFn        context.CancelCauseFunc
	requestID       string
	traceID         string
	snapshotVersion string
	pipelineID      string
	snap            *Snapshot
	startedAt       time.Time
	firstByteMs     atomic.Int64
	attemptsCount   atomic.Int32
	lastChannel     string
	identity        core.Identity

	currentHook core.HookID

	reqHeaders http.Header
	logicalReq *core.LogicalRequest

	contentRevision       int64
	nativeContentRevision int64
	approvedContentRev    int64
	approvedNativeRev     int64
	approvedPolicyVersion string
	approvedContentHash   string

	compState map[string]map[string]any

	encodeMu          sync.Mutex
	encodeCacheDis    bool
	encodeCache       map[EncodeCacheKey][]byte
	encodeOrder       []EncodeCacheKey
	encodeActiveBytes int64
	encodeStats       EncodeCacheStats

	hookTrace []HookExecutionRecord
	finalErr  *core.GatewayError
	usage     core.Usage
}

// HookExecutionRecord captures actual Hook invocations for observability and tests.
type HookExecutionRecord struct {
	Hook           core.HookID `json:"hook"`
	InstanceID     string      `json:"instance_id"`
	Action         ActionKind  `json:"action"`
	AttemptIndex   int         `json:"attempt_index,omitempty"`
	DurationMicros int64       `json:"duration_micros,omitempty"`
}

func newRequestContext(ctx context.Context, reqID, snapVersion, pipelineID string, id core.Identity, headers http.Header) *RequestContext {
	cctx, cancel := context.WithCancelCause(ctx)
	return &RequestContext{
		ctx:             cctx,
		cancelFn:        cancel,
		requestID:       reqID,
		traceID:         "tr-" + reqID,
		snapshotVersion: snapVersion,
		pipelineID:      pipelineID,
		startedAt:       time.Now(),
		identity:        id.Clone(),
		reqHeaders:      headers.Clone(),
		compState:       make(map[string]map[string]any),
	}
}

func (r *RequestContext) TraceID() string {
	return r.traceID
}

func (r *RequestContext) MarkFirstByte() {
	if r == nil || r.startedAt.IsZero() {
		return
	}
	ms := time.Since(r.startedAt).Milliseconds()
	if ms < 0 {
		ms = 0
	}
	r.firstByteMs.CompareAndSwap(0, ms)
}

func (r *RequestContext) recordAttemptMeta(channel string) {
	r.attemptsCount.Add(1)
	if channel != "" {
		r.mu.Lock()
		r.lastChannel = channel
		r.mu.Unlock()
	}
}

func (r *RequestContext) Context() context.Context {
	return r.ctx
}

func (r *RequestContext) RequestID() string {
	return r.requestID
}

func (r *RequestContext) SnapshotVersion() string {
	return r.snapshotVersion
}

func (r *RequestContext) Snapshot() *Snapshot {
	return r.snap
}

func (r *RequestContext) ElapsedMillis() int64 {
	if r.startedAt.IsZero() {
		return 0
	}
	return time.Since(r.startedAt).Milliseconds()
}

func (r *RequestContext) setSnapshot(s *Snapshot) {
	r.snap = s
}

func (r *RequestContext) PipelineID() string {
	return r.pipelineID
}

// Identity returns a deep copy of the trusted bound identity (immutable).
func (r *RequestContext) Identity() core.Identity {
	return r.identity.Clone()
}

func (r *RequestContext) CurrentHook() core.HookID {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.currentHook
}

func (r *RequestContext) setCurrentHook(h core.HookID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.currentHook = h
}

// Cancel triggers cooperative cancellation for the entire request.
func (r *RequestContext) Cancel(reason string) {
	if r.cancelFn != nil {
		r.cancelFn(core.NewError(core.CodeRequestCanceled, core.SourceKernel, reason, false).WithRequestID(r.requestID))
	}
	r.ClearEncodeCache()
}

// RequestHeaders returns a sanitized copy of client request headers (credentials stripped).
func (r *RequestContext) RequestHeaders() http.Header {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return core.RedactHeaders(r.reqHeaders)
}

// SetRequestHeader modifies non-sensitive headers strictly during H01.
func (r *RequestContext) SetRequestHeader(key, val string) *core.GatewayError {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.currentHook != core.H01OnRequestHeaders {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, "request headers may only be modified in H01", false).WithRequestID(r.requestID)
	}
	if isImmutableRequestHeader(key) {
		return core.NewError(core.CodeImmutableField, core.SourceKernel, "cannot modify immutable authentication/routing header", false).WithRequestID(r.requestID)
	}
	r.reqHeaders.Set(key, val)
	return nil
}

// DelRequestHeader deletes non-sensitive headers strictly during H01.
func (r *RequestContext) DelRequestHeader(key string) *core.GatewayError {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.currentHook != core.H01OnRequestHeaders {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, "request headers may only be modified in H01", false).WithRequestID(r.requestID)
	}
	if isImmutableRequestHeader(key) {
		return core.NewError(core.CodeImmutableField, core.SourceKernel, "cannot delete immutable authentication/routing header", false).WithRequestID(r.requestID)
	}
	r.reqHeaders.Del(key)
	return nil
}

func isImmutableRequestHeader(key string) bool {
	lk := strings.ToLower(strings.TrimSpace(key))
	switch lk {
	case "authorization", "x-api-key", "proxy-authorization", "x-gateway-pipeline", "x-gateway-entrypoint", "x-gateway-model", "host":
		return true
	}
	return false
}

// LogicalRequest returns a deep copy of the parsed logical request.
func (r *RequestContext) LogicalRequest() *core.LogicalRequest {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.logicalReq.Clone()
}

// LogicalModel returns only the model name without cloning messages or extra payloads.
func (r *RequestContext) LogicalModel() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.logicalReq == nil {
		return ""
	}
	return r.logicalReq.Model
}

// LogicalMetadata returns lightweight logical request metadata without cloning Messages.
func (r *RequestContext) LogicalMetadata() (model string, stream bool, maxTokens int, temp *float64, vendorExt map[string]any, extra map[string]any, ok bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.logicalReq == nil {
		return "", false, 0, nil, nil, nil, false
	}
	lr := r.logicalReq
	var tp *float64
	if lr.Temperature != nil {
		v := *lr.Temperature
		tp = &v
	}
	if len(lr.VendorExtensions) > 0 {
		vendorExt = make(map[string]any, len(lr.VendorExtensions))
		for k, v := range lr.VendorExtensions {
			vendorExt[k] = v
		}
	}
	if len(lr.Extra) > 0 {
		extra = make(map[string]any, len(lr.Extra))
		for k, v := range lr.Extra {
			extra[k] = v
		}
	}
	return lr.Model, lr.Stream, lr.MaxTokens, tp, vendorExt, extra, true
}

// ReadLogicalRequest passes the read-only internal LogicalRequest to fn under RLock (zero clone).
// Callers must NOT retain or mutate the passed pointer or its nested slices/maps.
func (r *RequestContext) ReadLogicalRequest(fn func(lr *core.LogicalRequest)) {
	if fn == nil {
		return
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	fn(r.logicalReq)
}

func (r *RequestContext) setLogicalRequestInitial(req *core.LogicalRequest) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logicalReq = req.Clone()
	r.contentRevision++
}

// SetLogicalModel updates ONLY the logical model in H02 without cloning Messages,
// while still incrementing contentRevision and invalidating prior content guard approvals.
func (r *RequestContext) SetLogicalModel(model string) *core.GatewayError {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.currentHook != core.H02OnRequestReady {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, "logical model may only be modified in H02", false).WithRequestID(r.requestID)
	}
	if strings.TrimSpace(model) == "" {
		return core.NewError(core.CodeInvalidRequest, core.SourceComponent, "cannot set empty logical model", false).WithRequestID(r.requestID)
	}
	if r.logicalReq == nil {
		return core.NewError(core.CodeInvalidRequest, core.SourceKernel, "logical request missing", false).WithRequestID(r.requestID)
	}
	r.logicalReq.Model = strings.TrimSpace(model)
	r.contentRevision++
	r.approvedContentRev = 0
	r.approvedPolicyVersion = ""
	r.approvedContentHash = ""
	return nil
}

// SetLogicalRequest updates the logical request in H02 and invalidates prior content approvals.
func (r *RequestContext) SetLogicalRequest(req *core.LogicalRequest) *core.GatewayError {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.currentHook != core.H02OnRequestReady {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, "logical request may only be modified in H02", false).WithRequestID(r.requestID)
	}
	if req == nil {
		return core.NewError(core.CodeInvalidRequest, core.SourceComponent, "cannot set nil logical request", false).WithRequestID(r.requestID)
	}
	r.logicalReq = req.Clone()
	r.contentRevision++
	// Invalidate previous content guard approval whenever logical content changes.
	r.approvedContentRev = 0
	r.approvedPolicyVersion = ""
	r.approvedContentHash = ""
	return nil
}

// ClearEncodeCache releases request-scoped cached serialized slices immediately (called on H10 / Cancel).
func (r *RequestContext) ClearEncodeCache() {
	r.encodeMu.Lock()
	r.encodeCache = nil
	r.encodeOrder = nil
	r.encodeActiveBytes = 0
	r.encodeStats.ActiveBytes = 0
	r.encodeMu.Unlock()
}

// SetEncodeCacheDisabled disables reuse caching on this request (for benchmark ablation).
func (r *RequestContext) SetEncodeCacheDisabled(disabled bool) {
	r.encodeMu.Lock()
	r.encodeCacheDis = disabled
	if disabled {
		r.encodeCache = nil
		r.encodeOrder = nil
		r.encodeActiveBytes = 0
		r.encodeStats.ActiveBytes = 0
	}
	r.encodeMu.Unlock()
}

// EncodeStats returns a snapshot of request-scoped encoding reuse counters.
func (r *RequestContext) EncodeStats() EncodeCacheStats {
	r.encodeMu.Lock()
	defer r.encodeMu.Unlock()
	return r.encodeStats
}

// GetOrEncode returns cached immutable encoded bytes for key, or computes and caches them under bounded limits.
func (r *RequestContext) GetOrEncode(key EncodeCacheKey, build func() ([]byte, error)) ([]byte, bool, error) {
	r.encodeMu.Lock()
	if !r.encodeCacheDis && r.encodeCache != nil {
		if b, ok := r.encodeCache[key]; ok {
			r.encodeStats.CacheHits++
			r.encodeMu.Unlock()
			return b, true, nil
		}
	}
	disabled := r.encodeCacheDis
	r.encodeStats.CacheMisses++
	r.encodeMu.Unlock()

	if build == nil {
		return nil, false, nil
	}
	raw, err := build()
	if err != nil {
		return nil, false, err
	}

	r.encodeMu.Lock()
	defer r.encodeMu.Unlock()
	r.encodeStats.MarshalCount++
	r.encodeStats.EncodedBytes += int64(len(raw))
	if disabled || r.encodeCacheDis || len(raw) > encodeCacheMaxSingleBytes {
		return raw, false, nil
	}
	if r.encodeCache == nil {
		r.encodeCache = make(map[EncodeCacheKey][]byte, 4)
	}
	if existing, ok := r.encodeCache[key]; ok {
		r.encodeStats.CacheHits++
		return existing, true, nil
	}
	for (len(r.encodeCache) >= encodeCacheMaxEntries || r.encodeActiveBytes+int64(len(raw)) > encodeCacheMaxTotalBytes) && len(r.encodeOrder) > 0 {
		oldest := r.encodeOrder[0]
		r.encodeOrder = r.encodeOrder[1:]
		if ob, ok := r.encodeCache[oldest]; ok {
			r.encodeActiveBytes -= int64(len(ob))
			delete(r.encodeCache, oldest)
			r.encodeStats.Evictions++
		}
	}
	if int64(len(raw)) <= encodeCacheMaxTotalBytes {
		r.encodeCache[key] = raw
		r.encodeOrder = append(r.encodeOrder, key)
		r.encodeActiveBytes += int64(len(raw))
		r.encodeStats.ActiveBytes = r.encodeActiveBytes
	}
	return raw, false, nil
}

// TryMutateIdentity rejects any attempt to alter immutable identity fields.
func (r *RequestContext) TryMutateIdentity(_ core.Identity) *core.GatewayError {
	return core.NewError(core.CodeImmutableField, core.SourceKernel, "trusted identity is immutable", false).WithRequestID(r.requestID)
}

// TryMutateSnapshotVersion rejects any attempt to alter immutable snapshot version.
func (r *RequestContext) TryMutateSnapshotVersion(_ string) *core.GatewayError {
	return core.NewError(core.CodeImmutableField, core.SourceKernel, "snapshot version is immutable for active request", false).WithRequestID(r.requestID)
}

// ContentRevisions returns the current logical and native content revision counters.
func (r *RequestContext) ContentRevisions() (logicalRev int64, nativeRev int64) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.contentRevision, r.nativeContentRevision
}

// ApproveContent stamps mandatory guard approval bound to current revisions and policy version.
func (r *RequestContext) ApproveContent(policyVersion, digest string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.approvedContentRev = r.contentRevision
	r.approvedNativeRev = r.nativeContentRevision
	r.approvedPolicyVersion = policyVersion
	r.approvedContentHash = digest
}

// IsContentApproved verifies whether mandatory guard approval matches current content & native revisions and policy version.
func (r *RequestContext) IsContentApproved(policyVersion, expectedDigest string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.approvedPolicyVersion == "" || r.approvedPolicyVersion != policyVersion {
		return false
	}
	if r.approvedContentRev != r.contentRevision || r.approvedNativeRev != r.nativeContentRevision {
		return false
	}
	if expectedDigest != "" && r.approvedContentHash != expectedDigest {
		return false
	}
	return true
}

func (r *RequestContext) bumpNativeContentRevision() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nativeContentRevision++
	r.approvedNativeRev = -1
	r.approvedPolicyVersion = ""
}

// ComponentState returns an isolated per-instance state map inside this request.
func (r *RequestContext) ComponentState(instanceID string) map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	st, ok := r.compState[instanceID]
	if !ok {
		st = make(map[string]any)
		r.compState[instanceID] = st
	}
	return st
}

func (r *RequestContext) recordHook(rec HookExecutionRecord) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.hookTrace) < 2048 {
		r.hookTrace = append(r.hookTrace, rec)
	}
}

// HookTrace returns a copy of all hook invocations recorded for this request.
func (r *RequestContext) HookTrace() []HookExecutionRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return append([]HookExecutionRecord(nil), r.hookTrace...)
}

// BuildGatewayTrace constructs a bounded Gateway-only trace summary (aggregating high-frequency SSE hooks).
func (r *RequestContext) BuildGatewayTrace() telemetry.GatewayTraceRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()

	const maxSummary = 128
	type key struct {
		hook core.HookID
		inst string
	}
	idxByKey := make(map[key]int)
	summary := make([]telemetry.HookTraceSummary, 0, minKernelInt(len(r.hookTrace), maxSummary))
	truncated := len(r.hookTrace) >= 2048

	for _, rec := range r.hookTrace {
		k := key{hook: rec.Hook, inst: rec.InstanceID}
		if pos, ok := idxByKey[k]; ok {
			summary[pos].Count++
			summary[pos].LastAction = string(rec.Action)
			summary[pos].DurationMicros += rec.DurationMicros
			continue
		}
		if len(summary) >= maxSummary {
			truncated = true
			continue
		}
		idxByKey[k] = len(summary)
		summary = append(summary, telemetry.HookTraceSummary{
			Hook:           rec.Hook,
			InstanceID:     rec.InstanceID,
			Order:          len(summary) + 1,
			Count:          1,
			LastAction:     string(rec.Action),
			DurationMicros: rec.DurationMicros,
		})
	}

	model := ""
	if r.logicalReq != nil {
		model = r.logicalReq.Model
	}
	outcome := "ok"
	errCode := ""
	if r.finalErr != nil {
		outcome = "error"
		errCode = string(r.finalErr.Code)
	}
	durMs := int64(0)
	if !r.startedAt.IsZero() {
		durMs = time.Since(r.startedAt).Milliseconds()
	}
	return telemetry.GatewayTraceRecord{
		RequestID:       r.requestID,
		TraceID:         r.traceID,
		TenantID:        r.identity.TenantID,
		APIKeyID:        r.identity.APIKeyID,
		PipelineID:      r.pipelineID,
		SnapshotVersion: r.snapshotVersion,
		Model:           model,
		Channel:         r.lastChannel,
		Outcome:         outcome,
		ErrorCode:       errCode,
		Attempts:        int(r.attemptsCount.Load()),
		DurationMs:      durMs,
		TTFTMs:          r.firstByteMs.Load(),
		Sampled:         true,
		Truncated:       truncated,
		HookSummary:     summary,
		CreatedAt:       time.Now().UTC(),
	}
}

func minKernelInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func (r *RequestContext) setFinalError(err *core.GatewayError) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.finalErr = err
}

func (r *RequestContext) FinalError() *core.GatewayError {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.finalErr
}

func (r *RequestContext) addUsage(u core.Usage) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.usage.PromptTokens += u.PromptTokens
	r.usage.CompletionTokens += u.CompletionTokens
	r.usage.TotalTokens += u.TotalTokens
	r.usage.CachedTokens += u.CachedTokens
	if u.Estimated {
		r.usage.Estimated = true
	}
	if u.Unknown {
		r.usage.Unknown = true
	}
}

func (r *RequestContext) Usage() core.Usage {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.usage
}

// AttemptContext holds isolated state for a single upstream attempt.
type AttemptContext struct {
	mu           sync.RWMutex
	req          *RequestContext
	attemptIndex int

	targetSet          bool
	target             core.Target
	targetRevision     int64
	authorizedRev      int64
	quotaReservedRev   int64

	nativeReq          *core.UpstreamRequest
	upstreamHeaders    http.Header
	outcome            core.AttemptOutcome
	attemptErr         *core.GatewayError
	sentToWire         bool
	retrySuggested     bool
	retryReason        string
	attemptUsage       core.Usage
}

func newAttemptContext(req *RequestContext, idx int) *AttemptContext {
	return &AttemptContext{
		req:          req,
		attemptIndex: idx,
		outcome:      core.AttemptNotSent,
	}
}

func (a *AttemptContext) Request() *RequestContext {
	return a.req
}

// ModelCatalog returns the immutable pipeline-scoped ModelCatalog entries from the pinned Request snapshot.
func (a *AttemptContext) ModelCatalog() []core.ModelCatalogEntry {
	if a == nil || a.req == nil || a.req.snap == nil || a.req.snap.RoutingSnap == nil {
		return nil
	}
	return a.req.snap.RoutingSnap.CatalogByPipeline[a.req.pipelineID]
}

func (a *AttemptContext) AttemptIndex() int {
	return a.attemptIndex
}

func (a *AttemptContext) Target() (core.Target, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.target, a.targetSet
}

// SetTarget selects or switches the upstream target in H03 and invalidates old target auth/quota approvals.
func (a *AttemptContext) SetTarget(t core.Target) *core.GatewayError {
	if a.req.CurrentHook() != core.H03BeforeUpstreamAttempt {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, "target may only be set in H03", false).WithRequestID(a.req.RequestID())
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.target = t
	a.targetSet = true
	a.targetRevision++
	a.authorizedRev = 0
	a.quotaReservedRev = 0
	return nil
}

// MarkTargetAuthorized records that target authorization succeeded for the current targetRevision.
func (a *AttemptContext) MarkTargetAuthorized() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.authorizedRev = a.targetRevision
}

// MarkQuotaReserved records that quota reservation succeeded for the current targetRevision.
func (a *AttemptContext) MarkQuotaReserved() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.quotaReservedRev = a.targetRevision
}

func (a *AttemptContext) IsTargetApproved() bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.targetSet && a.targetRevision > 0 && a.authorizedRev == a.targetRevision && a.quotaReservedRev == a.targetRevision
}

func (a *AttemptContext) setNativeRequest(u *core.UpstreamRequest) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.nativeReq = u
}

// NativeRequest returns a copy of the provider-prepared native request (available in H11).
func (a *AttemptContext) NativeRequest() (*core.UpstreamRequest, *core.GatewayError) {
	if a.req.CurrentHook() != core.H11OnUpstreamRequestReady {
		return nil, core.NewError(core.CodeIllegalAction, core.SourceKernel, "native request is only accessible in H11", false).WithRequestID(a.req.RequestID())
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.nativeReq.Clone(), nil
}

// nativeRequestInternal exposes the internal reference to Kernel/Transport seal verification.
func (a *AttemptContext) nativeRequestInternal() *core.UpstreamRequest {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.nativeReq
}

// ReadNativeRequest passes the read-only UpstreamRequest under RLock strictly in H11 (zero clone).
// Callers must NOT retain or mutate the passed pointer or its nested Body/Headers.
func (a *AttemptContext) ReadNativeRequest(fn func(nr *core.UpstreamRequest)) *core.GatewayError {
	if a.req.CurrentHook() != core.H11OnUpstreamRequestReady {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, "native request is only accessible in H11", false).WithRequestID(a.req.RequestID())
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	if fn != nil {
		fn(a.nativeReq)
	}
	return nil
}

// SetNativeBody updates the native body strictly in H11 and forces content guard re-verification.
func (a *AttemptContext) SetNativeBody(body []byte) *core.GatewayError {
	if a.req.CurrentHook() != core.H11OnUpstreamRequestReady {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, "native body may only be modified in H11", false).WithRequestID(a.req.RequestID())
	}
	a.mu.Lock()
	if a.nativeReq == nil {
		a.mu.Unlock()
		return core.NewError(core.CodeInvalidRequest, core.SourceKernel, "native request not prepared", false).WithRequestID(a.req.RequestID())
	}
	a.nativeReq.Body = append([]byte(nil), body...)
	a.mu.Unlock()
	a.req.bumpNativeContentRevision()
	return nil
}

// SetNativeHeader updates a non-sensitive native header strictly in H11.
func (a *AttemptContext) SetNativeHeader(key, val string) *core.GatewayError {
	if a.req.CurrentHook() != core.H11OnUpstreamRequestReady {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, "native headers may only be modified in H11", false).WithRequestID(a.req.RequestID())
	}
	lk := strings.ToLower(strings.TrimSpace(key))
	if lk == "authorization" || lk == "host" || lk == "x-api-key" {
		return core.NewError(core.CodeImmutableField, core.SourceKernel, "cannot modify protected credential or host header in H11", false).WithRequestID(a.req.RequestID())
	}
	a.mu.Lock()
	if a.nativeReq == nil {
		a.mu.Unlock()
		return core.NewError(core.CodeInvalidRequest, core.SourceKernel, "native request not prepared", false).WithRequestID(a.req.RequestID())
	}
	if a.nativeReq.Headers == nil {
		a.nativeReq.Headers = make(http.Header)
	}
	a.nativeReq.Headers.Set(key, val)
	a.mu.Unlock()
	return nil
}

// TrySetNativeTarget rejects changing URL or Target in H11.
func (a *AttemptContext) TrySetNativeTarget(_ string) *core.GatewayError {
	return core.NewError(core.CodeImmutableField, core.SourceKernel, "cannot switch upstream target or URL in H11", false).WithRequestID(a.req.RequestID())
}

func (a *AttemptContext) setUpstreamHeaders(h http.Header) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.upstreamHeaders = h.Clone()
}

func (a *AttemptContext) UpstreamHeaders() http.Header {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return core.RedactHeaders(a.upstreamHeaders)
}

func (a *AttemptContext) Outcome() core.AttemptOutcome {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.outcome
}

func (a *AttemptContext) setOutcome(o core.AttemptOutcome, err *core.GatewayError) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.outcome = o
	a.attemptErr = err
}

func (a *AttemptContext) Error() *core.GatewayError {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.attemptErr
}

func (a *AttemptContext) markSentToWire() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.sentToWire = true
}

func (a *AttemptContext) SentToWire() bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.sentToWire
}

func (a *AttemptContext) SetAttemptUsage(u core.Usage) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.attemptUsage = u
}

func (a *AttemptContext) AttemptUsage() core.Usage {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.attemptUsage
}

// NativeDigest computes SHA-256 of the current native request body for content guard verification.
func (a *AttemptContext) NativeBodyDigest() string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.nativeReq == nil {
		return ""
	}
	sum := sha256.Sum256(a.nativeReq.Body)
	return hex.EncodeToString(sum[:])
}

// StreamContext holds isolated per-response-stream state.
type StreamContext struct {
	mu              sync.RWMutex
	req             *RequestContext
	committed       bool
	statusCode      int
	respHeaders     http.Header
	compState       map[string]map[string]any
	maxBufferEvents int
	maxBufferBytes  int
}

func newStreamContext(req *RequestContext, status int, headers http.Header, maxBufEvents, maxBufBytes int) *StreamContext {
	if headers == nil {
		headers = make(http.Header)
	}
	if maxBufEvents <= 0 {
		maxBufEvents = 256
	}
	if maxBufBytes <= 0 {
		maxBufBytes = 2 << 20
	}
	return &StreamContext{
		req:             req,
		statusCode:      status,
		respHeaders:     headers.Clone(),
		compState:       make(map[string]map[string]any),
		maxBufferEvents: maxBufEvents,
		maxBufferBytes:  maxBufBytes,
	}
}

func (s *StreamContext) Request() *RequestContext {
	return s.req
}

func (s *StreamContext) Committed() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.committed
}

func (s *StreamContext) markCommitted() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.committed = true
}

func (s *StreamContext) ResponseStatus() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.statusCode
}

func (s *StreamContext) SetResponseStatus(code int) *core.GatewayError {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.committed {
		return core.NewError(core.CodePostCommitMutation, core.SourceKernel, "cannot change response status after headers committed", false).WithRequestID(s.req.RequestID())
	}
	if s.req.CurrentHook() != core.H07OnResponseHeaders {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, "response status may only be changed in H07", false).WithRequestID(s.req.RequestID())
	}
	s.statusCode = code
	return nil
}

func (s *StreamContext) ResponseHeaders() http.Header {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.respHeaders.Clone()
}

func (s *StreamContext) SetResponseHeader(key, val string) *core.GatewayError {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.committed {
		return core.NewError(core.CodePostCommitMutation, core.SourceKernel, "cannot modify response header after commit", false).WithRequestID(s.req.RequestID())
	}
	if s.req.CurrentHook() != core.H07OnResponseHeaders {
		return core.NewError(core.CodeIllegalAction, core.SourceKernel, "response headers may only be modified in H07", false).WithRequestID(s.req.RequestID())
	}
	s.respHeaders.Set(key, val)
	return nil
}

func (s *StreamContext) ComponentState(instanceID string) map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.compState[instanceID]
	if !ok {
		st = make(map[string]any)
		s.compState[instanceID] = st
	}
	return st
}

func (s *StreamContext) MaxBufferEvents() int {
	return s.maxBufferEvents
}

func (s *StreamContext) MaxBufferBytes() int {
	return s.maxBufferBytes
}

// NewTestRequestContext constructs an isolated RequestContext for unit tests outside kernel.
func NewTestRequestContext(ctx context.Context, reqID, pipelineID string, id core.Identity, headers http.Header, lr *core.LogicalRequest) *RequestContext {
	r := newRequestContext(ctx, reqID, "test-snap", pipelineID, id, headers)
	if lr != nil {
		r.setLogicalRequestInitial(lr)
	}
	return r
}

// NewTestStreamContext constructs an isolated StreamContext for unit tests outside kernel.
func NewTestStreamContext(req *RequestContext, status int, headers http.Header) *StreamContext {
	return newStreamContext(req, status, headers, 0, 0)
}

// SetCurrentHookForTest sets the active hook stamp during unit tests outside kernel.
func (r *RequestContext) SetCurrentHookForTest(h core.HookID) {
	r.setCurrentHook(h)
}
