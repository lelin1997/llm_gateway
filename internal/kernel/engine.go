package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/telemetry"
	"github.com/lelin1997/llm_gateway/internal/transport"
)

// ResponseWriterSink abstracts writing the final response so Kernel keeps http.ResponseWriter strictly internal.
type ResponseWriterSink interface {
	WriteHeaders(status int, headers http.Header)
	WriteChunk(data []byte) error
	Flush()
}

// Engine executes the 6-phase, 11-Hook Kernel lifecycle.
type Engine struct {
	snapshots     *SnapshotManager
	providers     map[string]provider.Provider
	transport     *transport.SafeTransport
	metrics       core.MetricsSink
	audit         core.AuditSink
	ledger        core.AttemptLedger
	requireLedger bool
	traceStore    telemetry.Store
	reqSeq        atomic.Uint64

	activeMu    sync.Mutex
	activeByKey map[string]map[string]*RequestContext
}

func NewEngine(
	snapshots *SnapshotManager,
	providers map[string]provider.Provider,
	tr *transport.SafeTransport,
	metrics core.MetricsSink,
	audit core.AuditSink,
) *Engine {
	return &Engine{
		snapshots:   snapshots,
		providers:   providers,
		transport:   tr,
		metrics:     metrics,
		audit:       audit,
		activeByKey: make(map[string]map[string]*RequestContext),
	}
}

func (e *Engine) trackActive(rctx *RequestContext) {
	if e == nil || rctx == nil {
		return
	}
	keyID := rctx.Identity().APIKeyID
	if keyID == "" {
		return
	}
	e.activeMu.Lock()
	if e.activeByKey == nil {
		e.activeByKey = make(map[string]map[string]*RequestContext)
	}
	m, ok := e.activeByKey[keyID]
	if !ok {
		m = make(map[string]*RequestContext)
		e.activeByKey[keyID] = m
	}
	m[rctx.RequestID()] = rctx
	e.activeMu.Unlock()
}

func (e *Engine) untrackActive(rctx *RequestContext) {
	if e == nil || rctx == nil {
		return
	}
	keyID := rctx.Identity().APIKeyID
	e.activeMu.Lock()
	if m, ok := e.activeByKey[keyID]; ok {
		delete(m, rctx.RequestID())
		if len(m) == 0 {
			delete(e.activeByKey, keyID)
		}
	}
	e.activeMu.Unlock()
}

// CancelByAPIKey immediately cancels all inflight requests/streams using a revoked API key.
func (e *Engine) CancelByAPIKey(keyID, reason string) int {
	if e == nil || keyID == "" {
		return 0
	}
	e.activeMu.Lock()
	m := e.activeByKey[keyID]
	targets := make([]*RequestContext, 0, len(m))
	for _, rctx := range m {
		targets = append(targets, rctx)
	}
	e.activeMu.Unlock()

	if reason == "" {
		reason = "api key revoked"
	}
	for _, rctx := range targets {
		rctx.Cancel(reason)
	}
	return len(targets)
}

func (e *Engine) Snapshots() *SnapshotManager {
	return e.snapshots
}

// SetLedger configures the durable pre-dispatch attempt ledger and whether persistence is mandatory.
func (e *Engine) SetLedger(ledger core.AttemptLedger, required bool) {
	e.ledger = ledger
	e.requireLedger = required
}

// SetTraceStore attaches the v1.4 Gateway-layer trace persistence sink (non-blocking, best-effort).
func (e *Engine) SetTraceStore(store telemetry.Store) {
	e.traceStore = store
}

// Close drains active snapshots and closes idle outbound transport connections.
func (e *Engine) Close(ctx context.Context) error {
	var err error
	if e.snapshots != nil {
		err = e.snapshots.Shutdown(ctx)
	}
	if e.transport != nil {
		e.transport.CloseIdleConnections()
	}
	return err
}

func (e *Engine) nextRequestID() string {
	n := e.reqSeq.Add(1)
	return fmt.Sprintf("req-%d-%d", time.Now().UTC().UnixNano(), n)
}

// HandleChatCompletion processes a bounded JSON request and produces JSON or SSE response.
func (e *Engine) HandleChatCompletion(ctx context.Context, reqHeaders http.Header, bodyReader io.Reader, sink ResponseWriterSink) *RequestContext {
	reqID := e.nextRequestID()
	snap := e.snapshots.Acquire()
	defer e.snapshots.Release(snap)

	// 1. Identity Binding (outside tenant hooks)
	identity, authErr := BindIdentity(reqHeaders, snap)
	if authErr != nil {
		authErr = authErr.WithRequestID(reqID)
		e.recordBaseAudit(ctx, reqID, "", "", "", snap.Version, "auth_failed", authErr.Code)
		writeErrorResponse(sink, authErr, false)
		return nil
	}

	// 2. Pipeline Selection (before H01; never reads body; never switches after H01)
	pipeline, pipeErr := SelectPipeline(identity, reqHeaders, snap)
	if pipeErr != nil {
		pipeErr = pipeErr.WithRequestID(reqID)
		e.recordBaseAudit(ctx, reqID, identity.TenantID, identity.APIKeyID, "", snap.Version, "pipeline_select_failed", pipeErr.Code)
		writeErrorResponse(sink, pipeErr, false)
		return nil
	}

	rctx := newRequestContext(ctx, reqID, snap.Version, pipeline.ID, identity, reqHeaders)
	rctx.setSnapshot(snap)
	e.trackActive(rctx)
	defer e.untrackActive(rctx)
	// Guarantee H10 OnRequestComplete runs once for every request entering runtime, without skipping handlers on error/panic.
	defer e.runH10Complete(rctx, pipeline)

	// 3. H01 OnRequestHeaders
	if act := e.runH01(rctx, pipeline); act.Kind != ActionContinue {
		err := actionToError(act, reqID, core.CodePolicyViolation)
		rctx.setFinalError(err)
		e.emitErrorThroughResponsePath(rctx, pipeline, sink, err, false)
		return rctx
	}

	// 4. Bounded Request Parse (Request Receive / Process boundary)
	rawBody, readErr := transport.ReadBoundedBody(bodyReader, snap.MaxBodyBytes)
	if readErr != nil {
		var mbe *http.MaxBytesError
		gwErr, ok := readErr.(*core.GatewayError)
		if !ok {
			if errors.As(readErr, &mbe) {
				gwErr = core.NewError(core.CodeBodyTooLarge, core.SourceClient, "request body exceeds maximum allowed size", false).WithCause(readErr)
			} else {
				gwErr = core.NewError(core.CodeInvalidRequest, core.SourceClient, "failed reading request body", false).WithCause(readErr)
			}
		}
		gwErr = gwErr.WithRequestID(reqID)
		rctx.setFinalError(gwErr)
		e.emitErrorThroughResponsePath(rctx, pipeline, sink, gwErr, false)
		return rctx
	}

	var logicalReq core.LogicalRequest
	if err := json.Unmarshal(rawBody, &logicalReq); err != nil {
		gwErr := core.NewError(core.CodeInvalidRequest, core.SourceClient, "malformed JSON request body", false).WithCause(err).WithRequestID(reqID)
		rctx.setFinalError(gwErr)
		e.emitErrorThroughResponsePath(rctx, pipeline, sink, gwErr, false)
		return rctx
	}
	if logicalReq.Model == "" || len(logicalReq.Messages) == 0 {
		gwErr := core.NewError(core.CodeInvalidRequest, core.SourceClient, "model and messages are required", false).WithRequestID(reqID)
		rctx.setFinalError(gwErr)
		e.emitErrorThroughResponsePath(rctx, pipeline, sink, gwErr, false)
		return rctx
	}
	logicalReq.RawSizeBytes = len(rawBody)
	rctx.setLogicalRequestInitial(&logicalReq)

	// 5. H02 OnRequestReady
	h02Act := e.runH02(rctx, pipeline)
	switch h02Act.Kind {
	case ActionContinue:
	case ActionRespondLocal:
		if gateErr := VerifyMandatoryShortCircuitGate(rctx, snap); gateErr != nil {
			rctx.setFinalError(gateErr)
			e.emitErrorThroughResponsePath(rctx, pipeline, sink, gateErr, false)
			return rctx
		}
		e.sendLocalResponse(rctx, pipeline, sink, h02Act.LocalResponse, logicalReq.Stream)
		return rctx
	default:
		err := actionToError(h02Act, reqID, core.CodePolicyViolation)
		rctx.setFinalError(err)
		e.emitErrorThroughResponsePath(rctx, pipeline, sink, err, false)
		return rctx
	}

	// 6. Upstream Execute Loop (serial attempts with bounded retries after H06)
	maxAttempts := snap.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 1
	}

	var lastErr *core.GatewayError
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := rctx.Context().Err(); err != nil {
			lastErr = core.NewError(core.CodeRequestCanceled, core.SourceClient, "request canceled before attempt", false).WithRequestID(reqID)
			break
		}

		actx := newAttemptContext(rctx, attempt)
		done, committed, retrySuggested, attemptErr := e.executeSingleAttempt(rctx, actx, pipeline, snap, sink)
		if attemptErr != nil {
			lastErr = attemptErr
			rctx.setFinalError(attemptErr)
		}
		if done {
			return rctx
		}

		// Post-commit failures CANNOT transparently retry.
		if committed {
			rctx.setFinalError(lastErr)
			return rctx
		}

		if attempt >= maxAttempts || !retrySuggested || lastErr == nil || !lastErr.Retryable || rctx.Context().Err() != nil {
			break
		}

		// Bounded backoff before next attempt.
		backoff := time.Duration(attempt) * 15 * time.Millisecond
		select {
		case <-time.After(backoff):
		case <-rctx.Context().Done():
			lastErr = core.NewError(core.CodeRequestCanceled, core.SourceClient, "request canceled during retry backoff", false).WithRequestID(reqID)
			rctx.setFinalError(lastErr)
			e.emitErrorThroughResponsePath(rctx, pipeline, sink, lastErr, false)
			return rctx
		}
	}

	if lastErr == nil {
		lastErr = core.NewError(core.CodeInternalError, core.SourceKernel, "upstream attempt failed without error details", false).WithRequestID(reqID)
	}
	rctx.setFinalError(lastErr)
	e.emitErrorThroughResponsePath(rctx, pipeline, sink, lastErr, rctx.LogicalRequest().Stream)
	return rctx
}

// executeSingleAttempt runs H03 -> Prepare -> H11 -> PreDispatchGate -> Seal -> Dispatch -> H04 -> (H05/H07/H08/H09) -> guaranteed H06.
func (e *Engine) executeSingleAttempt(
	rctx *RequestContext,
	actx *AttemptContext,
	pipeline *CompiledPipeline,
	snap *Snapshot,
	sink ResponseWriterSink,
) (done bool, committed bool, retrySuggested bool, finalErr *core.GatewayError) {
	reqID := rctx.RequestID()
	attemptID := fmt.Sprintf("%s:%d", reqID, actx.AttemptIndex())
	var intentPersisted bool

	// Guarantee durable settlement (or pending_reconcile) and H06 OnUpstreamAttemptEnd for every started attempt.
	defer func() {
		if chTarget, ok := actx.Target(); ok {
			rctx.recordAttemptMeta(chTarget.Channel)
		} else {
			rctx.recordAttemptMeta("")
		}
		if e.ledger != nil && intentPersisted {
			u := actx.AttemptUsage()
			outcome := actx.Outcome()
			var errCode core.ErrorCode
			if actx.Error() != nil {
				errCode = actx.Error().Code
			}
			uncertain := false
			reason := ""
			if actx.SentToWire() && outcome != core.AttemptSuccess {
				if outcome == core.AttemptCanceled || errCode == core.CodeUpstreamTimeout || (u.TotalTokens == 0 && errCode == core.CodeUpstreamError) {
					uncertain = true
					u.Unknown = true
					reason = "remote_consumption_unconfirmed"
				}
			}
			_ = e.ledger.SettleAttempt(context.Background(), core.AttemptSettlement{
				AttemptID: attemptID,
				Outcome:   outcome,
				ErrorCode: errCode,
				Usage:     u,
				SettledAt: time.Now().UTC(),
				Uncertain: uncertain,
				Reason:    reason,
			})
		}
		suggested := e.runH06(actx, pipeline)
		if suggested {
			retrySuggested = true
		}
	}()

	// H03 BeforeUpstreamAttempt
	h03Act := e.runH03(actx, pipeline)
	switch h03Act.Kind {
	case ActionContinue:
	case ActionRespondLocal:
		if gateErr := VerifyMandatoryShortCircuitGate(rctx, snap); gateErr != nil {
			actx.setOutcome(core.AttemptNotSent, gateErr)
			return false, false, false, gateErr
		}
		actx.setOutcome(core.AttemptNotSent, nil)
		e.sendLocalResponse(rctx, pipeline, sink, h03Act.LocalResponse, rctx.LogicalRequest().Stream)
		return true, true, false, nil
	default:
		err := actionToError(h03Act, reqID, core.CodePolicyViolation)
		actx.setOutcome(core.AttemptNotSent, err)
		return false, false, false, err
	}

	target, ok := actx.Target()
	if !ok {
		err := core.NewError(core.CodeTargetMissing, core.SourceKernel, "no upstream target selected in H03", false).WithRequestID(reqID)
		actx.setOutcome(core.AttemptNotSent, err)
		return false, false, false, err
	}

	prov, ok := e.providers[target.Provider]
	if !ok {
		err := core.NewError(core.CodeTargetMissing, core.SourceKernel, fmt.Sprintf("unknown provider %q", target.Provider), false).WithRequestID(reqID)
		actx.setOutcome(core.AttemptNotSent, err)
		return false, false, false, err
	}

	// Provider Prepare
	reqSnap := rctx.LogicalRequest()
	nativeReq, prepErr := prov.Prepare(rctx.Context(), reqSnap, target)
	if prepErr != nil {
		gwErr := toGatewayError(prepErr, core.SourceProvider, core.CodeUpstreamError, reqID)
		actx.setOutcome(core.AttemptNotSent, gwErr)
		return false, false, false, gwErr
	}
	actx.setNativeRequest(nativeReq)

	// H11 OnUpstreamRequestReady
	if h11Act := e.runH11(actx, pipeline); h11Act.Kind != ActionContinue {
		err := actionToError(h11Act, reqID, core.CodePolicyViolation)
		actx.setOutcome(core.AttemptNotSent, err)
		return false, false, false, err
	}

	// Mandatory Pre-Dispatch Gate (target auth, quota stamp, content approval)
	if gateErr := VerifyPreDispatchGate(actx, snap); gateErr != nil {
		actx.setOutcome(core.AttemptNotSent, gateErr)
		return false, false, false, gateErr
	}

	// Seal request before pre-dispatch persistence & dispatch
	sealed, sealErr := e.transport.Seal(actx.nativeRequestInternal())
	if sealErr != nil {
		gwErr := toGatewayError(sealErr, core.SourceKernel, core.CodeInvalidRequest, reqID)
		actx.setOutcome(core.AttemptNotSent, gwErr)
		return false, false, false, gwErr
	}

	// Mandatory Pre-Dispatch Persistence Gate: must succeed BEFORE any real outbound dispatch.
	if e.requireLedger && e.ledger == nil {
		gwErr := core.NewError(core.CodeInternalError, core.SourceKernel, "mandatory pre-dispatch metering ledger unavailable", false).WithRequestID(reqID)
		actx.setOutcome(core.AttemptNotSent, gwErr)
		return false, false, false, gwErr
	}
	if e.ledger != nil {
		id := rctx.Identity()
		intent := core.AttemptIntent{
			AttemptID:    attemptID,
			RequestID:    reqID,
			AttemptIndex: actx.AttemptIndex(),
			TenantID:     id.TenantID,
			APIKeyID:     id.APIKeyID,
			LogicalModel: target.LogicalModel,
			Model:        target.Model,
			Channel:      target.Channel,
			Provider:     target.Provider,
			CreatedAt:    time.Now().UTC(),
		}
		if lerr := e.ledger.RecordIntent(rctx.Context(), intent); lerr != nil {
			gwErr := core.NewError(core.CodeInternalError, core.SourceKernel, "failed to persist pre-dispatch attempt intent", false).WithRequestID(reqID).WithCause(lerr)
			actx.setOutcome(core.AttemptNotSent, gwErr)
			return false, false, false, gwErr
		}
		intentPersisted = true
	}

	actx.markSentToWire()
	dispCtx := transport.ContextWithTenant(rctx.Context(), rctx.Identity().TenantID)
	resp, dispErr := e.transport.Dispatch(dispCtx, sealed, actx.nativeRequestInternal())
	if dispErr != nil {
		gwErr := toGatewayError(dispErr, core.SourceUpstream, core.CodeUpstreamError, reqID)
		outcome := core.AttemptFailed
		if gwErr.Code == core.CodeRequestCanceled {
			outcome = core.AttemptCanceled
		}
		if gwErr.Code == core.CodeTamperDetected {
			outcome = core.AttemptNotSent
		}
		actx.setOutcome(outcome, gwErr)
		return false, false, false, gwErr
	}
	defer resp.Body.Close()

	actx.setUpstreamHeaders(resp.Header)

	// H04 OnUpstreamHeaders
	if h04Act := e.runH04(actx, pipeline); h04Act.Kind != ActionContinue {
		err := actionToError(h04Act, reqID, core.CodeUpstreamError)
		actx.setOutcome(core.AttemptFailed, err)
		return false, false, false, err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 256*1024))
		gwErr := prov.MapError(resp.StatusCode, errBody, reqID)
		actx.setOutcome(core.AttemptFailed, gwErr)
		return false, false, false, gwErr
	}

	isSSE := strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") || reqSnap.Stream

	if !isSSE {
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			gwErr := toGatewayError(err, core.SourceUpstream, core.CodeUpstreamError, reqID)
			actx.setOutcome(core.AttemptFailed, gwErr)
			return false, false, false, gwErr
		}
		parsed, err := prov.ParseResponse(resp.StatusCode, resp.Header, body)
		if err != nil {
			gwErr := toGatewayError(err, core.SourceProvider, core.CodeUpstreamError, reqID)
			actx.setOutcome(core.AttemptFailed, gwErr)
			return false, false, false, gwErr
		}
		actx.SetAttemptUsage(parsed.Usage)
		rctx.addUsage(parsed.Usage)
		actx.setOutcome(core.AttemptSuccess, nil)

		e.deliverJSONResponse(rctx, pipeline, sink, parsed)
		return true, true, false, nil
	}

	// Streaming SSE Path
	respHeaders := make(http.Header)
	respHeaders.Set("Content-Type", "text/event-stream")
	respHeaders.Set("Cache-Control", "no-cache")
	sctx := newStreamContext(rctx, http.StatusOK, respHeaders, 256, 2<<20)

	// Run H07 before streaming events through H08 (headers are written lazily on first sink emission).
	if h07Act := e.runH07(sctx, pipeline); h07Act.Kind != ActionContinue {
		err := actionToError(h07Act, reqID, core.CodePolicyViolation)
		actx.setOutcome(core.AttemptFailed, err)
		return false, false, false, err
	}

	commitAndWrite := func(sc *StreamContext, ev core.StreamEvent) error {
		if !sc.Committed() {
			rctx.MarkFirstByte()
			sink.WriteHeaders(sc.ResponseStatus(), sc.ResponseHeaders())
			sc.markCommitted()
		}
		chunk := formatOpenAISSE(ev)
		if err := sink.WriteChunk(chunk); err != nil {
			return err
		}
		sink.Flush()
		return nil
	}

	proc := NewStreamProcessor(pipeline, commitAndWrite)
	var streamAbortErr *core.GatewayError
	sawDone := false

	parseErr := prov.ParseStream(rctx.Context(), resp.Body, func(ev core.StreamEvent) error {
		if ev.Usage != nil {
			actx.SetAttemptUsage(*ev.Usage)
			rctx.addUsage(*ev.Usage)
		}

		// H05 OnUpstreamData
		if h05Act := e.runH05(actx, pipeline, ev); h05Act.Kind != ActionContinue {
			streamAbortErr = actionToError(h05Act, reqID, core.CodeRequestCanceled)
			return streamAbortErr
		}

		if ev.EventType == "done" {
			sawDone = true
			return nil
		}

		// H08 OnResponseData
		h08Act := proc.PushEvent(sctx, ev, 0)
		if h08Act.Kind != ActionContinue {
			streamAbortErr = actionToError(h08Act, reqID, core.CodePolicyViolation)
			return streamAbortErr
		}
		return nil
	})

	if parseErr != nil || streamAbortErr != nil {
		gwErr := streamAbortErr
		if gwErr == nil {
			gwErr = toGatewayError(parseErr, core.SourceUpstream, core.CodeUpstreamError, reqID)
		}
		outcome := core.AttemptFailed
		if gwErr.Code == core.CodeRequestCanceled || errors.Is(rctx.Context().Err(), context.Canceled) {
			outcome = core.AttemptCanceled
		}
		actx.setOutcome(outcome, gwErr)

		// On abnormal cancel/abort: NEVER run H09 normal EOF flush; discard unverified buffers!
		if sctx.Committed() {
			_ = sink.WriteChunk(formatOpenAISSEError(gwErr))
			sink.Flush()
			return true, true, false, gwErr
		}
		return false, false, false, gwErr
	}

	// Normal source EOF -> H09 cascading flush before ending response.
	h09Act := proc.FlushEOF(sctx)
	if h09Act.Kind != ActionContinue {
		gwErr := actionToError(h09Act, reqID, core.CodePolicyViolation)
		outcome := core.AttemptFailed
		if gwErr.Code == core.CodeRequestCanceled {
			outcome = core.AttemptCanceled
		}
		actx.setOutcome(outcome, gwErr)
		if sctx.Committed() {
			_ = sink.WriteChunk(formatOpenAISSEError(gwErr))
			sink.Flush()
			return true, true, false, gwErr
		}
		return false, false, false, gwErr
	}

	// Ensure headers are committed even if stream produced zero events after EOF.
	if !sctx.Committed() {
		sink.WriteHeaders(sctx.ResponseStatus(), sctx.ResponseHeaders())
		sctx.markCommitted()
	}
	if sawDone {
		_ = sink.WriteChunk([]byte("data: [DONE]\n\n"))
		sink.Flush()
	}
	actx.setOutcome(core.AttemptSuccess, nil)
	return true, true, false, nil
}

func (e *Engine) sendLocalResponse(rctx *RequestContext, pipeline *CompiledPipeline, sink ResponseWriterSink, local *core.LogicalResponse, asSSE bool) {
	if local == nil {
		local = &core.LogicalResponse{StatusCode: http.StatusOK, Content: "", FinishReason: "stop"}
	}
	if local.StatusCode == 0 {
		local.StatusCode = http.StatusOK
	}
	rctx.addUsage(local.Usage)
	if !asSSE {
		e.deliverJSONResponse(rctx, pipeline, sink, local)
		return
	}

	// Deliver local response through H07 -> H08 -> H09 SSE chain.
	headers := make(http.Header)
	headers.Set("Content-Type", "text/event-stream")
	headers.Set("Cache-Control", "no-cache")
	sctx := newStreamContext(rctx, local.StatusCode, headers, 256, 2<<20)

	if h07Act := e.runH07(sctx, pipeline); h07Act.Kind != ActionContinue {
		e.emitErrorThroughResponsePath(rctx, pipeline, sink, actionToError(h07Act, rctx.RequestID(), core.CodePolicyViolation), true)
		return
	}

	proc := NewStreamProcessor(pipeline, func(sc *StreamContext, ev core.StreamEvent) error {
		if !sc.Committed() {
			sink.WriteHeaders(sc.ResponseStatus(), sc.ResponseHeaders())
			sc.markCommitted()
		}
		if err := sink.WriteChunk(formatOpenAISSE(ev)); err != nil {
			return err
		}
		sink.Flush()
		return nil
	})

	events := []core.StreamEvent{
		{EventType: "delta", Model: local.Model, Content: local.Content, FinishReason: local.FinishReason},
	}
	for _, ev := range events {
		if act := proc.PushEvent(sctx, ev, 0); act.Kind != ActionContinue {
			gwErr := actionToError(act, rctx.RequestID(), core.CodePolicyViolation)
			if sctx.Committed() {
				_ = sink.WriteChunk(formatOpenAISSEError(gwErr))
				sink.Flush()
				return
			}
			e.emitErrorThroughResponsePath(rctx, pipeline, sink, gwErr, true)
			return
		}
	}
	if act := proc.FlushEOF(sctx); act.Kind != ActionContinue {
		gwErr := actionToError(act, rctx.RequestID(), core.CodePolicyViolation)
		if sctx.Committed() {
			_ = sink.WriteChunk(formatOpenAISSEError(gwErr))
			sink.Flush()
			return
		}
		e.emitErrorThroughResponsePath(rctx, pipeline, sink, gwErr, true)
		return
	}
	if !sctx.Committed() {
		sink.WriteHeaders(sctx.ResponseStatus(), sctx.ResponseHeaders())
		sctx.markCommitted()
	}
	_ = sink.WriteChunk([]byte("data: [DONE]\n\n"))
	sink.Flush()
}

func (e *Engine) deliverJSONResponse(rctx *RequestContext, pipeline *CompiledPipeline, sink ResponseWriterSink, resp *core.LogicalResponse) {
	headers := make(http.Header)
	headers.Set("Content-Type", "application/json")
	status := resp.StatusCode
	if status == 0 {
		status = http.StatusOK
	}
	sctx := newStreamContext(rctx, status, headers, 64, 2<<20)

	if h07Act := e.runH07(sctx, pipeline); h07Act.Kind != ActionContinue {
		err := actionToError(h07Act, rctx.RequestID(), core.CodePolicyViolation)
		rctx.setFinalError(err)
		e.emitErrorThroughResponsePath(rctx, pipeline, sink, err, false)
		return
	}

	var accumulated strings.Builder
	var finalToolCalls []core.ToolCallDelta
	var finalUsage = resp.Usage
	var finishReason = resp.FinishReason
	var model = resp.Model

	proc := NewStreamProcessor(pipeline, func(sc *StreamContext, ev core.StreamEvent) error {
		if ev.Content != "" {
			accumulated.WriteString(ev.Content)
		}
		if len(ev.ToolDeltas) > 0 {
			finalToolCalls = append(finalToolCalls, ev.ToolDeltas...)
		}
		if ev.Usage != nil {
			finalUsage = *ev.Usage
		}
		if ev.FinishReason != "" {
			finishReason = ev.FinishReason
		}
		if ev.Model != "" {
			model = ev.Model
		}
		return nil
	})

	ev := core.StreamEvent{
		EventType:    "delta",
		Model:        resp.Model,
		Content:      resp.Content,
		Reasoning:    resp.Reasoning,
		ToolDeltas:   resp.ToolCalls,
		FinishReason: resp.FinishReason,
		Usage:        &resp.Usage,
	}
	if act := proc.PushEvent(sctx, ev, 0); act.Kind != ActionContinue {
		err := actionToError(act, rctx.RequestID(), core.CodePolicyViolation)
		rctx.setFinalError(err)
		e.emitErrorThroughResponsePath(rctx, pipeline, sink, err, false)
		return
	}
	if act := proc.FlushEOF(sctx); act.Kind != ActionContinue {
		err := actionToError(act, rctx.RequestID(), core.CodePolicyViolation)
		rctx.setFinalError(err)
		e.emitErrorThroughResponsePath(rctx, pipeline, sink, err, false)
		return
	}

	outPayload := buildOpenAIJSONResponse(model, accumulated.String(), resp.Reasoning, finalToolCalls, finishReason, finalUsage)
	sink.WriteHeaders(sctx.ResponseStatus(), sctx.ResponseHeaders())
	sctx.markCommitted()
	_ = sink.WriteChunk(outPayload)
	sink.Flush()
}

// emitErrorThroughResponsePath runs H07 once with a non-recursive guard so rejecting an error response never loops.
func (e *Engine) emitErrorThroughResponsePath(rctx *RequestContext, pipeline *CompiledPipeline, sink ResponseWriterSink, err *core.GatewayError, asSSE bool) {
	if err == nil {
		err = core.NewError(core.CodeInternalError, core.SourceKernel, "unknown error", false).WithRequestID(rctx.RequestID())
	}
	headers := make(http.Header)
	headers.Set("Content-Type", "application/json")
	status := err.HTTPStatus
	if status == 0 {
		status = core.DefaultHTTPStatus(err.Code)
	}
	sctx := newStreamContext(rctx, status, headers, 16, 64*1024)

	// Allow H07 to inspect/adjust error headers once, but NEVER recurse if H07 rejects again.
	_ = e.runH07(sctx, pipeline)
	writeErrorResponseWithHeaders(sink, err, sctx.ResponseStatus(), sctx.ResponseHeaders(), asSSE)
}

func writeErrorResponse(sink ResponseWriterSink, err *core.GatewayError, asSSE bool) {
	status := err.HTTPStatus
	if status == 0 {
		status = core.DefaultHTTPStatus(err.Code)
	}
	headers := make(http.Header)
	headers.Set("Content-Type", "application/json")
	writeErrorResponseWithHeaders(sink, err, status, headers, asSSE)
}

func writeErrorResponseWithHeaders(sink ResponseWriterSink, err *core.GatewayError, status int, headers http.Header, _ bool) {
	if headers == nil {
		headers = make(http.Header)
	}
	headers.Set("Content-Type", "application/json")
	headers.Set("X-Request-Id", err.RequestID)
	sink.WriteHeaders(status, headers)
	_ = sink.WriteChunk(core.ToOpenAIErrorJSON(err))
	sink.Flush()
}

func (e *Engine) runH01(rctx *RequestContext, pipeline *CompiledPipeline) Action {
	for _, inst := range pipeline.HookChains[core.H01OnRequestHeaders] {
		st := time.Now()
		rctx.setCurrentHook(core.H01OnRequestHeaders)
		for _, fn := range inst.h01 {
			hSt := time.Now()
			act := safeCallReq(func() Action { return fn(rctx) }, rctx.RequestID())
			rctx.recordHook(HookExecutionRecord{Hook: core.H01OnRequestHeaders, InstanceID: inst.id, Action: act.Kind, DurationMicros: time.Since(hSt).Microseconds()})
			_ = st
			if verr := ValidateAction(core.H01OnRequestHeaders, act, false); verr != nil {
				return Reject(verr.WithRequestID(rctx.RequestID()))
			}
			if act.Kind != ActionContinue {
				return act
			}
		}
	}
	return Continue()
}

func (e *Engine) runH02(rctx *RequestContext, pipeline *CompiledPipeline) Action {
	for _, inst := range pipeline.HookChains[core.H02OnRequestReady] {
		rctx.setCurrentHook(core.H02OnRequestReady)
		for _, fn := range inst.h02 {
			hSt := time.Now()
			act := safeCallReq(func() Action { return fn(rctx) }, rctx.RequestID())
			rctx.recordHook(HookExecutionRecord{Hook: core.H02OnRequestReady, InstanceID: inst.id, Action: act.Kind, DurationMicros: time.Since(hSt).Microseconds()})
			if verr := ValidateAction(core.H02OnRequestReady, act, false); verr != nil {
				return Reject(verr.WithRequestID(rctx.RequestID()))
			}
			if act.Kind != ActionContinue {
				return act
			}
		}
	}
	return Continue()
}

func (e *Engine) runH03(actx *AttemptContext, pipeline *CompiledPipeline) Action {
	rctx := actx.Request()
	for _, inst := range pipeline.HookChains[core.H03BeforeUpstreamAttempt] {
		rctx.setCurrentHook(core.H03BeforeUpstreamAttempt)
		for _, fn := range inst.h03 {
			hSt := time.Now()
			act := safeCallReq(func() Action { return fn(actx) }, rctx.RequestID())
			rctx.recordHook(HookExecutionRecord{Hook: core.H03BeforeUpstreamAttempt, InstanceID: inst.id, Action: act.Kind, AttemptIndex: actx.AttemptIndex(), DurationMicros: time.Since(hSt).Microseconds()})
			if verr := ValidateAction(core.H03BeforeUpstreamAttempt, act, false); verr != nil {
				return Reject(verr.WithRequestID(rctx.RequestID()))
			}
			if act.Kind != ActionContinue {
				return act
			}
		}
	}
	return Continue()
}

func (e *Engine) runH11(actx *AttemptContext, pipeline *CompiledPipeline) Action {
	rctx := actx.Request()
	for _, inst := range pipeline.HookChains[core.H11OnUpstreamRequestReady] {
		rctx.setCurrentHook(core.H11OnUpstreamRequestReady)
		for _, fn := range inst.h11 {
			hSt := time.Now()
			act := safeCallReq(func() Action { return fn(actx) }, rctx.RequestID())
			rctx.recordHook(HookExecutionRecord{Hook: core.H11OnUpstreamRequestReady, InstanceID: inst.id, Action: act.Kind, AttemptIndex: actx.AttemptIndex(), DurationMicros: time.Since(hSt).Microseconds()})
			if verr := ValidateAction(core.H11OnUpstreamRequestReady, act, false); verr != nil {
				return Reject(verr.WithRequestID(rctx.RequestID()))
			}
			if act.Kind != ActionContinue {
				return act
			}
		}
	}
	return Continue()
}

func (e *Engine) runH04(actx *AttemptContext, pipeline *CompiledPipeline) Action {
	rctx := actx.Request()
	for _, inst := range pipeline.HookChains[core.H04OnUpstreamHeaders] {
		rctx.setCurrentHook(core.H04OnUpstreamHeaders)
		for _, fn := range inst.h04 {
			hSt := time.Now()
			act := safeCallReq(func() Action { return fn(actx) }, rctx.RequestID())
			rctx.recordHook(HookExecutionRecord{Hook: core.H04OnUpstreamHeaders, InstanceID: inst.id, Action: act.Kind, AttemptIndex: actx.AttemptIndex(), DurationMicros: time.Since(hSt).Microseconds()})
			if verr := ValidateAction(core.H04OnUpstreamHeaders, act, false); verr != nil {
				return Reject(verr.WithRequestID(rctx.RequestID()))
			}
			if act.Kind != ActionContinue {
				return act
			}
		}
	}
	return Continue()
}

func (e *Engine) runH05(actx *AttemptContext, pipeline *CompiledPipeline, ev core.StreamEvent) Action {
	rctx := actx.Request()
	for _, inst := range pipeline.HookChains[core.H05OnUpstreamData] {
		rctx.setCurrentHook(core.H05OnUpstreamData)
		for _, fn := range inst.h05 {
			hSt := time.Now()
			act := safeCallReq(func() Action { return fn(actx, ev.Clone()) }, rctx.RequestID())
			rctx.recordHook(HookExecutionRecord{Hook: core.H05OnUpstreamData, InstanceID: inst.id, Action: act.Kind, AttemptIndex: actx.AttemptIndex(), DurationMicros: time.Since(hSt).Microseconds()})
			if verr := ValidateAction(core.H05OnUpstreamData, act, false); verr != nil {
				return Reject(verr.WithRequestID(rctx.RequestID()))
			}
			if act.Kind != ActionContinue {
				return act
			}
		}
	}
	return Continue()
}

// runH06 executes ALL H06 cleanup handlers even on error/panic; retry decision is collected across all handlers.
func (e *Engine) runH06(actx *AttemptContext, pipeline *CompiledPipeline) bool {
	rctx := actx.Request()
	suggested := false
	for _, inst := range pipeline.HookChains[core.H06OnUpstreamAttemptEnd] {
		rctx.setCurrentHook(core.H06OnUpstreamAttemptEnd)
		for _, fn := range inst.h06 {
			hSt := time.Now()
			act := safeCallReq(func() Action { return fn(actx) }, rctx.RequestID())
			rctx.recordHook(HookExecutionRecord{Hook: core.H06OnUpstreamAttemptEnd, InstanceID: inst.id, Action: act.Kind, AttemptIndex: actx.AttemptIndex(), DurationMicros: time.Since(hSt).Microseconds()})
			if verr := ValidateAction(core.H06OnUpstreamAttemptEnd, act, false); verr != nil {
				// Cleanup errors are recorded, never skip subsequent cleanup handlers.
				continue
			}
			if act.Kind == ActionSuggestRetry {
				suggested = true
			}
		}
	}
	return suggested
}

func (e *Engine) runH07(sctx *StreamContext, pipeline *CompiledPipeline) Action {
	rctx := sctx.Request()
	for _, inst := range pipeline.HookChains[core.H07OnResponseHeaders] {
		rctx.setCurrentHook(core.H07OnResponseHeaders)
		for _, fn := range inst.h07 {
			hSt := time.Now()
			act := safeCallReq(func() Action { return fn(sctx) }, rctx.RequestID())
			rctx.recordHook(HookExecutionRecord{Hook: core.H07OnResponseHeaders, InstanceID: inst.id, Action: act.Kind, DurationMicros: time.Since(hSt).Microseconds()})
			if verr := ValidateAction(core.H07OnResponseHeaders, act, sctx.Committed()); verr != nil {
				return Reject(verr.WithRequestID(rctx.RequestID()))
			}
			if act.Kind != ActionContinue {
				return act
			}
		}
	}
	return Continue()
}

// runH10Complete executes ALL H10 handlers once without skipping on error or panic.
func (e *Engine) runH10Complete(rctx *RequestContext, pipeline *CompiledPipeline) {
	defer rctx.ClearEncodeCache()
	for _, inst := range pipeline.HookChains[core.H10OnRequestComplete] {
		rctx.setCurrentHook(core.H10OnRequestComplete)
		for _, fn := range inst.h10 {
			hSt := time.Now()
			act := safeCallReq(func() Action { return fn(rctx) }, rctx.RequestID())
			rctx.recordHook(HookExecutionRecord{Hook: core.H10OnRequestComplete, InstanceID: inst.id, Action: act.Kind, DurationMicros: time.Since(hSt).Microseconds()})
			if verr := ValidateAction(core.H10OnRequestComplete, act, true); verr != nil {
				e.recordBaseAudit(context.Background(), rctx.RequestID(), rctx.Identity().TenantID, rctx.Identity().APIKeyID, rctx.PipelineID(), rctx.SnapshotVersion(), "h10_illegal_action", verr.Code)
			}
		}
	}
	if e.traceStore != nil {
		rec := rctx.BuildGatewayTrace()
		_ = e.traceStore.SaveGatewayTrace(context.Background(), rec)
	}
}

func (e *Engine) recordBaseAudit(ctx context.Context, reqID, tenantID, keyID, pipelineID, snapVer, eventType string, code core.ErrorCode) {
	if e.audit == nil {
		return
	}
	e.audit.Record(ctx, core.AuditEvent{
		Timestamp:       time.Now().UTC(),
		RequestID:       reqID,
		TenantID:        tenantID,
		APIKeyID:        keyID,
		PipelineID:      pipelineID,
		SnapshotVersion: snapVer,
		EventType:       eventType,
		ErrorCode:       code,
	})
}

func safeCallReq(fn func() Action, reqID string) (act Action) {
	defer func() {
		if rec := recover(); rec != nil {
			act = Reject(core.NewError(core.CodeInternalError, core.SourceComponent, fmt.Sprintf("component panic recovered: %v", rec), false).WithRequestID(reqID))
		}
	}()
	return fn()
}

func actionToError(act Action, reqID string, defaultCode core.ErrorCode) *core.GatewayError {
	if act.Error != nil {
		return act.Error.WithRequestID(reqID)
	}
	if act.Kind == ActionCancel {
		msg := act.Reason
		if msg == "" {
			msg = "request canceled"
		}
		return core.NewError(core.CodeRequestCanceled, core.SourceComponent, msg, false).WithRequestID(reqID)
	}
	msg := act.Reason
	if msg == "" {
		msg = "request rejected"
	}
	return core.NewError(defaultCode, core.SourceComponent, msg, false).WithRequestID(reqID)
}

func toGatewayError(err error, src core.ErrorSource, defaultCode core.ErrorCode, reqID string) *core.GatewayError {
	var gwErr *core.GatewayError
	if errors.As(err, &gwErr) {
		return gwErr.WithRequestID(reqID)
	}
	if errors.Is(err, context.Canceled) {
		return core.NewError(core.CodeRequestCanceled, core.SourceClient, "request canceled", false).WithRequestID(reqID).WithCause(err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return core.NewError(core.CodeUpstreamTimeout, core.SourceUpstream, "request deadline exceeded", true).WithRequestID(reqID).WithCause(err)
	}
	return core.NewError(defaultCode, src, core.RedactSecrets(err.Error()), false).WithRequestID(reqID).WithCause(err)
}

func buildOpenAIJSONResponse(model, content, reasoning string, toolCalls []core.ToolCallDelta, finishReason string, usage core.Usage) []byte {
	if finishReason == "" {
		finishReason = "stop"
	}
	msg := map[string]any{
		"role":    "assistant",
		"content": content,
	}
	if reasoning != "" {
		msg["reasoning_content"] = reasoning
	}
	if len(toolCalls) > 0 {
		tcs := make([]map[string]any, 0, len(toolCalls))
		for _, tc := range toolCalls {
			tcs = append(tcs, map[string]any{
				"id":   tc.ID,
				"type": tc.Type,
				"function": map[string]any{
					"name":      tc.Name,
					"arguments": tc.ArgumentsDelta,
				},
			})
		}
		msg["tool_calls"] = tcs
	}
	payload := map[string]any{
		"id":    "chatcmpl-gw",
		"model": model,
		"choices": []map[string]any{
			{
				"index":         0,
				"message":       msg,
				"finish_reason": finishReason,
			},
		},
		"usage": usage,
	}
	b, _ := json.Marshal(payload)
	return b
}

func formatOpenAISSE(ev core.StreamEvent) []byte {
	if ev.EventType == "done" {
		return []byte("data: [DONE]\n\n")
	}
	delta := map[string]any{}
	if ev.Content != "" {
		delta["content"] = ev.Content
	}
	if ev.Reasoning != "" {
		delta["reasoning_content"] = ev.Reasoning
	}
	if len(ev.ToolDeltas) > 0 {
		tcs := make([]map[string]any, 0, len(ev.ToolDeltas))
		for _, tc := range ev.ToolDeltas {
			tcs = append(tcs, map[string]any{
				"index": tc.Index,
				"id":    tc.ID,
				"type":  tc.Type,
				"function": map[string]any{
					"name":      tc.Name,
					"arguments": tc.ArgumentsDelta,
				},
			})
		}
		delta["tool_calls"] = tcs
	}
	var choices []map[string]any
	if len(delta) > 0 || ev.FinishReason != "" {
		var fr any = nil
		if ev.FinishReason != "" {
			fr = ev.FinishReason
		}
		choices = []map[string]any{
			{
				"index":         0,
				"delta":         delta,
				"finish_reason": fr,
			},
		}
	}
	frame := map[string]any{
		"id":      ev.ID,
		"model":   ev.Model,
		"choices": choices,
	}
	if ev.Usage != nil {
		frame["usage"] = ev.Usage
	}
	b, _ := json.Marshal(frame)
	return []byte(fmt.Sprintf("data: %s\n\n", b))
}

func formatOpenAISSEError(err *core.GatewayError) []byte {
	return []byte(fmt.Sprintf("event: error\ndata: %s\n\n", core.ToOpenAIErrorJSON(err)))
}
