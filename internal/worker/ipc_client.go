package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/resources"
	"github.com/lelin1997/llm_gateway/internal/telemetry"
	sdk "github.com/lelin1997/llm_gateway/pkg/componentsdk"
)

const (
	defaultMaxInflight = 512
	maxRecursionDepth  = 1
	maxInvocationsTTL  = 60 * time.Second
	maxInvocationCap   = 32768
)

type invocationRecord struct {
	InvocationID string
	RequestID    string
	TraceID      string
	AttemptID    string
	TenantID     string
	InstanceID   string
	ExpiresAt    time.Time
}

type WorkerMeta struct {
	ComponentID       string
	Version           string
	PackageDigest     string
	Generation        uint64
	AllowedCaps       map[string]bool
	Descriptor        *telemetry.PackageDescriptorSnapshot
	AllowedStateViews map[string]core.StateViewSpec
}

// ActiveCallScope binds an inflight request/instance to its trusted Master tenant & declared services.
type ActiveCallScope struct {
	TenantID        string
	RequestID       string
	APIKeyID        string
	InstanceID      string
	AllowedServices map[string]bool
}

// IPCClient wraps one persistent multiplexed UDS connection to a Worker process.
type IPCClient struct {
	mux         *sdk.MuxConn
	sem         chan struct{}
	deps        ServiceDeps
	scopesMu      sync.RWMutex
	scopes        map[string]ActiveCallScope // keyed by instanceID + "|" + requestID
	recentTenants map[string]time.Time       // keyed by instanceID + "|" + tenantID (TTL verified for aggregated metrics)
	allowedSv     map[string]bool            // static manifest/handshake service allowlist for this worker
	metaMu        sync.RWMutex
	meta        WorkerMeta
	invMu       sync.Mutex
	invocations map[string]invocationRecord
	invOrder    []string
	wireVer     atomic.Uint32
}

type ServiceDeps struct {
	Metrics        core.MetricsSink
	Audit          core.AuditSink
	AuxClient      core.AuxiliaryClient
	Resources      *resources.Registry
	Telemetry      *telemetry.Ingester
	TelemetryStore telemetry.Store
	ReplicaID      string
}

func NewIPCClient(conn net.Conn, allowedServices []string, deps ServiceDeps, maxInflight int) *IPCClient {
	if maxInflight <= 0 {
		maxInflight = defaultMaxInflight
	}
	svMap := make(map[string]bool, len(allowedServices))
	for _, s := range allowedServices {
		svMap[s] = true
	}
	c := &IPCClient{
		sem:           make(chan struct{}, maxInflight),
		deps:          deps,
		scopes:        make(map[string]ActiveCallScope),
		recentTenants: make(map[string]time.Time),
		allowedSv:     svMap,
		invocations:   make(map[string]invocationRecord),
	}
	c.wireVer.Store(uint32(sdk.WireVersion1))
	c.mux = sdk.NewMuxConn(conn, c.handleReverseFrame)
	return c
}

func (c *IPCClient) SetWorkerMeta(meta WorkerMeta) {
	if c == nil {
		return
	}
	c.metaMu.Lock()
	c.meta = meta
	c.metaMu.Unlock()
}

func (c *IPCClient) recordInvocation(req sdk.InvokeHookReq, tenantID string) {
	if c == nil || req.InvocationID == "" {
		return
	}
	rec := invocationRecord{
		InvocationID: req.InvocationID,
		RequestID:    req.RequestID,
		TraceID:      req.TraceID,
		AttemptID:    req.AttemptID,
		TenantID:     tenantID,
		InstanceID:   req.InstanceID,
		ExpiresAt:    time.Now().Add(maxInvocationsTTL),
	}
	c.invMu.Lock()
	if c.invocations == nil {
		c.invocations = make(map[string]invocationRecord)
	}
	for len(c.invOrder) >= maxInvocationCap {
		old := c.invOrder[0]
		c.invOrder = c.invOrder[1:]
		delete(c.invocations, old)
	}
	if _, exists := c.invocations[rec.InvocationID]; !exists {
		c.invOrder = append(c.invOrder, rec.InvocationID)
	}
	c.invocations[rec.InvocationID] = rec
	c.invMu.Unlock()
}

func (c *IPCClient) lookupInvocation(invID string) (invocationRecord, bool) {
	if c == nil || invID == "" {
		return invocationRecord{}, false
	}
	now := time.Now()
	c.invMu.Lock()
	defer c.invMu.Unlock()
	rec, ok := c.invocations[invID]
	if !ok {
		return invocationRecord{}, false
	}
	if now.After(rec.ExpiresAt) {
		delete(c.invocations, invID)
		return invocationRecord{}, false
	}
	return rec, true
}

func (c *IPCClient) WireVersion() uint8 {
	if c == nil {
		return sdk.WireVersion1
	}
	if v := uint8(c.wireVer.Load()); v == sdk.WireVersion2 {
		return sdk.WireVersion2
	}
	return sdk.WireVersion1
}

func (c *IPCClient) SetWireVersion(ver uint8) {
	if c == nil {
		return
	}
	if ver == sdk.WireVersion2 {
		c.wireVer.Store(uint32(sdk.WireVersion2))
	} else {
		c.wireVer.Store(uint32(sdk.WireVersion1))
	}
}

func (c *IPCClient) Close() error {
	if c == nil || c.mux == nil {
		return nil
	}
	return c.mux.Close()
}

func (c *IPCClient) Done() <-chan struct{} {
	return c.mux.Done()
}

func (c *IPCClient) registerScope(s ActiveCallScope) {
	c.scopesMu.Lock()
	if c.scopes == nil {
		c.scopes = make(map[string]ActiveCallScope)
	}
	c.scopes[s.InstanceID+"|"+s.RequestID] = s
	if s.TenantID != "" {
		if c.recentTenants == nil {
			c.recentTenants = make(map[string]time.Time)
		}
		if len(c.recentTenants) >= 8192 {
			now := time.Now()
			for k, exp := range c.recentTenants {
				if now.After(exp) {
					delete(c.recentTenants, k)
				}
			}
		}
		c.recentTenants[s.InstanceID+"|"+s.TenantID] = time.Now().Add(5 * time.Minute)
	}
	c.scopesMu.Unlock()
}

func (c *IPCClient) isAuthorizedRecentTenant(instanceID, tenantID string) bool {
	if tenantID == "" {
		return true
	}
	now := time.Now()
	c.scopesMu.RLock()
	exp, ok := c.recentTenants[instanceID+"|"+tenantID]
	c.scopesMu.RUnlock()
	return ok && !now.After(exp)
}

func (c *IPCClient) unregisterScope(instanceID, requestID string) {
	c.scopesMu.Lock()
	delete(c.scopes, instanceID+"|"+requestID)
	c.scopesMu.Unlock()
}

func (c *IPCClient) Handshake(ctx context.Context, generation uint64, preferredProto ...string) (sdk.HandshakeResp, error) {
	pref := sdk.SDKProtocolV2
	if len(preferredProto) > 0 && preferredProto[0] != "" {
		pref = preferredProto[0]
	}
	supported := []string{sdk.SDKProtocolV2, sdk.SDKProtocolVersion}
	if pref == sdk.SDKProtocolVersion {
		supported = []string{sdk.SDKProtocolVersion}
	}
	frame, err := c.mux.Call(ctx, sdk.FrameHandshakeReq, sdk.HandshakeReq{
		ProtocolVersion:    pref,
		SupportedProtocols: supported,
		HostCapabilities:   []string{"telemetry_batch@1", "scoped_state@1", "approved_detector_call", "inc_metric", "record_audit"},
		Generation:         generation,
	})
	if err != nil {
		return sdk.HandshakeResp{}, err
	}
	var resp sdk.HandshakeResp
	if err := sdk.UnmarshalPayload(frame.Payload, &resp); err != nil {
		return sdk.HandshakeResp{}, err
	}
	c.SetWireVersion(sdk.WireVersionForProtocol(resp.ProtocolVersion))
	return resp, nil
}

func (c *IPCClient) Health(ctx context.Context) (sdk.HealthResp, error) {
	frame, err := c.mux.Call(ctx, sdk.FrameHealthReq, sdk.HealthReq{})
	if err != nil {
		return sdk.HealthResp{}, err
	}
	var resp sdk.HealthResp
	if err := sdk.UnmarshalPayload(frame.Payload, &resp); err != nil {
		return sdk.HealthResp{}, err
	}
	return resp, nil
}

func (c *IPCClient) ConfigureInstance(ctx context.Context, instanceID string, generation uint64, cfg map[string]any) error {
	frame, err := c.mux.Call(ctx, sdk.FrameConfigureReq, sdk.ConfigureInstanceReq{
		InstanceID: instanceID,
		Generation: generation,
		Config:     cfg,
	})
	if err != nil {
		return err
	}
	var resp sdk.ConfigureInstanceResp
	if err := sdk.UnmarshalPayload(frame.Payload, &resp); err != nil {
		return err
	}
	if !resp.OK {
		return errors.New(resp.Error)
	}
	return nil
}

func (c *IPCClient) ReleaseInstance(ctx context.Context, instanceID string, generation uint64) error {
	frame, err := c.mux.Call(ctx, sdk.FrameReleaseReq, sdk.ReleaseInstanceReq{
		InstanceID: instanceID,
		Generation: generation,
	})
	if err != nil {
		return err
	}
	var resp sdk.ReleaseInstanceResp
	if err := sdk.UnmarshalPayload(frame.Payload, &resp); err != nil {
		return err
	}
	return nil
}

func (c *IPCClient) Shutdown(ctx context.Context) error {
	_, err := c.mux.Call(ctx, sdk.FrameShutdownReq, sdk.ShutdownReq{Graceful: true})
	return err
}

func (c *IPCClient) InvokeHook(ctx context.Context, scope ActiveCallScope, req sdk.InvokeHookReq) (sdk.InvokeHookResp, error) {
	// Bounded queue/concurrency backpressure
	select {
	case c.sem <- struct{}{}:
		defer func() { <-c.sem }()
	case <-ctx.Done():
		return sdk.InvokeHookResp{}, core.NewError(core.CodeServiceUnavailable, core.SourceComponent, "worker IPC queue saturated or request deadline exceeded", true).WithRequestID(req.RequestID)
	}

	c.registerScope(scope)
	defer c.unregisterScope(scope.InstanceID, req.RequestID)
	c.recordInvocation(req, scope.TenantID)

	ver := c.WireVersion()
	var assignedID uint64
	frame, callID, err := c.mux.CallWithIDVersion(ctx, sdk.FrameHookReq, ver, func(id uint64) ([]byte, error) {
		req.CallID = id
		return sdk.EncodeInvokeHookReq(ver, req)
	}, func(id uint64) {
		assignedID = id
	})
	if err != nil {
		if assignedID != 0 {
			_ = c.mux.Notify(sdk.FrameCancel, sdk.CancelCallMsg{
				TargetCallID: assignedID,
				Reason:       err.Error(),
			})
		}
		_ = callID
		return sdk.InvokeHookResp{}, err
	}

	resp, err := sdk.DecodeInvokeHookResp(frame.Version, frame.Payload)
	if err != nil {
		return sdk.InvokeHookResp{}, fmt.Errorf("decode worker hook response: %w", err)
	}
	return resp, nil
}

func (c *IPCClient) handleReverseFrame(ctx context.Context, frame sdk.Frame) (sdk.Frame, bool, error) {
	switch frame.Type {
	case sdk.FrameTelemetryBatch:
		c.handleTelemetryBatch(frame)
		return sdk.Frame{}, false, nil
	case sdk.FrameStateReq:
		return c.handleStateReq(ctx, frame), true, nil
	case sdk.FrameServiceReq:
	default:
		return sdk.Frame{}, false, nil
	}
	respVer := frame.Version
	if respVer == 0 {
		respVer = c.WireVersion()
	}
	req, derr := sdk.DecodeServiceCallReq(frame.Version, frame.Payload)
	if derr != nil {
		return makeServiceErr(respVer, string(core.CodeInvalidRequest), "invalid service RPC payload"), true, nil
	}
	if !c.allowedSv[req.Service] {
		return makeServiceErr(respVer, "FORBIDDEN_SERVICE", fmt.Sprintf("component is not authorized for service %q", req.Service)), true, nil
	}
	if req.RecursionDepth > maxRecursionDepth {
		return makeServiceErr(respVer, "RECURSION_LIMIT", "auxiliary call recursion limit exceeded"), true, nil
	}

	// Verify active request scope (unless pure instance telemetry)
	c.scopesMu.RLock()
	scope, hasScope := c.scopes[req.InstanceID+"|"+req.RequestID]
	c.scopesMu.RUnlock()
	if !hasScope && req.Service == "approved_detector_call" {
		return makeServiceErr(respVer, "INVALID_CALL_SCOPE", "reverse detector call requires active request scope"), true, nil
	}

	switch req.Service {
	case "inc_metric":
		if c.deps.Metrics != nil && req.MetricName != "" {
			val := req.Value
			if val == 0 {
				val = 1
			}
			c.deps.Metrics.IncCounter(req.MetricName, req.Labels, val)
		}
		b, _ := sdk.EncodeServiceCallResp(respVer, sdk.ServiceCallResp{OK: true})
		return sdk.Frame{Type: sdk.FrameServiceResp, Version: respVer, Payload: b}, true, nil

	case "record_audit":
		if c.deps.Audit != nil && req.EventType != "" {
			c.deps.Audit.Record(ctx, core.AuditEvent{
				Timestamp: time.Now().UTC(),
				RequestID: req.RequestID,
				TenantID:  scope.TenantID,
				APIKeyID:  scope.APIKeyID,
				EventType: req.EventType,
				Outcome:   req.Outcome,
				Metadata:  req.Metadata,
			})
		}
		b, _ := sdk.EncodeServiceCallResp(respVer, sdk.ServiceCallResp{OK: true})
		return sdk.Frame{Type: sdk.FrameServiceResp, Version: respVer, Payload: b}, true, nil

	case "approved_detector_call":
		if c.deps.Resources == nil || c.deps.AuxClient == nil {
			return makeServiceErr(respVer, string(core.CodeServiceUnavailable), "approved detector transport or resource catalog unavailable"), true, nil
		}
		res, err := c.deps.Resources.GetAuthorized(scope.TenantID, req.ResourceID, "")
		if err != nil {
			return makeServiceErr(respVer, string(core.CodePolicyViolation), err.Error()), true, nil
		}
		callCtx := ctx
		var cancel context.CancelFunc
		if req.DeadlineUnixMilli > 0 {
			dl := time.UnixMilli(req.DeadlineUnixMilli)
			callCtx, cancel = context.WithDeadline(ctx, dl)
		} else {
			callCtx, cancel = context.WithTimeout(ctx, 2*time.Second)
		}
		defer cancel()

		outBody := req.Body
		if res.Protocol == "openai_compatible" {
			sysPrompt := res.SystemPrompt
			if strings.TrimSpace(sysPrompt) == "" {
				sysPrompt = `You are a strict safety classifier. Reply ONLY JSON: {"action":"allow"|"block","reason":"short reason"}.`
			}
			outBody, _ = json.Marshal(map[string]any{
				"model":       res.Model,
				"temperature": 0,
				"messages": []map[string]string{
					{"role": "system", "content": sysPrompt},
					{"role": "user", "content": string(req.Body)},
				},
			})
		}
		hdrs := make(http.Header)
		hdrs.Set("Content-Type", "application/json")
		status, body, derr := c.deps.AuxClient.Do(callCtx, core.AuxiliaryHTTPRequest{
			TenantID:               scope.TenantID,
			Method:                 http.MethodPost,
			URL:                    res.EndpointURL,
			Headers:                hdrs,
			Body:                   outBody,
			Timeout:                time.Until(deadlineOrDefault(req.DeadlineUnixMilli)),
			CredentialRef:          res.CredentialRef,
			AllowPrivateAuthorized: res.AllowPrivate,
		})
		if derr != nil {
			return makeServiceErr(respVer, string(core.CodeServiceUnavailable), core.RedactSecrets(derr.Error())), true, nil
		}
		if res.Protocol == "openai_compatible" && status >= 200 && status < 300 {
			var oaResp struct {
				Choices []struct {
					Message struct {
						Content string `json:"content"`
					} `json:"message"`
				} `json:"choices"`
			}
			if jerr := json.Unmarshal(body, &oaResp); jerr == nil && len(oaResp.Choices) > 0 {
				content := strings.TrimSpace(oaResp.Choices[0].Message.Content)
				if start := strings.IndexByte(content, '{'); start >= 0 {
					if end := strings.LastIndexByte(content, '}'); end > start {
						body = []byte(content[start : end+1])
					}
				}
			}
		}
		b, _ := sdk.EncodeServiceCallResp(respVer, sdk.ServiceCallResp{
			OK:         true,
			StatusCode: status,
			Body:       body,
		})
		return sdk.Frame{Type: sdk.FrameServiceResp, Version: respVer, Payload: b}, true, nil

	default:
		return makeServiceErr(respVer, "UNKNOWN_SERVICE", fmt.Sprintf("unsupported service %q", req.Service)), true, nil
	}
}

func deadlineOrDefault(ms int64) time.Time {
	if ms > 0 {
		return time.UnixMilli(ms)
	}
	return time.Now().Add(2 * time.Second)
}

func makeServiceErr(ver uint8, code, msg string) sdk.Frame {
	b, _ := sdk.EncodeServiceCallResp(ver, sdk.ServiceCallResp{
		OK:        false,
		ErrorCode: code,
		Error:     msg,
	})
	return sdk.Frame{Type: sdk.FrameServiceResp, Version: ver, Payload: b}
}

func (c *IPCClient) handleTelemetryBatch(frame sdk.Frame) {
	if c.deps.Telemetry == nil {
		return
	}
	if len(frame.Payload) > sdk.MaxTelemetryFrameBytes {
		c.deps.Telemetry.RecordInvalid(1)
		return
	}
	var msg sdk.TelemetryBatchMsg
	if err := sdk.UnmarshalPayload(frame.Payload, &msg); err != nil {
		c.deps.Telemetry.RecordInvalid(1)
		return
	}
	c.metaMu.RLock()
	meta := c.meta
	c.metaMu.RUnlock()

	if len(meta.AllowedCaps) > 0 && !meta.AllowedCaps["telemetry_batch@1"] && !meta.AllowedCaps["telemetry_batch"] {
		c.deps.Telemetry.RecordInvalid(1)
		return
	}

	repID := c.deps.ReplicaID
	if repID == "" {
		repID = "local"
	}
	batch := telemetry.TelemetryBatch{
		BatchID:          msg.BatchID,
		ComponentID:      meta.ComponentID,
		InstanceID:       msg.InstanceID,
		ComponentVersion: meta.Version,
		PackageDigest:    meta.PackageDigest,
		WorkerGeneration: meta.Generation,
		ReplicaID:        repID,
	}

	for _, lg := range msg.Logs {
		tenantScope := ""
		reqID := ""
		traceID := ""
		attemptID := ""
		instID := lg.InstanceID
		if lg.InvocationID != "" {
			inv, ok := c.lookupInvocation(lg.InvocationID)
			if !ok || (instID != "" && inv.InstanceID != instID) {
				c.deps.Telemetry.RecordLateRejected(1)
				continue
			}
			tenantScope = inv.TenantID
			reqID = inv.RequestID
			traceID = inv.TraceID
			attemptID = inv.AttemptID
			instID = inv.InstanceID
		}
		batch.Logs = append(batch.Logs, telemetry.ComponentLogRecord{
			ID:               lg.ID,
			Source:           "component",
			ComponentID:      meta.ComponentID,
			InstanceID:       instID,
			ComponentVersion: meta.Version,
			PackageDigest:    meta.PackageDigest,
			WorkerGeneration: meta.Generation,
			ReplicaID:        repID,
			TenantScope:      tenantScope,
			RequestID:        reqID,
			TraceID:          traceID,
			InvocationID:     lg.InvocationID,
			AttemptID:        attemptID,
			Level:            lg.Level,
			Message:          lg.Message,
			Attrs:            lg.Attrs,
			Candidate:        lg.Candidate,
			Timestamp:        time.UnixMilli(lg.TimestampMS).UTC(),
		})
	}

	for _, sp := range msg.Spans {
		if sp.InvocationID == "" {
			c.deps.Telemetry.RecordInvalid(1)
			continue
		}
		inv, ok := c.lookupInvocation(sp.InvocationID)
		if !ok || (sp.InstanceID != "" && inv.InstanceID != sp.InstanceID) {
			c.deps.Telemetry.RecordLateRejected(1)
			continue
		}
		batch.Spans = append(batch.Spans, telemetry.ComponentSpanRecord{
			SpanID:           sp.SpanID,
			ParentSpanID:     sp.ParentSpanID,
			Name:             sp.Name,
			ComponentID:      meta.ComponentID,
			InstanceID:       inv.InstanceID,
			ComponentVersion: meta.Version,
			WorkerGeneration: meta.Generation,
			ReplicaID:        repID,
			TenantScope:      inv.TenantID,
			RequestID:        inv.RequestID,
			TraceID:          inv.TraceID,
			InvocationID:     inv.InvocationID,
			AttemptID:        inv.AttemptID,
			StartTime:        time.Unix(0, sp.StartUnixNano).UTC(),
			DurationMicros:   sp.DurationMicros,
			Status:           sp.Status,
			StatusMessage:    sp.StatusMessage,
			Attrs:            sp.Attrs,
		})
	}

	for _, mp := range msg.Metrics {
		// Force Master-verified identity & reject any spoofed tenant scope this Worker never served.
		tenantScope := ""
		if mp.TenantScope != "" {
			if !c.isAuthorizedRecentTenant(mp.InstanceID, mp.TenantScope) {
				c.deps.Telemetry.RecordLateRejected(1)
				continue
			}
			tenantScope = mp.TenantScope
		}
		batch.Metrics = append(batch.Metrics, telemetry.MetricPointRecord{
			ComponentID:      meta.ComponentID,
			InstanceID:       mp.InstanceID,
			ComponentVersion: meta.Version,
			ReplicaID:        repID,
			TenantScope:      tenantScope,
			MetricName:       mp.MetricName,
			MetricType:       mp.MetricType,
			BucketStart:      time.Unix(mp.BucketUnixSec, 0).UTC(),
			Dimensions:       mp.Dimensions,
			Count:            mp.Count,
			Value:            mp.Value,
			Min:              mp.Min,
			Max:              mp.Max,
			HistBounds:       mp.HistBounds,
			HistCounts:       mp.HistCounts,
			Candidate:        mp.Candidate,
		})
	}
	c.deps.Telemetry.Enqueue(batch, meta.Descriptor)
}

func (c *IPCClient) handleStateReq(ctx context.Context, frame sdk.Frame) sdk.Frame {
	ver := frame.Version
	if ver == 0 {
		ver = c.WireVersion()
	}
	makeErr := func(code, msg string) sdk.Frame {
		b, _ := sdk.MarshalPayload(sdk.StateOpResp{OK: false, ErrorCode: code, Error: msg})
		return sdk.Frame{Type: sdk.FrameStateResp, Version: ver, Payload: b}
	}
	if c.deps.TelemetryStore == nil {
		return makeErr(string(core.CodeServiceUnavailable), "scoped state store unavailable")
	}
	var req sdk.StateOpReq
	if err := sdk.UnmarshalPayload(frame.Payload, &req); err != nil {
		return makeErr(string(core.CodeInvalidRequest), "invalid state request payload")
	}

	c.metaMu.RLock()
	meta := c.meta
	c.metaMu.RUnlock()

	if !meta.AllowedCaps["scoped_state@1"] && !meta.AllowedCaps["scoped_state"] {
		return makeErr("FORBIDDEN_CAPABILITY", "component not authorized for scoped_state@1 capability")
	}
	if len(meta.AllowedStateViews) == 0 {
		return makeErr("FORBIDDEN_STATE_VIEW", "component declared no state_views in manifest")
	}
	sv, ok := meta.AllowedStateViews[req.StateKey]
	if !ok {
		return makeErr("FORBIDDEN_STATE_VIEW", fmt.Sprintf("undeclared state view %q", req.StateKey))
	}

	// Verify active request scope when RequestID provided, and forbid arbitrary tenant spoofing
	trustedTenant := ""
	if req.RequestID != "" {
		c.scopesMu.RLock()
		scope, hasScope := c.scopes[req.InstanceID+"|"+req.RequestID]
		c.scopesMu.RUnlock()
		if !hasScope {
			return makeErr("INVALID_CALL_SCOPE", "state access requires active request scope")
		}
		if req.TenantScope != "" && req.TenantScope != scope.TenantID {
			return makeErr("FORBIDDEN_TENANT_SCOPE", "cross-tenant state access denied")
		}
		if sv.TenantScoped {
			trustedTenant = scope.TenantID
		}
	} else if sv.TenantScoped || req.TenantScope != "" {
		return makeErr("FORBIDDEN_TENANT_SCOPE", "tenant-scoped state requires active request context")
	}

	switch req.Op {
	case "get":
		rec, found, err := c.deps.TelemetryStore.GetState(ctx, meta.ComponentID, req.InstanceID, trustedTenant, req.StateKey)
		if err != nil {
			return makeErr(string(core.CodeServiceUnavailable), core.RedactSecrets(err.Error()))
		}
		b, _ := sdk.MarshalPayload(sdk.StateOpResp{
			OK:       true,
			Found:    found,
			Revision: rec.Revision,
			Payload:  rec.Payload,
		})
		return sdk.Frame{Type: sdk.FrameStateResp, Version: ver, Payload: b}

	case "cas":
		repID := c.deps.ReplicaID
		if repID == "" {
			repID = "local"
		}
		updated, err := c.deps.TelemetryStore.CompareAndSetState(ctx, req.ExpectedRev, telemetry.ScopedStateRecord{
			ComponentID:      meta.ComponentID,
			InstanceID:       req.InstanceID,
			TenantScope:      trustedTenant,
			StateKey:         req.StateKey,
			ReleaseID:        req.ReleaseID,
			SchemaVersion:    req.SchemaVersion,
			Payload:          req.Payload,
			UpdatedByReplica: repID,
		})
		if err == telemetry.ErrStateRevisionConflict {
			b, _ := sdk.MarshalPayload(sdk.StateOpResp{OK: false, Conflict: true, ErrorCode: "STATE_CONFLICT", Error: err.Error()})
			return sdk.Frame{Type: sdk.FrameStateResp, Version: ver, Payload: b}
		}
		if err != nil {
			return makeErr(string(core.CodeServiceUnavailable), core.RedactSecrets(err.Error()))
		}
		b, _ := sdk.MarshalPayload(sdk.StateOpResp{
			OK:       true,
			Found:    true,
			Revision: updated.Revision,
			Payload:  updated.Payload,
		})
		return sdk.Frame{Type: sdk.FrameStateResp, Version: ver, Payload: b}

	default:
		return makeErr(string(core.CodeInvalidRequest), fmt.Sprintf("unsupported state op %q", req.Op))
	}
}

func FileSHA256(path string) (string, error) {
	b, err := readFileLimited(path, 128<<20)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}
