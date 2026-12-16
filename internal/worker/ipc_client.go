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
	"time"

	"llm-gateway/internal/core"
	"llm-gateway/internal/resources"
	sdk "llm-gateway/pkg/componentsdk"
)

const (
	defaultMaxInflight = 512
	maxRecursionDepth  = 1
)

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
	mux       *sdk.MuxConn
	sem       chan struct{}
	deps      ServiceDeps
	scopesMu  sync.RWMutex
	scopes    map[string]ActiveCallScope // keyed by instanceID + "|" + requestID
	allowedSv map[string]bool            // static manifest/handshake service allowlist for this worker
}

type ServiceDeps struct {
	Metrics   core.MetricsSink
	Audit     core.AuditSink
	AuxClient core.AuxiliaryClient
	Resources *resources.Registry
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
		sem:       make(chan struct{}, maxInflight),
		deps:      deps,
		scopes:    make(map[string]ActiveCallScope),
		allowedSv: svMap,
	}
	c.mux = sdk.NewMuxConn(conn, c.handleReverseFrame)
	return c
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
	c.scopes[s.InstanceID+"|"+s.RequestID] = s
	c.scopesMu.Unlock()
}

func (c *IPCClient) unregisterScope(instanceID, requestID string) {
	c.scopesMu.Lock()
	delete(c.scopes, instanceID+"|"+requestID)
	c.scopesMu.Unlock()
}

func (c *IPCClient) Handshake(ctx context.Context, generation uint64) (sdk.HandshakeResp, error) {
	frame, err := c.mux.Call(ctx, sdk.FrameHandshakeReq, sdk.HandshakeReq{
		ProtocolVersion: sdk.SDKProtocolVersion,
		Generation:      generation,
	})
	if err != nil {
		return sdk.HandshakeResp{}, err
	}
	var resp sdk.HandshakeResp
	if err := sdk.UnmarshalPayload(frame.Payload, &resp); err != nil {
		return sdk.HandshakeResp{}, err
	}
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

	var assignedID uint64
	frame, callID, err := c.mux.CallWithID(ctx, sdk.FrameHookReq, func(id uint64) ([]byte, error) {
		req.CallID = id
		return sdk.MarshalPayload(req)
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

	var resp sdk.InvokeHookResp
	if err := sdk.UnmarshalPayload(frame.Payload, &resp); err != nil {
		return sdk.InvokeHookResp{}, fmt.Errorf("decode worker hook response: %w", err)
	}
	return resp, nil
}

func (c *IPCClient) handleReverseFrame(ctx context.Context, frame sdk.Frame) (sdk.Frame, bool, error) {
	if frame.Type != sdk.FrameServiceReq {
		return sdk.Frame{}, false, nil
	}
	var req sdk.ServiceCallReq
	if err := sdk.UnmarshalPayload(frame.Payload, &req); err != nil {
		return makeServiceErr(string(core.CodeInvalidRequest), "invalid service RPC payload"), true, nil
	}
	if !c.allowedSv[req.Service] {
		return makeServiceErr("FORBIDDEN_SERVICE", fmt.Sprintf("component is not authorized for service %q", req.Service)), true, nil
	}
	if req.RecursionDepth > maxRecursionDepth {
		return makeServiceErr("RECURSION_LIMIT", "auxiliary call recursion limit exceeded"), true, nil
	}

	// Verify active request scope (unless pure instance telemetry)
	c.scopesMu.RLock()
	scope, hasScope := c.scopes[req.InstanceID+"|"+req.RequestID]
	c.scopesMu.RUnlock()
	if !hasScope && req.Service == "approved_detector_call" {
		return makeServiceErr("INVALID_CALL_SCOPE", "reverse detector call requires active request scope"), true, nil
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
		b, _ := sdk.MarshalPayload(sdk.ServiceCallResp{OK: true})
		return sdk.Frame{Type: sdk.FrameServiceResp, Payload: b}, true, nil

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
		b, _ := sdk.MarshalPayload(sdk.ServiceCallResp{OK: true})
		return sdk.Frame{Type: sdk.FrameServiceResp, Payload: b}, true, nil

	case "approved_detector_call":
		if c.deps.Resources == nil || c.deps.AuxClient == nil {
			return makeServiceErr(string(core.CodeServiceUnavailable), "approved detector transport or resource catalog unavailable"), true, nil
		}
		res, err := c.deps.Resources.GetAuthorized(scope.TenantID, req.ResourceID, "")
		if err != nil {
			return makeServiceErr(string(core.CodePolicyViolation), err.Error()), true, nil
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
			Method:                 http.MethodPost,
			URL:                    res.EndpointURL,
			Headers:                hdrs,
			Body:                   outBody,
			Timeout:                time.Until(deadlineOrDefault(req.DeadlineUnixMilli)),
			CredentialRef:          res.CredentialRef,
			AllowPrivateAuthorized: res.AllowPrivate,
		})
		if derr != nil {
			return makeServiceErr(string(core.CodeServiceUnavailable), core.RedactSecrets(derr.Error())), true, nil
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
		b, _ := sdk.MarshalPayload(sdk.ServiceCallResp{
			OK:         true,
			StatusCode: status,
			Body:       body,
		})
		return sdk.Frame{Type: sdk.FrameServiceResp, Payload: b}, true, nil

	default:
		return makeServiceErr("UNKNOWN_SERVICE", fmt.Sprintf("unsupported service %q", req.Service)), true, nil
	}
}

func deadlineOrDefault(ms int64) time.Time {
	if ms > 0 {
		return time.UnixMilli(ms)
	}
	return time.Now().Add(2 * time.Second)
}

func makeServiceErr(code, msg string) sdk.Frame {
	b, _ := sdk.MarshalPayload(sdk.ServiceCallResp{
		OK:        false,
		ErrorCode: code,
		Error:     msg,
	})
	return sdk.Frame{Type: sdk.FrameServiceResp, Payload: b}
}

func FileSHA256(path string) (string, error) {
	b, err := readFileLimited(path, 128<<20)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}
