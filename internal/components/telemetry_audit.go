package components

import (
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
)

const TelemetryAuditType = "telemetry_audit"

// TelemetryAudit emits sanitized metrics and audit records without storing raw prompts or credentials.
type TelemetryAudit struct {
	id   string
	deps kernel.ComponentDeps
}

func TelemetryAuditDescriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{
		Type:        TelemetryAuditType,
		Version:     "1.0.0",
		Description: "遥测与审计记录器，脱敏采集请求指标、耗时与安全审计事件",
		Schema: core.ConfigSchema{
			Fields: []core.FieldSchema{},
		},
		MountedHooks: []core.HookID{
			core.H01OnRequestHeaders,
			core.H06OnUpstreamAttemptEnd,
			core.H10OnRequestComplete,
		},
	}
}

func NewTelemetryAudit(id string, _ map[string]any, deps kernel.ComponentDeps) (kernel.Component, error) {
	return &TelemetryAudit{id: id, deps: deps}, nil
}

func (t *TelemetryAudit) Descriptor() core.ComponentDescriptor {
	return TelemetryAuditDescriptor()
}

func (t *TelemetryAudit) Register(r kernel.Registrar) {
	r.OnRequestHeaders(t.onRequestHeaders)
	r.OnUpstreamAttemptEnd(t.onAttemptEnd)
	r.OnRequestComplete(t.onRequestComplete)
}

func (t *TelemetryAudit) onRequestHeaders(rctx *kernel.RequestContext) kernel.Action {
	rctx.ComponentState(t.id)["start_time"] = time.Now()
	if t.deps.Metrics != nil {
		t.deps.Metrics.IncCounter("gateway_requests_total", map[string]string{
			"tenant":   rctx.Identity().TenantID,
			"pipeline": rctx.PipelineID(),
		}, 1)
	}
	return kernel.Continue()
}

func (t *TelemetryAudit) onAttemptEnd(actx *kernel.AttemptContext) kernel.Action {
	if t.deps.Audit != nil {
		target, _ := actx.Target()
		var errCode core.ErrorCode
		if actx.Error() != nil {
			errCode = actx.Error().Code
		}
		u := actx.AttemptUsage()
		t.deps.Audit.Record(actx.Request().Context(), core.AuditEvent{
			Timestamp:       time.Now().UTC(),
			RequestID:       actx.Request().RequestID(),
			TenantID:        actx.Request().Identity().TenantID,
			APIKeyID:        actx.Request().Identity().APIKeyID,
			PipelineID:      actx.Request().PipelineID(),
			SnapshotVersion: actx.Request().SnapshotVersion(),
			EventType:       "upstream_attempt_end",
			Outcome:         string(actx.Outcome()),
			ErrorCode:       errCode,
			Model:           target.Model,
			Channel:         target.Channel,
			AttemptIndex:    actx.AttemptIndex(),
			Usage:           &u,
		})
	}
	return kernel.Continue()
}

func (t *TelemetryAudit) onRequestComplete(rctx *kernel.RequestContext) kernel.Action {
	if start, ok := rctx.ComponentState(t.id)["start_time"].(time.Time); ok && t.deps.Metrics != nil {
		t.deps.Metrics.ObserveHistogram("gateway_request_duration_ms", map[string]string{
			"tenant":   rctx.Identity().TenantID,
			"pipeline": rctx.PipelineID(),
		}, float64(time.Since(start).Microseconds())/1000.0)
	}
	if t.deps.Audit != nil {
		var errCode core.ErrorCode
		outcome := "ok"
		if fe := rctx.FinalError(); fe != nil {
			errCode = fe.Code
			outcome = "error"
		}
		u := rctx.Usage()
		t.deps.Audit.Record(rctx.Context(), core.AuditEvent{
			Timestamp:       time.Now().UTC(),
			RequestID:       rctx.RequestID(),
			TenantID:        rctx.Identity().TenantID,
			APIKeyID:        rctx.Identity().APIKeyID,
			PipelineID:      rctx.PipelineID(),
			SnapshotVersion: rctx.SnapshotVersion(),
			EventType:       "request_complete",
			Outcome:         outcome,
			ErrorCode:       errCode,
			Usage:           &u,
		})
	}
	return kernel.Continue()
}
