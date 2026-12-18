package admin

import (
	"fmt"
	"maps"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/telemetry"
)

func (h *Handler) SetObservability(store telemetry.Store, ing *telemetry.Ingester) {
	h.telemetryStore = store
	h.telemetryIng = ing
}

func resolveObsScope(id core.Identity, requestedTenant string) (tenantScope string, allowPlatform bool, errCode string, errMsg string) {
	switch id.Role {
	case core.RolePlatformAdmin:
		return strings.TrimSpace(requestedTenant), true, "", ""
	case core.RoleTenantAdmin:
		rt := strings.TrimSpace(requestedTenant)
		if rt != "" && rt != id.TenantID {
			return "", false, "FORBIDDEN", "tenant_admin cannot query cross-tenant observability data"
		}
		return id.TenantID, false, "", ""
	default:
		return "", false, "FORBIDDEN", "caller role is not authorized to query observability endpoints"
	}
}

func parseTimeRangeParams(r *http.Request) (since, until time.Time, limit, offset int, err error) {
	q := r.URL.Query()
	if s := strings.TrimSpace(q.Get("since")); s != "" {
		since, err = parseTimeOrDuration(s)
		if err != nil {
			return since, until, 0, 0, fmt.Errorf("invalid since %q", s)
		}
	}
	if u := strings.TrimSpace(q.Get("until")); u != "" {
		until, err = parseTimeOrDuration(u)
		if err != nil {
			return since, until, 0, 0, fmt.Errorf("invalid until %q", u)
		}
	}
	if l := strings.TrimSpace(q.Get("limit")); l != "" {
		if n, perr := strconv.Atoi(l); perr == nil {
			limit = n
		}
	}
	if o := strings.TrimSpace(q.Get("offset")); o != "" {
		if n, perr := strconv.Atoi(o); perr == nil {
			offset = n
		}
	}
	return since, until, limit, offset, nil
}

func parseTimeOrDuration(raw string) (time.Time, error) {
	if strings.HasSuffix(raw, "m") || strings.HasSuffix(raw, "h") || strings.HasSuffix(raw, "s") {
		d, err := time.ParseDuration(raw)
		if err == nil {
			return time.Now().UTC().Add(-d), nil
		}
	}
	if ms, err := strconv.ParseInt(raw, 10, 64); err == nil && ms > 0 {
		if ms > 1e12 {
			return time.UnixMilli(ms).UTC(), nil
		}
		return time.Unix(ms, 0).UTC(), nil
	}
	return time.Parse(time.RFC3339, raw)
}

func (h *Handler) handleGatewayTraces(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "GET required")
		return
	}
	if h.telemetryStore == nil {
		writeJSON(w, http.StatusOK, map[string]any{"traces": []any{}, "total": 0, "storage_mode": "unavailable"})
		return
	}
	q := r.URL.Query()
	tenant, _, ecode, emsg := resolveObsScope(id, q.Get("tenant_id"))
	if ecode != "" {
		writeJSONError(w, http.StatusForbidden, ecode, emsg)
		return
	}
	since, until, limit, offset, perr := parseTimeRangeParams(r)
	if perr != nil {
		writeJSONError(w, http.StatusBadRequest, "INVALID_QUERY", perr.Error())
		return
	}
	list, total, err := h.telemetryStore.QueryGatewayTraces(r.Context(), telemetry.TraceQuery{
		TenantID:   tenant,
		PipelineID: strings.TrimSpace(q.Get("pipeline_id")),
		RequestID:  strings.TrimSpace(q.Get("request_id")),
		TraceID:    strings.TrimSpace(q.Get("trace_id")),
		OnlyError:  q.Get("only_error") == "1" || q.Get("only_error") == "true",
		Since:      since,
		Until:      until,
		Limit:      limit,
		Offset:     offset,
	})
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "TELEMETRY_QUERY_FAILED", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"traces":       list,
		"total":        total,
		"storage_mode": h.telemetryStore.StorageMode(),
	})
}

func (h *Handler) handleGatewayTraceDetail(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "GET required")
		return
	}
	if h.telemetryStore == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "TELEMETRY_UNAVAILABLE", "telemetry store not initialized")
		return
	}
	q := r.URL.Query()
	reqID := strings.TrimSpace(q.Get("request_id"))
	traceID := strings.TrimSpace(q.Get("trace_id"))
	if reqID == "" && traceID == "" {
		writeJSONError(w, http.StatusBadRequest, "INVALID_QUERY", "request_id or trace_id required")
		return
	}
	_, allowPlat, ecode, emsg := resolveObsScope(id, "")
	if ecode != "" {
		writeJSONError(w, http.StatusForbidden, ecode, emsg)
		return
	}
	rec, found, err := h.telemetryStore.GetGatewayTrace(r.Context(), reqID, traceID)
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "TELEMETRY_QUERY_FAILED", err.Error())
		return
	}
	if !found {
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "gateway trace not found")
		return
	}
	if !allowPlat && rec.TenantID != id.TenantID {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "cross-tenant gateway trace access denied")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"trace": rec,
	})
}

func (h *Handler) handleComponentLogs(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "GET required")
		return
	}
	if h.telemetryStore == nil {
		writeJSON(w, http.StatusOK, map[string]any{"logs": []any{}, "total": 0, "status": "unavailable"})
		return
	}
	q := r.URL.Query()
	tenant, allowPlat, ecode, emsg := resolveObsScope(id, q.Get("tenant_id"))
	if ecode != "" {
		writeJSONError(w, http.StatusForbidden, ecode, emsg)
		return
	}
	since, until, limit, offset, perr := parseTimeRangeParams(r)
	if perr != nil {
		writeJSONError(w, http.StatusBadRequest, "INVALID_QUERY", perr.Error())
		return
	}
	includeCand := false
	if allowPlat && (q.Get("include_candidate") == "1" || q.Get("include_candidate") == "true") {
		includeCand = true
	}
	logs, total, err := h.telemetryStore.QueryComponentLogs(r.Context(), telemetry.LogQuery{
		ComponentID:      strings.TrimSpace(q.Get("component_id")),
		InstanceID:       strings.TrimSpace(q.Get("instance_id")),
		ComponentVersion: strings.TrimSpace(q.Get("version")),
		TenantScope:      tenant,
		AllowPlatform:    allowPlat,
		RequestID:        strings.TrimSpace(q.Get("request_id")),
		TraceID:          strings.TrimSpace(q.Get("trace_id")),
		InvocationID:     strings.TrimSpace(q.Get("invocation_id")),
		Source:           strings.TrimSpace(q.Get("source")),
		Level:            strings.TrimSpace(q.Get("level")),
		IncludeCandidate: includeCand,
		Since:            since,
		Until:            until,
		Limit:            limit,
		Offset:           offset,
	})
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "TELEMETRY_QUERY_FAILED", err.Error())
		return
	}
	var diag *telemetry.IngestDiagnostics
	if h.telemetryIng != nil {
		d := h.telemetryIng.Diagnostics()
		diag = &d
	}
	status := "ok"
	if len(logs) == 0 {
		status = "no_data"
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":      status,
		"logs":        logs,
		"total":       total,
		"diagnostics": diag,
	})
}

func (h *Handler) handleComponentSpans(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "GET required")
		return
	}
	if h.telemetryStore == nil {
		writeJSON(w, http.StatusOK, map[string]any{"spans": []any{}, "status": "unavailable"})
		return
	}
	q := r.URL.Query()
	tenant, allowPlat, ecode, emsg := resolveObsScope(id, q.Get("tenant_id"))
	if ecode != "" {
		writeJSONError(w, http.StatusForbidden, ecode, emsg)
		return
	}
	_, _, limit, _, _ := parseTimeRangeParams(r)
	spans, err := h.telemetryStore.QueryComponentSpans(r.Context(), telemetry.SpanQuery{
		ComponentID:   strings.TrimSpace(q.Get("component_id")),
		InstanceID:    strings.TrimSpace(q.Get("instance_id")),
		TenantScope:   tenant,
		AllowPlatform: allowPlat,
		RequestID:     strings.TrimSpace(q.Get("request_id")),
		TraceID:       strings.TrimSpace(q.Get("trace_id")),
		InvocationID:  strings.TrimSpace(q.Get("invocation_id")),
		Limit:         limit,
	})
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "TELEMETRY_QUERY_FAILED", err.Error())
		return
	}
	status := "ok"
	if len(spans) == 0 {
		status = "no_data"
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status": status,
		"spans":  spans,
	})
}

func (h *Handler) handleComponentMetrics(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "GET required")
		return
	}
	if h.telemetryStore == nil {
		writeJSON(w, http.StatusOK, map[string]any{"metrics": []any{}, "descriptors": []any{}, "status": "unavailable"})
		return
	}
	q := r.URL.Query()
	tenant, allowPlat, ecode, emsg := resolveObsScope(id, q.Get("tenant_id"))
	if ecode != "" {
		writeJSONError(w, http.StatusForbidden, ecode, emsg)
		return
	}
	since, until, _, _, perr := parseTimeRangeParams(r)
	if perr != nil {
		writeJSONError(w, http.StatusBadRequest, "INVALID_QUERY", perr.Error())
		return
	}
	bMins := 1
	if bm := strings.TrimSpace(q.Get("bucket_minutes")); bm != "" {
		if v, err := strconv.Atoi(bm); err == nil && v > 0 && v <= 1440 {
			bMins = v
		}
	}
	compID := strings.TrimSpace(q.Get("component_id"))
	ver := strings.TrimSpace(q.Get("version"))
	metrics, err := h.telemetryStore.QueryComponentMetrics(r.Context(), telemetry.MetricQuery{
		ComponentID:      compID,
		InstanceID:       strings.TrimSpace(q.Get("instance_id")),
		ComponentVersion: ver,
		SemanticVersion:  strings.TrimSpace(q.Get("semantic_version")),
		TenantScope:      tenant,
		AllowPlatform:    allowPlat,
		MetricName:       strings.TrimSpace(q.Get("metric_name")),
		Since:            since,
		Until:            until,
		BucketMinutes:    bMins,
	})
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "TELEMETRY_QUERY_FAILED", err.Error())
		return
	}
	descs, _ := h.telemetryStore.ListDescriptors(r.Context(), compID)
	var diag *telemetry.IngestDiagnostics
	if h.telemetryIng != nil {
		d := h.telemetryIng.Diagnostics()
		diag = &d
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"metrics":     metrics,
		"descriptors": descs,
		"diagnostics": diag,
	})
}

func (h *Handler) handleTelemetryDiagnostics(w http.ResponseWriter, r *http.Request, id core.Identity) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "GET required")
		return
	}
	if id.Role != core.RolePlatformAdmin {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN", "platform_admin required for cluster telemetry diagnostics")
		return
	}
	var diag telemetry.IngestDiagnostics
	if h.telemetryIng != nil {
		diag = h.telemetryIng.Diagnostics()
	} else if h.telemetryStore != nil {
		diag.StorageMode = h.telemetryStore.StorageMode()
	}
	writeJSON(w, http.StatusOK, map[string]any{"diagnostics": diag})
}

// ResolvedWidget represents one server-validated, read-only dashboard widget returned to the generic Web renderer (D82, D83).
type ResolvedWidget struct {
	ID          string                       `json:"id"`
	Title       string                       `json:"title"`
	Type        string                       `json:"type"` // number|timeseries|distribution|table|progress|status|steps
	Description string                       `json:"description,omitempty"`
	SourceKind  string                       `json:"source_kind"` // config | metric | state
	SourceRef   string                       `json:"source_ref"`
	SourceField string                       `json:"source_field,omitempty"`
	Status      string                       `json:"status"` // ok | no_data | unknown | unavailable | unsupported
	StatusNote  string                       `json:"status_note,omitempty"`
	Unit        string                       `json:"unit,omitempty"`
	Value       any                          `json:"value,omitempty"`
	Series      []telemetry.TimePoint        `json:"series,omitempty"`
	Dist        []telemetry.DistributionSlice `json:"distribution,omitempty"`
	PerReplica  []telemetry.ReplicaGaugeSnapshot `json:"per_replica,omitempty"`
	Histogram   *telemetry.HistogramSummary  `json:"histogram,omitempty"`
	Progress    *ResolvedProgress            `json:"progress,omitempty"`
	StateBadge  *ResolvedStatusBadge         `json:"state_badge,omitempty"`
	Steps       []ResolvedStepItem           `json:"steps,omitempty"`
	Meta        map[string]any               `json:"meta,omitempty"`
}

type ResolvedProgress struct {
	Current    *float64 `json:"current,omitempty"`
	Total      *float64 `json:"total,omitempty"`
	Percent    *float64 `json:"percent,omitempty"` // clamped 0..100 for bar visual while Current/Total stay exact
	OutOfRange bool     `json:"out_of_range,omitempty"`
	Unit       string   `json:"unit,omitempty"`
}

type ResolvedStatusBadge struct {
	RawStatus string `json:"raw_status"`
	Label     string `json:"label"`
	Tone      string `json:"tone"` // ok | warn | danger | neutral | info
}

type ResolvedStepItem struct {
	ID     string `json:"id"`
	Label  string `json:"label"`
	Status string `json:"status"` // pending | running | succeeded | failed | skipped
}

func (h *Handler) handleComponentDashboard(w http.ResponseWriter, r *http.Request, id core.Identity, snap *kernel.Snapshot) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "GET required")
		return
	}
	q := r.URL.Query()
	tenant, allowPlat, ecode, emsg := resolveObsScope(id, q.Get("tenant_id"))
	if ecode != "" {
		writeJSONError(w, http.StatusForbidden, ecode, emsg)
		return
	}
	pipelineID := strings.TrimSpace(q.Get("pipeline_id"))
	instanceID := strings.TrimSpace(q.Get("instance_id"))
	compID := strings.TrimSpace(q.Get("component_id"))
	ver := strings.TrimSpace(q.Get("version"))
	since, until, _, _, perr := parseTimeRangeParams(r)
	if perr != nil {
		writeJSONError(w, http.StatusBadRequest, "INVALID_QUERY", perr.Error())
		return
	}

	h.mu.Lock()
	activeCfg := h.activeCfg
	h.mu.Unlock()

	var instCfg *kernel.ComponentInstanceConfig
	for pIdx := range activeCfg.Pipelines {
		p := &activeCfg.Pipelines[pIdx]
		if pipelineID != "" && p.ID != pipelineID {
			continue
		}
		for cIdx := range p.Components {
			c := &p.Components[cIdx]
			if instanceID != "" && c.ID != instanceID {
				continue
			}
			if compID != "" && c.Type != compID {
				continue
			}
			cp := *c
			instCfg = &cp
			if compID == "" {
				compID = c.Type
			}
			if ver == "" {
				ver = c.Version
			}
			break
		}
		if instCfg != nil {
			break
		}
	}

	if compID == "" {
		writeJSONError(w, http.StatusBadRequest, "INVALID_QUERY", "component_id or matching pipeline_id+instance_id required")
		return
	}

	// 1. Resolve immutable descriptor (supports active & historical uninstalled versions without calling live Workers!)
	var descSnap telemetry.PackageDescriptorSnapshot
	var hasDesc bool
	if h.telemetryStore != nil {
		if ver != "" {
			descSnap, hasDesc, _ = h.telemetryStore.GetDescriptor(r.Context(), compID, ver)
		}
		if !hasDesc {
			list, _ := h.telemetryStore.ListDescriptors(r.Context(), compID)
			if len(list) > 0 {
				descSnap = list[0]
				hasDesc = true
				if ver == "" {
					ver = descSnap.Version
				}
			}
		}
	}
	if !hasDesc && h.registry != nil {
		if cd, ok := h.registry.Descriptor(compID); ok {
			descSnap = telemetry.PackageDescriptorSnapshot{
				ComponentID: compID, Version: cd.Version, PackageDigest: cd.Digest, Schema: cd.JSONSchema,
			}
			hasDesc = true
		}
	}

	// 2. Sanitize non-secret active config for authorized Config widgets (D83)
	safeCfg := make(map[string]any)
	var secretFields map[string]bool
	if descSnap.Schema != nil {
		secretFields = extractSecretSchemaFields(descSnap.Schema)
	}
	if instCfg != nil && (allowPlat || tenant == id.TenantID) {
		for k, v := range instCfg.Config {
			if secretFields[k] || strings.Contains(strings.ToLower(k), "secret") {
				continue
			}
			safeCfg[k] = v
		}
	}

	// 3. Query v1.4 Metrics once (bounded)
	var metricResults []telemetry.MetricAggregateResult
	metricStatus := "ok"
	if h.telemetryStore == nil {
		metricStatus = "unavailable"
	} else {
		var merr error
		metricResults, merr = h.telemetryStore.QueryComponentMetrics(r.Context(), telemetry.MetricQuery{
			ComponentID:      compID,
			InstanceID:       instanceID,
			ComponentVersion: ver,
			TenantScope:      tenant,
			AllowPlatform:    allowPlat,
			Since:            since,
			Until:            until,
			BucketMinutes:    1,
		})
		if merr != nil {
			metricStatus = "unavailable"
		}
	}
	metByName := make(map[string]telemetry.MetricAggregateResult, len(metricResults))
	for _, mr := range metricResults {
		metByName[mr.MetricName] = mr
	}

	// 4. Query declared non-secret ScopedState views once (bounded, D83)
	statePayloads := make(map[string]telemetry.ScopedStateRecord)
	stateFound := make(map[string]bool)
	stateStatus := "ok"
	if h.telemetryStore == nil {
		stateStatus = "unavailable"
	} else if instanceID != "" {
		for _, sv := range descSnap.StateViews {
			qTenant := ""
			if sv.TenantScoped {
				qTenant = tenant
				if qTenant == "" && !allowPlat {
					continue
				}
			} else if !allowPlat {
				// Platform-level state is NOT open to tenant users by default (D83)
				continue
			}
			srec, ok, serr := h.telemetryStore.GetState(r.Context(), compID, instanceID, qTenant, sv.Name)
			if serr != nil {
				stateStatus = "unavailable"
				continue
			}
			if ok {
				statePayloads[sv.Name] = srec
				stateFound[sv.Name] = true
			}
		}
	}

	// 5. Render widgets from Dashboard Descriptor, OR auto-synthesize v1.4 metric widgets if absent!
	var widgets []ResolvedWidget
	if descSnap.Dashboard != nil && len(descSnap.Dashboard.Widgets) > 0 {
		for _, ws := range descSnap.Dashboard.Widgets {
			rw := resolveDeclaredWidget(ws, descSnap, safeCfg, instCfg != nil, activeCfg.Version, metByName, metricStatus, statePayloads, stateFound, stateStatus)
			widgets = append(widgets, rw)
		}
	} else if descSnap.Observability != nil && len(descSnap.Observability.Metrics) > 0 {
		for _, md := range descSnap.Observability.Metrics {
			wType := md.Display
			if wType == "" {
				wType = "number"
			}
			rw := resolveDeclaredWidget(core.DashboardWidgetSpec{
				ID:          "auto_" + md.Name,
				Title:       fallbackStr(md.Title, md.Name),
				Type:        wType,
				Description: md.Description,
				Unit:        md.Unit,
				Source:      core.DashboardSourceSpec{Kind: "metric", Ref: md.Name},
			}, descSnap, safeCfg, instCfg != nil, activeCfg.Version, metByName, metricStatus, statePayloads, stateFound, stateStatus)
			widgets = append(widgets, rw)
		}
	}

	var diag *telemetry.IngestDiagnostics
	if h.telemetryIng != nil {
		d := h.telemetryIng.Diagnostics()
		diag = &d
	}
	descs, _ := h.telemetryStore.ListDescriptors(r.Context(), compID)

	snapVer := activeCfg.Version
	if snap != nil && snap.Version != "" {
		snapVer = snap.Version
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"component_id":      compID,
		"instance_id":       instanceID,
		"version":           ver,
		"package_digest":    descSnap.PackageDigest,
		"snapshot_version":  snapVer,
		"has_dashboard":     descSnap.Dashboard != nil,
		"has_observability": descSnap.Observability != nil && len(descSnap.Observability.Metrics) > 0,
		"descriptor":        descSnap,
		"versions":          descs,
		"widgets":           widgets,
		"metrics":           metricResults,
		"diagnostics":       diag,
		"queried_at":        time.Now().UTC(),
	})
}

func resolveDeclaredWidget(
	ws core.DashboardWidgetSpec,
	desc telemetry.PackageDescriptorSnapshot,
	safeCfg map[string]any,
	hasActiveInst bool,
	cfgVer string,
	metByName map[string]telemetry.MetricAggregateResult,
	metricStatus string,
	statePayloads map[string]telemetry.ScopedStateRecord,
	stateFound map[string]bool,
	stateStatus string,
) ResolvedWidget {
	rw := ResolvedWidget{
		ID:          ws.ID,
		Title:       ws.Title,
		Type:        ws.Type,
		Description: ws.Description,
		SourceKind:  ws.Source.Kind,
		SourceRef:   ws.Source.Ref,
		SourceField: ws.Source.Field,
		Unit:        ws.Unit,
		Meta:        map[string]any{},
	}

	switch ws.Source.Kind {
	case "config":
		rw.Meta["config_version"] = cfgVer
		if extractSecretSchemaFields(desc.Schema)[ws.Source.Ref] || strings.Contains(strings.ToLower(ws.Source.Ref), "secret") {
			rw.Status = "unavailable"
			rw.StatusNote = "受限敏感字段禁止展示"
			return rw
		}
		if !hasActiveInst {
			rw.Status = "no_data"
			rw.StatusNote = "未匹配到活动实例配置"
			return rw
		}
		rawVal, ok := safeCfg[ws.Source.Ref]
		if !ok {
			rw.Status = "unknown"
			rw.StatusNote = "配置字段未显式设定"
			return rw
		}
		rw.Status = "ok"
		rw.Value = rawVal
		if ws.Type == "progress" {
			rw.Progress = buildProgress(rawVal, ws.Max, ws.Unit)
		} else if ws.Type == "status" {
			rw.StateBadge = buildStatusBadge(fmt.Sprint(rawVal), ws.StatusMap)
		}

	case "metric":
		if metricStatus == "unavailable" {
			rw.Status = "unavailable"
			rw.StatusNote = "遥测存储暂不可用"
			return rw
		}
		mr, ok := metByName[ws.Source.Ref]
		if !ok || !mr.HasData {
			rw.Status = "no_data"
			rw.StatusNote = "当前时间窗口内无数据"
			return rw
		}
		rw.Status = "ok"
		if rw.Unit == "" {
			rw.Unit = mr.Unit
		}
		rw.Meta["aggregation"] = mr.Aggregation
		rw.Meta["semantic_version"] = mr.SemanticVersion
		rw.Meta["replica_count"] = mr.ReplicaCount
		rw.Series = mr.Series
		rw.Dist = mr.Distribution
		rw.PerReplica = mr.PerReplica
		rw.Histogram = mr.Histogram
		if mr.Scalar != nil {
			rw.Value = *mr.Scalar
		} else {
			rw.Value = mr.Count
		}
		if ws.Type == "progress" {
			rw.Progress = buildProgress(rw.Value, ws.Max, rw.Unit)
		}

	case "state":
		if stateStatus == "unavailable" {
			rw.Status = "unavailable"
			rw.StatusNote = "业务状态存储暂不可用"
			return rw
		}
		srec, ok := statePayloads[ws.Source.Ref]
		if !ok || !stateFound[ws.Source.Ref] {
			rw.Status = "no_data"
			rw.StatusNote = "尚无已发布的组件业务状态"
			return rw
		}
		rw.Meta["revision"] = srec.Revision
		rw.Meta["release_id"] = srec.ReleaseID
		rw.Meta["updated_at"] = srec.UpdatedAt
		rw.Meta["updated_by_replica"] = srec.UpdatedByReplica

		// Verify referenced field is declared non-secret in StateViews (D83)
		var fieldVal any = maps.Clone(srec.Payload)
		if ws.Source.Field != "" {
			if isSecretStateField(desc.StateViews, ws.Source.Ref, ws.Source.Field) {
				rw.Status = "unsupported"
				rw.StatusNote = "受限敏感字段禁止展示"
				return rw
			}
			v, exists := srec.Payload[ws.Source.Field]
			if !exists {
				rw.Status = "unknown"
				rw.StatusNote = "状态字段缺失"
				return rw
			}
			fieldVal = v
		}
		rw.Status = "ok"
		rw.Value = fieldVal
		switch ws.Type {
		case "progress":
			rw.Progress = buildProgress(fieldVal, ws.Max, ws.Unit)
		case "status":
			rw.StateBadge = buildStatusBadge(fmt.Sprint(fieldVal), ws.StatusMap)
		case "steps":
			rw.Steps = buildSteps(fieldVal)
			if len(rw.Steps) == 0 {
				rw.Status = "unknown"
				rw.StatusNote = "阶段数据为空"
			}
		}

	default:
		rw.Status = "unsupported"
		rw.StatusNote = "不支持的控件数据源类型"
	}
	return rw
}

func buildProgress(raw any, maxOverride *float64, unit string) *ResolvedProgress {
	out := &ResolvedProgress{Unit: unit}
	toF64 := func(v any) (float64, bool) {
		switch x := v.(type) {
		case float64:
			return x, !math.IsNaN(x) && !math.IsInf(x, 0)
		case float32:
			return float64(x), !math.IsNaN(float64(x))
		case int:
			return float64(x), true
		case int64:
			return float64(x), true
		case jsonNumber:
			f, err := x.Float64()
			return f, err == nil
		}
		return 0, false
	}

	if m, ok := raw.(map[string]any); ok {
		if cur, ok := toF64(m["current"]); ok {
			out.Current = &cur
		}
		if tot, ok := toF64(m["total"]); ok {
			out.Total = &tot
		}
		if u, ok := m["unit"].(string); ok && u != "" {
			out.Unit = u
		}
		if out.Current != nil && out.Total != nil {
			if *out.Total <= 0 {
				out.OutOfRange = true
			} else {
				pct := (*out.Current / *out.Total) * 100.0
				if pct < 0 || pct > 100 {
					out.OutOfRange = true
				}
				clamped := math.Max(0, math.Min(100, math.Round(pct*100)/100))
				out.Percent = &clamped
			}
		}
		return out
	}

	if cur, ok := toF64(raw); ok {
		out.Current = &cur
		if maxOverride != nil {
			tot := *maxOverride
			out.Total = &tot
			if tot <= 0 {
				out.OutOfRange = true
			} else {
				pct := (cur / tot) * 100.0
				if pct < 0 || pct > 100 {
					out.OutOfRange = true
				}
				clamped := math.Max(0, math.Min(100, math.Round(pct*100)/100))
				out.Percent = &clamped
			}
		}
	}
	return out
}

type jsonNumber interface {
	Float64() (float64, error)
}

func buildStatusBadge(raw string, statusMap map[string]string) *ResolvedStatusBadge {
	tone := "neutral"
	if statusMap != nil {
		if mapped, ok := statusMap[raw]; ok {
			tone = mapped
		}
	} else {
		switch strings.ToLower(strings.TrimSpace(raw)) {
		case "ok", "healthy", "succeeded", "completed", "ready", "active":
			tone = "ok"
		case "validating", "running", "in_progress", "canary":
			tone = "info"
		case "paused", "degraded", "warning", "warn", "pending":
			tone = "warn"
		case "failed", "error", "aborted", "rolledback", "rejected":
			tone = "danger"
		}
	}
	return &ResolvedStatusBadge{RawStatus: raw, Label: raw, Tone: tone}
}

func buildSteps(raw any) []ResolvedStepItem {
	appendMap := func(out []ResolvedStepItem, m map[string]any) []ResolvedStepItem {
		id, _ := m["id"].(string)
		label, _ := m["label"].(string)
		status, _ := m["status"].(string)
		if !slices.Contains([]string{"pending", "running", "succeeded", "failed", "skipped"}, strings.ToLower(status)) {
			status = "pending"
		} else {
			status = strings.ToLower(status)
		}
		return append(out, ResolvedStepItem{ID: id, Label: fallbackStr(label, id), Status: status})
	}
	var out []ResolvedStepItem
	switch arr := raw.(type) {
	case []any:
		for _, it := range arr {
			if m, ok := it.(map[string]any); ok {
				out = appendMap(out, m)
			}
		}
	case []map[string]any:
		for _, m := range arr {
			out = appendMap(out, m)
		}
	}
	return out
}

func extractSecretSchemaFields(schema map[string]any) map[string]bool {
	out := make(map[string]bool)
	props, _ := schema["properties"].(map[string]any)
	for k, v := range props {
		if pm, ok := v.(map[string]any); ok {
			if sec, _ := pm["x-secret-ref"].(bool); sec {
				out[k] = true
			}
		}
	}
	return out
}

func isSecretStateField(views []core.StateViewSpec, viewName, fieldName string) bool {
	for _, sv := range views {
		if sv.Name == viewName {
			for _, sf := range sv.Fields {
				if sf.Name == fieldName && sf.Secret {
					return true
				}
			}
		}
	}
	return false
}

func fallbackStr(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return a
	}
	return b
}
