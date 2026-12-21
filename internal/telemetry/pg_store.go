package telemetry

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	_ "github.com/lib/pq"
)

const pgQueryTimeout = 3 * time.Second

// PGStore persists v1.4 observability & v1.5 scoped business state in PostgreSQL using a bounded, isolated pool.
type PGStore struct {
	db *sql.DB
}

func NewPGStore(ctx context.Context, dsn string) (*PGStore, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("open telemetry postgres: %w", err)
	}
	// Separate bounded pool so observability queries/writes never exhaust critical AttemptLedger or Replica pools.
	db.SetMaxOpenConns(6)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(5 * time.Minute)
	pctx, cancel := context.WithTimeout(ctx, pgQueryTimeout)
	defer cancel()
	if err := db.PingContext(pctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping telemetry postgres: %w", err)
	}
	s := &PGStore{db: db}
	if err := s.EnsureSchema(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// SetPoolLimits configures PostgreSQL connection pool bounds dynamically.
func (p *PGStore) SetPoolLimits(maxOpen, maxIdle int) {
	if p == nil || p.db == nil {
		return
	}
	if maxOpen > 0 {
		p.db.SetMaxOpenConns(maxOpen)
		if maxIdle > maxOpen {
			maxIdle = maxOpen
		}
	}
	if maxIdle > 0 {
		p.db.SetMaxIdleConns(maxIdle)
	}
}

func (p *PGStore) StorageMode() string { return "postgres" }

func (p *PGStore) Close() error {
	if p != nil && p.db != nil {
		return p.db.Close()
	}
	return nil
}

func (p *PGStore) EnsureSchema(ctx context.Context) error {
	conn, err := p.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	const lockID int64 = 8842201
	if _, err := conn.ExecContext(ctx, "SELECT pg_advisory_lock($1)", lockID); err != nil {
		return fmt.Errorf("telemetry advisory lock: %w", err)
	}
	defer func() {
		_, _ = conn.ExecContext(context.Background(), "SELECT pg_advisory_unlock($1)", lockID)
	}()

	const ddl = `
CREATE TABLE IF NOT EXISTS gateway_request_traces (
	request_id TEXT PRIMARY KEY,
	trace_id TEXT NOT NULL,
	tenant_id TEXT NOT NULL,
	api_key_id TEXT NOT NULL DEFAULT '',
	pipeline_id TEXT NOT NULL,
	snapshot_version TEXT NOT NULL,
	model TEXT NOT NULL DEFAULT '',
	channel TEXT NOT NULL DEFAULT '',
	outcome TEXT NOT NULL,
	error_code TEXT NOT NULL DEFAULT '',
	attempts INTEGER NOT NULL DEFAULT 0,
	duration_ms BIGINT NOT NULL DEFAULT 0,
	ttft_ms BIGINT NOT NULL DEFAULT 0,
	sampled BOOLEAN NOT NULL DEFAULT TRUE,
	truncated BOOLEAN NOT NULL DEFAULT FALSE,
	hook_summary_json TEXT NOT NULL DEFAULT '[]',
	created_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_gw_traces_tenant_time ON gateway_request_traces(tenant_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_gw_traces_trace_id ON gateway_request_traces(trace_id);

CREATE TABLE IF NOT EXISTS gateway_component_logs (
	id TEXT PRIMARY KEY,
	source TEXT NOT NULL,
	component_id TEXT NOT NULL,
	instance_id TEXT NOT NULL DEFAULT '',
	component_version TEXT NOT NULL DEFAULT '',
	package_digest TEXT NOT NULL DEFAULT '',
	worker_generation BIGINT NOT NULL DEFAULT 0,
	replica_id TEXT NOT NULL DEFAULT '',
	tenant_scope TEXT NOT NULL DEFAULT '',
	request_id TEXT NOT NULL DEFAULT '',
	trace_id TEXT NOT NULL DEFAULT '',
	invocation_id TEXT NOT NULL DEFAULT '',
	attempt_id TEXT NOT NULL DEFAULT '',
	level TEXT NOT NULL,
	message TEXT NOT NULL,
	attrs_json TEXT NOT NULL DEFAULT '{}',
	candidate BOOLEAN NOT NULL DEFAULT FALSE,
	truncated BOOLEAN NOT NULL DEFAULT FALSE,
	ts TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_comp_logs_scope_time ON gateway_component_logs(component_id, tenant_scope, ts DESC);
CREATE INDEX IF NOT EXISTS idx_comp_logs_corr ON gateway_component_logs(request_id, trace_id, invocation_id);

CREATE TABLE IF NOT EXISTS gateway_component_spans (
	span_id TEXT NOT NULL,
	parent_span_id TEXT NOT NULL DEFAULT '',
	name TEXT NOT NULL,
	component_id TEXT NOT NULL,
	instance_id TEXT NOT NULL DEFAULT '',
	component_version TEXT NOT NULL DEFAULT '',
	worker_generation BIGINT NOT NULL DEFAULT 0,
	replica_id TEXT NOT NULL DEFAULT '',
	tenant_scope TEXT NOT NULL DEFAULT '',
	request_id TEXT NOT NULL DEFAULT '',
	trace_id TEXT NOT NULL DEFAULT '',
	invocation_id TEXT NOT NULL DEFAULT '',
	attempt_id TEXT NOT NULL DEFAULT '',
	start_time TIMESTAMPTZ NOT NULL,
	duration_micros BIGINT NOT NULL DEFAULT 0,
	status TEXT NOT NULL DEFAULT 'ok',
	status_message TEXT NOT NULL DEFAULT '',
	attrs_json TEXT NOT NULL DEFAULT '{}',
	PRIMARY KEY(component_id, invocation_id, span_id)
);
CREATE INDEX IF NOT EXISTS idx_comp_spans_corr ON gateway_component_spans(request_id, trace_id, component_id, start_time DESC);

CREATE TABLE IF NOT EXISTS gateway_component_metrics (
	point_key TEXT PRIMARY KEY,
	component_id TEXT NOT NULL,
	instance_id TEXT NOT NULL,
	component_version TEXT NOT NULL,
	semantic_version TEXT NOT NULL,
	replica_id TEXT NOT NULL,
	tenant_scope TEXT NOT NULL DEFAULT '',
	metric_name TEXT NOT NULL,
	metric_type TEXT NOT NULL,
	unit TEXT NOT NULL DEFAULT '',
	aggregation TEXT NOT NULL DEFAULT '',
	bucket_start TIMESTAMPTZ NOT NULL,
	dimensions_json TEXT NOT NULL DEFAULT '{}',
	dim_key TEXT NOT NULL DEFAULT '',
	cnt BIGINT NOT NULL DEFAULT 0,
	val DOUBLE PRECISION NOT NULL DEFAULT 0,
	min_val DOUBLE PRECISION NOT NULL DEFAULT 0,
	max_val DOUBLE PRECISION NOT NULL DEFAULT 0,
	hist_bounds_json TEXT NOT NULL DEFAULT '[]',
	hist_counts_json TEXT NOT NULL DEFAULT '[]',
	candidate BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE INDEX IF NOT EXISTS idx_comp_metrics_lookup ON gateway_component_metrics(component_id, metric_name, bucket_start DESC);

CREATE TABLE IF NOT EXISTS gateway_telemetry_batches (
	batch_id TEXT PRIMARY KEY,
	received_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS gateway_component_descriptors (
	component_id TEXT NOT NULL,
	version TEXT NOT NULL,
	package_digest TEXT NOT NULL DEFAULT '',
	descriptor_json TEXT NOT NULL,
	created_at TIMESTAMPTZ NOT NULL,
	PRIMARY KEY(component_id, version)
);

CREATE TABLE IF NOT EXISTS gateway_component_states (
	component_id TEXT NOT NULL,
	instance_id TEXT NOT NULL,
	tenant_scope TEXT NOT NULL DEFAULT '',
	state_key TEXT NOT NULL,
	release_id TEXT NOT NULL DEFAULT '',
	revision BIGINT NOT NULL,
	schema_version TEXT NOT NULL DEFAULT '',
	payload_json TEXT NOT NULL DEFAULT '{}',
	updated_by_replica TEXT NOT NULL DEFAULT '',
	updated_at TIMESTAMPTZ NOT NULL,
	PRIMARY KEY(component_id, instance_id, tenant_scope, state_key)
);
`
	if _, err := conn.ExecContext(ctx, ddl); err != nil {
		return fmt.Errorf("create telemetry tables: %w", err)
	}
	return nil
}

func (p *PGStore) SaveGatewayTrace(ctx context.Context, rec GatewayTraceRecord) error {
	qctx, cancel := context.WithTimeout(ctx, pgQueryTimeout)
	defer cancel()
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = time.Now().UTC()
	}
	hookB, _ := json.Marshal(rec.HookSummary)
	_, err := p.db.ExecContext(qctx, `
INSERT INTO gateway_request_traces(
	request_id, trace_id, tenant_id, api_key_id, pipeline_id, snapshot_version,
	model, channel, outcome, error_code, attempts, duration_ms, ttft_ms, sampled, truncated, hook_summary_json, created_at
) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)
ON CONFLICT(request_id) DO NOTHING`,
		rec.RequestID, rec.TraceID, rec.TenantID, rec.APIKeyID, rec.PipelineID, rec.SnapshotVersion,
		rec.Model, rec.Channel, rec.Outcome, rec.ErrorCode, rec.Attempts, rec.DurationMs, rec.TTFTMs,
		rec.Sampled, rec.Truncated, string(hookB), rec.CreatedAt.UTC(),
	)
	return err
}

func (p *PGStore) QueryGatewayTraces(ctx context.Context, q TraceQuery) ([]GatewayTraceRecord, int, error) {
	qctx, cancel := context.WithTimeout(ctx, pgQueryTimeout)
	defer cancel()
	limit, offset := normalizeLimitOffset(q.Limit, 100, 500, q.Offset)

	var conds []string
	var args []any
	addArg := func(expr string, val any) {
		args = append(args, val)
		conds = append(conds, fmt.Sprintf(expr, "$"+strconv.Itoa(len(args))))
	}
	if q.TenantID != "" {
		addArg("tenant_id = %s", q.TenantID)
	}
	if q.PipelineID != "" {
		addArg("pipeline_id = %s", q.PipelineID)
	}
	if q.RequestID != "" {
		addArg("request_id = %s", q.RequestID)
	}
	if q.TraceID != "" {
		addArg("trace_id = %s", q.TraceID)
	}
	if q.OnlyError {
		conds = append(conds, "(error_code <> '' OR outcome <> 'ok')")
	}
	if !q.Since.IsZero() {
		addArg("created_at >= %s", q.Since.UTC())
	}
	if !q.Until.IsZero() {
		addArg("created_at <= %s", q.Until.UTC())
	}

	where := ""
	if len(conds) > 0 {
		where = "WHERE " + strings.Join(conds, " AND ")
	}

	var total int
	if err := p.db.QueryRowContext(qctx, "SELECT COUNT(*) FROM gateway_request_traces "+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}

	args = append(args, limit, offset)
	limPH := "$" + strconv.Itoa(len(args)-1)
	offPH := "$" + strconv.Itoa(len(args))
	rows, err := p.db.QueryContext(qctx, fmt.Sprintf(`
SELECT request_id, trace_id, tenant_id, api_key_id, pipeline_id, snapshot_version,
       model, channel, outcome, error_code, attempts, duration_ms, ttft_ms, sampled, truncated, hook_summary_json, created_at
FROM gateway_request_traces %s ORDER BY created_at DESC LIMIT %s OFFSET %s`, where, limPH, offPH), args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var out []GatewayTraceRecord
	for rows.Next() {
		var r GatewayTraceRecord
		var hsJSON string
		if err := rows.Scan(&r.RequestID, &r.TraceID, &r.TenantID, &r.APIKeyID, &r.PipelineID, &r.SnapshotVersion,
			&r.Model, &r.Channel, &r.Outcome, &r.ErrorCode, &r.Attempts, &r.DurationMs, &r.TTFTMs, &r.Sampled, &r.Truncated, &hsJSON, &r.CreatedAt); err != nil {
			return nil, 0, err
		}
		_ = json.Unmarshal([]byte(hsJSON), &r.HookSummary)
		out = append(out, r)
	}
	return out, total, rows.Err()
}

func (p *PGStore) GetGatewayTrace(ctx context.Context, requestID, traceID string) (GatewayTraceRecord, bool, error) {
	qctx, cancel := context.WithTimeout(ctx, pgQueryTimeout)
	defer cancel()
	var row *sql.Row
	if requestID != "" {
		row = p.db.QueryRowContext(qctx, `
SELECT request_id, trace_id, tenant_id, api_key_id, pipeline_id, snapshot_version,
       model, channel, outcome, error_code, attempts, duration_ms, ttft_ms, sampled, truncated, hook_summary_json, created_at
FROM gateway_request_traces WHERE request_id=$1 LIMIT 1`, requestID)
	} else {
		row = p.db.QueryRowContext(qctx, `
SELECT request_id, trace_id, tenant_id, api_key_id, pipeline_id, snapshot_version,
       model, channel, outcome, error_code, attempts, duration_ms, ttft_ms, sampled, truncated, hook_summary_json, created_at
FROM gateway_request_traces WHERE trace_id=$1 ORDER BY created_at DESC LIMIT 1`, traceID)
	}
	var r GatewayTraceRecord
	var hsJSON string
	err := row.Scan(&r.RequestID, &r.TraceID, &r.TenantID, &r.APIKeyID, &r.PipelineID, &r.SnapshotVersion,
		&r.Model, &r.Channel, &r.Outcome, &r.ErrorCode, &r.Attempts, &r.DurationMs, &r.TTFTMs, &r.Sampled, &r.Truncated, &hsJSON, &r.CreatedAt)
	if err == sql.ErrNoRows {
		return GatewayTraceRecord{}, false, nil
	}
	if err != nil {
		return GatewayTraceRecord{}, false, err
	}
	_ = json.Unmarshal([]byte(hsJSON), &r.HookSummary)
	return r, true, nil
}

func (p *PGStore) IngestBatch(ctx context.Context, batch TelemetryBatch) (bool, error) {
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := p.db.BeginTx(qctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()

	if batch.BatchID != "" {
		res, err := tx.ExecContext(qctx,
			`INSERT INTO gateway_telemetry_batches(batch_id, received_at) VALUES($1,$2) ON CONFLICT DO NOTHING`,
			batch.BatchID, time.Now().UTC())
		if err != nil {
			return false, err
		}
		if aff, _ := res.RowsAffected(); aff == 0 {
			return true, nil
		}
	}

	for _, lg := range batch.Logs {
		attrsB, _ := json.Marshal(lg.Attrs)
		if _, err := tx.ExecContext(qctx, `
INSERT INTO gateway_component_logs(
	id, source, component_id, instance_id, component_version, package_digest, worker_generation, replica_id,
	tenant_scope, request_id, trace_id, invocation_id, attempt_id, level, message, attrs_json, candidate, truncated, ts
) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19) ON CONFLICT(id) DO NOTHING`,
			lg.ID, lg.Source, lg.ComponentID, lg.InstanceID, lg.ComponentVersion, lg.PackageDigest,
			int64(lg.WorkerGeneration), lg.ReplicaID, lg.TenantScope, lg.RequestID, lg.TraceID,
			lg.InvocationID, lg.AttemptID, lg.Level, lg.Message, string(attrsB), lg.Candidate, lg.Truncated, lg.Timestamp.UTC(),
		); err != nil {
			return false, err
		}
	}

	for _, sp := range batch.Spans {
		attrsB, _ := json.Marshal(sp.Attrs)
		if _, err := tx.ExecContext(qctx, `
INSERT INTO gateway_component_spans(
	span_id, parent_span_id, name, component_id, instance_id, component_version, worker_generation, replica_id,
	tenant_scope, request_id, trace_id, invocation_id, attempt_id, start_time, duration_micros, status, status_message, attrs_json
) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18) ON CONFLICT DO NOTHING`,
			sp.SpanID, sp.ParentSpanID, sp.Name, sp.ComponentID, sp.InstanceID, sp.ComponentVersion,
			int64(sp.WorkerGeneration), sp.ReplicaID, sp.TenantScope, sp.RequestID, sp.TraceID,
			sp.InvocationID, sp.AttemptID, sp.StartTime.UTC(), sp.DurationMicros, sp.Status, sp.StatusMessage, string(attrsB),
		); err != nil {
			return false, err
		}
	}

	for _, pt := range batch.Metrics {
		if pt.DimKey == "" && len(pt.Dimensions) > 0 {
			pt.DimKey = canonicalDimKey(pt.Dimensions)
		}
		pk := metricPointMatchKey(pt)
		dimsB, _ := json.Marshal(pt.Dimensions)
		hbB, _ := json.Marshal(pt.HistBounds)
		hcB, _ := json.Marshal(pt.HistCounts)
		if pt.MetricType == "histogram" {
			var curCount int64
			var curVal float64
			var curCountsJSON string
			err := tx.QueryRowContext(qctx, `SELECT cnt, val, hist_counts_json FROM gateway_component_metrics WHERE point_key=$1 FOR UPDATE`, pk).
				Scan(&curCount, &curVal, &curCountsJSON)
			if err == nil {
				var curCounts []int64
				_ = json.Unmarshal([]byte(curCountsJSON), &curCounts)
				if len(curCounts) == len(pt.HistCounts) {
					for i, c := range pt.HistCounts {
						curCounts[i] += c
					}
				} else if len(curCounts) == 0 {
					curCounts = pt.HistCounts
				}
				mergedJSON, _ := json.Marshal(curCounts)
				if _, uerr := tx.ExecContext(qctx, `UPDATE gateway_component_metrics SET cnt=$2, val=$3, hist_counts_json=$4 WHERE point_key=$1`,
					pk, curCount+pt.Count, curVal+pt.Value, string(mergedJSON)); uerr != nil {
					return false, uerr
				}
				continue
			} else if err != sql.ErrNoRows {
				return false, err
			}
		}

		updateExpr := `cnt = gateway_component_metrics.cnt + EXCLUDED.cnt, val = gateway_component_metrics.val + EXCLUDED.val`
		if pt.MetricType == "gauge" {
			updateExpr = `cnt = gateway_component_metrics.cnt + EXCLUDED.cnt, val = EXCLUDED.val, min_val = LEAST(gateway_component_metrics.min_val, EXCLUDED.min_val), max_val = GREATEST(gateway_component_metrics.max_val, EXCLUDED.max_val)`
		}
		if _, err := tx.ExecContext(qctx, fmt.Sprintf(`
INSERT INTO gateway_component_metrics(
	point_key, component_id, instance_id, component_version, semantic_version, replica_id, tenant_scope,
	metric_name, metric_type, unit, aggregation, bucket_start, dimensions_json, dim_key,
	cnt, val, min_val, max_val, hist_bounds_json, hist_counts_json, candidate
) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21)
ON CONFLICT(point_key) DO UPDATE SET %s`, updateExpr),
			pk, pt.ComponentID, pt.InstanceID, pt.ComponentVersion, pt.SemanticVersion, pt.ReplicaID, pt.TenantScope,
			pt.MetricName, pt.MetricType, pt.Unit, pt.Aggregation, pt.BucketStart.UTC(), string(dimsB), pt.DimKey,
			pt.Count, pt.Value, pt.Min, pt.Max, string(hbB), string(hcB), pt.Candidate,
		); err != nil {
			return false, err
		}
	}

	if err := tx.Commit(); err != nil {
		return false, err
	}
	return false, nil
}

func (p *PGStore) QueryComponentLogs(ctx context.Context, q LogQuery) ([]ComponentLogRecord, int, error) {
	qctx, cancel := context.WithTimeout(ctx, pgQueryTimeout)
	defer cancel()
	limit, offset := normalizeLimitOffset(q.Limit, 100, 500, q.Offset)

	var conds []string
	var args []any
	addArg := func(expr string, val any) {
		args = append(args, val)
		conds = append(conds, fmt.Sprintf(expr, "$"+strconv.Itoa(len(args))))
	}
	if !q.IncludeCandidate {
		conds = append(conds, "candidate = FALSE")
	}
	if q.ComponentID != "" {
		addArg("component_id = %s", q.ComponentID)
	}
	if q.InstanceID != "" {
		addArg("instance_id = %s", q.InstanceID)
	}
	if q.ComponentVersion != "" {
		addArg("component_version = %s", q.ComponentVersion)
	}
	if q.TenantScope != "" {
		addArg("tenant_scope = %s", q.TenantScope)
	} else if !q.AllowPlatform {
		conds = append(conds, "FALSE")
	}
	if q.RequestID != "" {
		addArg("request_id = %s", q.RequestID)
	}
	if q.TraceID != "" {
		addArg("trace_id = %s", q.TraceID)
	}
	if q.InvocationID != "" {
		addArg("invocation_id = %s", q.InvocationID)
	}
	if q.Source != "" {
		addArg("source = %s", q.Source)
	}
	if q.Level != "" {
		addArg("level = %s", q.Level)
	}
	if !q.Since.IsZero() {
		addArg("ts >= %s", q.Since.UTC())
	}
	if !q.Until.IsZero() {
		addArg("ts <= %s", q.Until.UTC())
	}

	where := ""
	if len(conds) > 0 {
		where = "WHERE " + strings.Join(conds, " AND ")
	}
	var total int
	if err := p.db.QueryRowContext(qctx, "SELECT COUNT(*) FROM gateway_component_logs "+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}

	args = append(args, limit, offset)
	limPH := "$" + strconv.Itoa(len(args)-1)
	offPH := "$" + strconv.Itoa(len(args))
	rows, err := p.db.QueryContext(qctx, fmt.Sprintf(`
SELECT id, source, component_id, instance_id, component_version, package_digest, worker_generation, replica_id,
       tenant_scope, request_id, trace_id, invocation_id, attempt_id, level, message, attrs_json, candidate, truncated, ts
FROM gateway_component_logs %s ORDER BY ts DESC LIMIT %s OFFSET %s`, where, limPH, offPH), args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var out []ComponentLogRecord
	for rows.Next() {
		var r ComponentLogRecord
		var attrsJSON string
		var gen int64
		if err := rows.Scan(&r.ID, &r.Source, &r.ComponentID, &r.InstanceID, &r.ComponentVersion, &r.PackageDigest,
			&gen, &r.ReplicaID, &r.TenantScope, &r.RequestID, &r.TraceID, &r.InvocationID, &r.AttemptID,
			&r.Level, &r.Message, &attrsJSON, &r.Candidate, &r.Truncated, &r.Timestamp); err != nil {
			return nil, 0, err
		}
		r.WorkerGeneration = uint64(gen)
		_ = json.Unmarshal([]byte(attrsJSON), &r.Attrs)
		out = append(out, r)
	}
	return out, total, rows.Err()
}

func (p *PGStore) QueryComponentSpans(ctx context.Context, q SpanQuery) ([]ComponentSpanRecord, error) {
	qctx, cancel := context.WithTimeout(ctx, pgQueryTimeout)
	defer cancel()
	limit, _ := normalizeLimitOffset(q.Limit, 200, 1000, 0)

	var conds []string
	var args []any
	addArg := func(expr string, val any) {
		args = append(args, val)
		conds = append(conds, fmt.Sprintf(expr, "$"+strconv.Itoa(len(args))))
	}
	if q.ComponentID != "" {
		addArg("component_id = %s", q.ComponentID)
	}
	if q.InstanceID != "" {
		addArg("instance_id = %s", q.InstanceID)
	}
	if q.TenantScope != "" {
		addArg("tenant_scope = %s", q.TenantScope)
	} else if !q.AllowPlatform {
		conds = append(conds, "FALSE")
	}
	if q.RequestID != "" {
		addArg("request_id = %s", q.RequestID)
	}
	if q.TraceID != "" {
		addArg("trace_id = %s", q.TraceID)
	}
	if q.InvocationID != "" {
		addArg("invocation_id = %s", q.InvocationID)
	}
	where := ""
	if len(conds) > 0 {
		where = "WHERE " + strings.Join(conds, " AND ")
	}
	args = append(args, limit)
	rows, err := p.db.QueryContext(qctx, fmt.Sprintf(`
SELECT span_id, parent_span_id, name, component_id, instance_id, component_version, worker_generation, replica_id,
       tenant_scope, request_id, trace_id, invocation_id, attempt_id, start_time, duration_micros, status, status_message, attrs_json
FROM gateway_component_spans %s ORDER BY start_time DESC LIMIT $%d`, where, len(args)), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []ComponentSpanRecord
	for rows.Next() {
		var r ComponentSpanRecord
		var attrsJSON string
		var gen int64
		if err := rows.Scan(&r.SpanID, &r.ParentSpanID, &r.Name, &r.ComponentID, &r.InstanceID, &r.ComponentVersion,
			&gen, &r.ReplicaID, &r.TenantScope, &r.RequestID, &r.TraceID, &r.InvocationID, &r.AttemptID,
			&r.StartTime, &r.DurationMicros, &r.Status, &r.StatusMessage, &attrsJSON); err != nil {
			return nil, err
		}
		r.WorkerGeneration = uint64(gen)
		_ = json.Unmarshal([]byte(attrsJSON), &r.Attrs)
		out = append(out, r)
	}
	return out, rows.Err()
}

func (p *PGStore) QueryComponentMetrics(ctx context.Context, q MetricQuery) ([]MetricAggregateResult, error) {
	qctx, cancel := context.WithTimeout(ctx, pgQueryTimeout)
	defer cancel()

	var conds []string
	var args []any
	addArg := func(expr string, val any) {
		args = append(args, val)
		conds = append(conds, fmt.Sprintf(expr, "$"+strconv.Itoa(len(args))))
	}
	conds = append(conds, "candidate = FALSE")
	if q.ComponentID != "" {
		addArg("component_id = %s", q.ComponentID)
	}
	if q.InstanceID != "" {
		addArg("instance_id = %s", q.InstanceID)
	}
	if q.ComponentVersion != "" {
		addArg("component_version = %s", q.ComponentVersion)
	}
	if q.SemanticVersion != "" {
		addArg("semantic_version = %s", q.SemanticVersion)
	}
	if q.TenantScope != "" {
		addArg("tenant_scope = %s", q.TenantScope)
	} else if !q.AllowPlatform {
		conds = append(conds, "FALSE")
	}
	if q.MetricName != "" {
		addArg("metric_name = %s", q.MetricName)
	}
	if !q.Since.IsZero() {
		addArg("bucket_start >= %s", q.Since.UTC())
	}
	if !q.Until.IsZero() {
		addArg("bucket_start <= %s", q.Until.UTC())
	}

	where := "WHERE " + strings.Join(conds, " AND ")
	rows, err := p.db.QueryContext(qctx, fmt.Sprintf(`
SELECT component_id, instance_id, component_version, semantic_version, replica_id, tenant_scope,
       metric_name, metric_type, unit, aggregation, bucket_start, dimensions_json, dim_key,
       cnt, val, min_val, max_val, hist_bounds_json, hist_counts_json, candidate
FROM gateway_component_metrics %s ORDER BY bucket_start ASC LIMIT 10000`, where), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var pts []MetricPointRecord
	for rows.Next() {
		var pt MetricPointRecord
		var dimsJSON, hbJSON, hcJSON string
		if err := rows.Scan(&pt.ComponentID, &pt.InstanceID, &pt.ComponentVersion, &pt.SemanticVersion, &pt.ReplicaID, &pt.TenantScope,
			&pt.MetricName, &pt.MetricType, &pt.Unit, &pt.Aggregation, &pt.BucketStart, &dimsJSON, &pt.DimKey,
			&pt.Count, &pt.Value, &pt.Min, &pt.Max, &hbJSON, &hcJSON, &pt.Candidate); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(dimsJSON), &pt.Dimensions)
		_ = json.Unmarshal([]byte(hbJSON), &pt.HistBounds)
		_ = json.Unmarshal([]byte(hcJSON), &pt.HistCounts)
		pts = append(pts, pt)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return aggregateMetricPoints(pts, q.BucketMinutes), nil
}

func (p *PGStore) SaveDescriptor(ctx context.Context, snap PackageDescriptorSnapshot) error {
	qctx, cancel := context.WithTimeout(ctx, pgQueryTimeout)
	defer cancel()
	if snap.CreatedAt.IsZero() {
		snap.CreatedAt = time.Now().UTC()
	}
	b, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	_, err = p.db.ExecContext(qctx, `
INSERT INTO gateway_component_descriptors(component_id, version, package_digest, descriptor_json, created_at)
VALUES($1,$2,$3,$4,$5) ON CONFLICT(component_id, version) DO NOTHING`,
		snap.ComponentID, snap.Version, snap.PackageDigest, string(b), snap.CreatedAt.UTC())
	return err
}

func (p *PGStore) GetDescriptor(ctx context.Context, componentID, version string) (PackageDescriptorSnapshot, bool, error) {
	qctx, cancel := context.WithTimeout(ctx, pgQueryTimeout)
	defer cancel()
	var raw string
	err := p.db.QueryRowContext(qctx, `SELECT descriptor_json FROM gateway_component_descriptors WHERE component_id=$1 AND version=$2`, componentID, version).Scan(&raw)
	if err == sql.ErrNoRows {
		return PackageDescriptorSnapshot{}, false, nil
	}
	if err != nil {
		return PackageDescriptorSnapshot{}, false, err
	}
	var snap PackageDescriptorSnapshot
	if err := json.Unmarshal([]byte(raw), &snap); err != nil {
		return PackageDescriptorSnapshot{}, false, err
	}
	return snap, true, nil
}

func (p *PGStore) ListDescriptors(ctx context.Context, componentID string) ([]PackageDescriptorSnapshot, error) {
	qctx, cancel := context.WithTimeout(ctx, pgQueryTimeout)
	defer cancel()
	var rows *sql.Rows
	var err error
	if componentID != "" {
		rows, err = p.db.QueryContext(qctx, `SELECT descriptor_json FROM gateway_component_descriptors WHERE component_id=$1 ORDER BY created_at DESC`, componentID)
	} else {
		rows, err = p.db.QueryContext(qctx, `SELECT descriptor_json FROM gateway_component_descriptors ORDER BY created_at DESC LIMIT 500`)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PackageDescriptorSnapshot
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var snap PackageDescriptorSnapshot
		if err := json.Unmarshal([]byte(raw), &snap); err == nil {
			out = append(out, snap)
		}
	}
	return out, rows.Err()
}

func (p *PGStore) GetState(ctx context.Context, componentID, instanceID, tenantScope, stateKey string) (ScopedStateRecord, bool, error) {
	qctx, cancel := context.WithTimeout(ctx, pgQueryTimeout)
	defer cancel()
	var r ScopedStateRecord
	var payJSON string
	err := p.db.QueryRowContext(qctx, `
SELECT component_id, instance_id, tenant_scope, state_key, release_id, revision, schema_version, payload_json, updated_by_replica, updated_at
FROM gateway_component_states
WHERE component_id=$1 AND instance_id=$2 AND tenant_scope=$3 AND state_key=$4`,
		componentID, instanceID, tenantScope, stateKey).
		Scan(&r.ComponentID, &r.InstanceID, &r.TenantScope, &r.StateKey, &r.ReleaseID, &r.Revision, &r.SchemaVersion, &payJSON, &r.UpdatedByReplica, &r.UpdatedAt)
	if err == sql.ErrNoRows {
		return ScopedStateRecord{}, false, nil
	}
	if err != nil {
		return ScopedStateRecord{}, false, err
	}
	_ = json.Unmarshal([]byte(payJSON), &r.Payload)
	return r, true, nil
}

func (p *PGStore) CompareAndSetState(ctx context.Context, expectedRev int64, rec ScopedStateRecord) (ScopedStateRecord, error) {
	qctx, cancel := context.WithTimeout(ctx, pgQueryTimeout)
	defer cancel()
	payB, err := json.Marshal(rec.Payload)
	if err != nil {
		return ScopedStateRecord{}, err
	}
	now := time.Now().UTC()
	if expectedRev == 0 {
		res, err := p.db.ExecContext(qctx, `
INSERT INTO gateway_component_states(
	component_id, instance_id, tenant_scope, state_key, release_id, revision, schema_version, payload_json, updated_by_replica, updated_at
) VALUES($1,$2,$3,$4,$5,1,$6,$7,$8,$9) ON CONFLICT DO NOTHING`,
			rec.ComponentID, rec.InstanceID, rec.TenantScope, rec.StateKey, rec.ReleaseID, rec.SchemaVersion, string(payB), rec.UpdatedByReplica, now)
		if err != nil {
			return ScopedStateRecord{}, err
		}
		if aff, _ := res.RowsAffected(); aff == 0 {
			return ScopedStateRecord{}, ErrStateRevisionConflict
		}
		rec.Revision = 1
		rec.UpdatedAt = now
		return rec, nil
	}

	var nextRev int64
	err = p.db.QueryRowContext(qctx, `
UPDATE gateway_component_states
SET release_id=$5, revision=revision+1, schema_version=$6, payload_json=$7, updated_by_replica=$8, updated_at=$9
WHERE component_id=$1 AND instance_id=$2 AND tenant_scope=$3 AND state_key=$4 AND revision=$10
RETURNING revision`,
		rec.ComponentID, rec.InstanceID, rec.TenantScope, rec.StateKey,
		rec.ReleaseID, rec.SchemaVersion, string(payB), rec.UpdatedByReplica, now, expectedRev).Scan(&nextRev)
	if err == sql.ErrNoRows {
		return ScopedStateRecord{}, ErrStateRevisionConflict
	}
	if err != nil {
		return ScopedStateRecord{}, err
	}
	rec.Revision = nextRev
	rec.UpdatedAt = now
	return rec, nil
}

func (p *PGStore) PruneOlderThan(ctx context.Context, cutoff time.Time) (int64, error) {
	qctx, cancel := context.WithTimeout(ctx, pgQueryTimeout)
	defer cancel()
	var total int64
	for _, stmt := range []string{
		`DELETE FROM gateway_request_traces WHERE created_at < $1`,
		`DELETE FROM gateway_component_logs WHERE ts < $1`,
		`DELETE FROM gateway_component_spans WHERE start_time < $1`,
		`DELETE FROM gateway_component_metrics WHERE bucket_start < $1`,
		`DELETE FROM gateway_telemetry_batches WHERE received_at < $1`,
	} {
		res, err := p.db.ExecContext(qctx, stmt, cutoff.UTC())
		if err != nil {
			return total, err
		}
		aff, _ := res.RowsAffected()
		total += aff
	}
	return total, nil
}
