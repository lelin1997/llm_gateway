package telemetry

import (
	"errors"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
)

var (
	// ErrStateRevisionConflict indicates a stale CAS revision on ScopedState CompareAndSet.
	ErrStateRevisionConflict = errors.New("component state revision conflict")
)

// HookTraceSummary summarizes Kernel-observed execution of one Component instance at one Hook (D73).
// High-frequency hooks (e.g. H05/H08 SSE) are aggregated with Count + DurationMicros so trace records stay bounded.
type HookTraceSummary struct {
	Hook           core.HookID `json:"hook"`
	InstanceID     string      `json:"instance_id"`
	ComponentType  string      `json:"component_type,omitempty"`
	Version        string      `json:"version,omitempty"`
	Order          int         `json:"order"`
	Count          int         `json:"count"`
	LastAction     string      `json:"last_action"`
	ErrorCode      string      `json:"error_code,omitempty"`
	DurationMicros int64       `json:"duration_micros"` // boundary duration observed by Kernel (NOT internal component breakdown)
}

// GatewayTraceRecord records ONLY Gateway-layer request path & boundaries (never internal component spans/logs).
type GatewayTraceRecord struct {
	RequestID       string             `json:"request_id"`
	TraceID         string             `json:"trace_id"`
	TenantID        string             `json:"tenant_id"`
	APIKeyID        string             `json:"api_key_id,omitempty"`
	PipelineID      string             `json:"pipeline_id"`
	SnapshotVersion string             `json:"snapshot_version"`
	Model           string             `json:"model,omitempty"`
	Channel         string             `json:"channel,omitempty"`
	Outcome         string             `json:"outcome"`
	ErrorCode       string             `json:"error_code,omitempty"`
	Attempts        int                `json:"attempts"`
	DurationMs      int64              `json:"duration_ms"`
	TTFTMs          int64              `json:"ttft_ms,omitempty"`
	Sampled         bool               `json:"sampled"`
	Truncated       bool               `json:"truncated,omitempty"`
	HookSummary     []HookTraceSummary `json:"hook_summary,omitempty"`
	CreatedAt       time.Time          `json:"created_at"`
}

// ComponentLogRecord stores one Master-attributed Worker business log or stdio/lifecycle log (D73, D79).
type ComponentLogRecord struct {
	ID               string            `json:"id"`
	Source           string            `json:"source"` // component | worker_stdio | worker_lifecycle
	ComponentID      string            `json:"component_id"`
	InstanceID       string            `json:"instance_id,omitempty"`
	ComponentVersion string            `json:"component_version"`
	PackageDigest    string            `json:"package_digest,omitempty"`
	WorkerGeneration uint64            `json:"worker_generation"`
	ReplicaID        string            `json:"replica_id"`
	TenantScope      string            `json:"tenant_scope,omitempty"` // empty for non-request worker_stdio/lifecycle (platform_admin only)
	RequestID        string            `json:"request_id,omitempty"`
	TraceID          string            `json:"trace_id,omitempty"`
	InvocationID     string            `json:"invocation_id,omitempty"`
	AttemptID        string            `json:"attempt_id,omitempty"`
	Level            string            `json:"level"` // debug | info | warn | error
	Message          string            `json:"message"`
	Attrs            map[string]string `json:"attrs,omitempty"`
	Candidate        bool              `json:"candidate,omitempty"` // true for pre-active probe/init logs
	Truncated        bool              `json:"truncated,omitempty"`
	Timestamp        time.Time         `json:"timestamp"`
}

// ComponentSpanRecord stores one Component-emitted internal trace span linked by trusted correlation IDs (D73).
type ComponentSpanRecord struct {
	SpanID           string            `json:"span_id"`
	ParentSpanID     string            `json:"parent_span_id,omitempty"`
	Name             string            `json:"name"`
	ComponentID      string            `json:"component_id"`
	InstanceID       string            `json:"instance_id,omitempty"`
	ComponentVersion string            `json:"component_version"`
	WorkerGeneration uint64            `json:"worker_generation"`
	ReplicaID        string            `json:"replica_id"`
	TenantScope      string            `json:"tenant_scope,omitempty"`
	RequestID        string            `json:"request_id,omitempty"`
	TraceID          string            `json:"trace_id,omitempty"`
	InvocationID     string            `json:"invocation_id,omitempty"`
	AttemptID        string            `json:"attempt_id,omitempty"`
	StartTime        time.Time         `json:"start_time"`
	DurationMicros   int64             `json:"duration_micros"`
	Status           string            `json:"status"` // ok | error
	StatusMessage    string            `json:"status_message,omitempty"`
	Attrs            map[string]string `json:"attrs,omitempty"`
}

// MetricPointRecord stores one time-bucketed component metric delta/snapshot/histogram point (D74, D76).
type MetricPointRecord struct {
	ComponentID      string            `json:"component_id"`
	InstanceID       string            `json:"instance_id"`
	ComponentVersion string            `json:"component_version"`
	SemanticVersion  string            `json:"semantic_version"`
	ReplicaID        string            `json:"replica_id"`
	TenantScope      string            `json:"tenant_scope,omitempty"`
	MetricName       string            `json:"metric_name"`
	MetricType       string            `json:"metric_type"` // counter | gauge | histogram
	Unit             string            `json:"unit,omitempty"`
	Aggregation      string            `json:"aggregation,omitempty"`
	BucketStart      time.Time         `json:"bucket_start"`
	Dimensions       map[string]string `json:"dimensions,omitempty"`
	DimKey           string            `json:"dim_key"`
	Count            int64             `json:"count"`
	Value            float64           `json:"value"` // counter delta or gauge value or hist sum
	Min              float64           `json:"min"`
	Max              float64           `json:"max"`
	HistBounds       []float64         `json:"hist_bounds,omitempty"`
	HistCounts       []int64           `json:"hist_counts,omitempty"`
	Candidate        bool              `json:"candidate,omitempty"`
}

// PackageDescriptorSnapshot persists immutable versioned manifest descriptors across upgrades/uninstalls (D76, D79, D82).
type PackageDescriptorSnapshot struct {
	ComponentID   string                `json:"component_id"`
	Version       string                `json:"version"`
	PackageDigest string                `json:"package_digest"`
	Schema        map[string]any        `json:"schema,omitempty"`
	Capabilities  []core.CapabilityDecl `json:"capabilities,omitempty"`
	Observability *core.ObservabilitySpec `json:"observability,omitempty"`
	StateViews    []core.StateViewSpec  `json:"state_views,omitempty"`
	Dashboard     *core.DashboardSpec   `json:"dashboard,omitempty"`
	CreatedAt     time.Time             `json:"created_at"`
}

// ScopedStateRecord persists authoritative scoped Component business state with optimistic CAS revision (D81, D83).
type ScopedStateRecord struct {
	ComponentID      string         `json:"component_id"`
	InstanceID       string         `json:"instance_id"`
	TenantScope      string         `json:"tenant_scope"`
	StateKey         string         `json:"state_key"`
	ReleaseID        string         `json:"release_id,omitempty"`
	Revision         int64          `json:"revision"`
	SchemaVersion    string         `json:"schema_version,omitempty"`
	Payload          map[string]any `json:"payload"`
	UpdatedByReplica string         `json:"updated_by_replica,omitempty"`
	UpdatedAt        time.Time      `json:"updated_at"`
}

// TelemetryBatch wraps an asynchronous Worker telemetry upload batch with stable batch_id for idempotent dedup.
type TelemetryBatch struct {
	BatchID          string                `json:"batch_id"`
	ComponentID      string                `json:"component_id"`
	InstanceID       string                `json:"instance_id,omitempty"`
	ComponentVersion string                `json:"component_version"`
	PackageDigest    string                `json:"package_digest,omitempty"`
	WorkerGeneration uint64                `json:"worker_generation"`
	ReplicaID        string                `json:"replica_id"`
	Logs             []ComponentLogRecord  `json:"logs,omitempty"`
	Spans            []ComponentSpanRecord `json:"spans,omitempty"`
	Metrics          []MetricPointRecord   `json:"metrics,omitempty"`
}

// IngestDiagnostics exposes backpressure, drop, invalidation, and storage health counters without depending on the sink.
type IngestDiagnostics struct {
	StorageMode        string `json:"storage_mode"` // memory | postgres
	QueueLen           int    `json:"queue_len"`
	QueueCap           int    `json:"queue_cap"`
	BatchesAccepted    int64  `json:"batches_accepted"`
	BatchesFlushed     int64  `json:"batches_flushed"`
	DuplicateBatches   int64  `json:"duplicate_batches"`
	DroppedLogs        int64  `json:"dropped_logs"`
	DroppedSpans       int64  `json:"dropped_spans"`
	DroppedMetrics     int64  `json:"dropped_metrics"`
	InvalidEvents      int64  `json:"invalid_events"`
	LateRejected       int64  `json:"late_rejected"`
	FlushErrors        int64  `json:"flush_errors"`
	LastFlushLatencyMs int64  `json:"last_flush_latency_ms"`
	LastError          string `json:"last_error,omitempty"`
}

type TraceQuery struct {
	TenantID   string
	PipelineID string
	RequestID  string
	TraceID    string
	OnlyError  bool
	Since      time.Time
	Until      time.Time
	Limit      int
	Offset     int
}

type LogQuery struct {
	ComponentID      string
	InstanceID       string
	ComponentVersion string
	TenantScope      string
	AllowPlatform    bool // true only for platform_admin (needed to view tenantless stdio/lifecycle logs)
	RequestID        string
	TraceID          string
	InvocationID     string
	Source           string
	Level            string
	IncludeCandidate bool
	Since            time.Time
	Until            time.Time
	Limit            int
	Offset           int
}

type SpanQuery struct {
	ComponentID   string
	InstanceID    string
	TenantScope   string
	AllowPlatform bool
	RequestID     string
	TraceID       string
	InvocationID  string
	Limit         int
}

type MetricQuery struct {
	ComponentID      string
	InstanceID       string
	ComponentVersion string
	SemanticVersion  string
	TenantScope      string
	AllowPlatform    bool
	MetricName       string
	Since            time.Time
	Until            time.Time
	BucketMinutes    int
}

type TimePoint struct {
	Timestamp time.Time `json:"timestamp"`
	Value     float64   `json:"value"`
	Count     int64     `json:"count"`
}

type DistributionSlice struct {
	Dimensions map[string]string `json:"dimensions"`
	Label      string            `json:"label"`
	Value      float64           `json:"value"`
	Count      int64             `json:"count"`
	Percent    float64           `json:"percent,omitempty"`
}

type HistogramSummary struct {
	Bounds []float64 `json:"bounds"`
	Counts []int64   `json:"counts"`
	Sum    float64   `json:"sum"`
	Count  int64     `json:"count"`
	ApproxP50 float64 `json:"approx_p50"`
	ApproxP95 float64 `json:"approx_p95"`
	ApproxP99 float64 `json:"approx_p99"`
}

type ReplicaGaugeSnapshot struct {
	ReplicaID string    `json:"replica_id"`
	Value     float64   `json:"value"`
	UpdatedAt time.Time `json:"updated_at"`
}

type MetricAggregateResult struct {
	MetricName      string                 `json:"metric_name"`
	MetricType      string                 `json:"metric_type"`
	SemanticVersion string                 `json:"semantic_version"`
	Unit            string                 `json:"unit,omitempty"`
	HasData         bool                   `json:"has_data"`
	Aggregation     string                 `json:"aggregation"`
	Scalar          *float64               `json:"scalar,omitempty"`
	Count           int64                  `json:"count"`
	Series          []TimePoint            `json:"series,omitempty"`
	Distribution    []DistributionSlice    `json:"distribution,omitempty"`
	PerReplica      []ReplicaGaugeSnapshot `json:"per_replica,omitempty"`
	Histogram       *HistogramSummary      `json:"histogram,omitempty"`
	ReplicaCount    int                    `json:"replica_count,omitempty"`
}
