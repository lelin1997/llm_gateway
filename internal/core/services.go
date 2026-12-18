package core

import (
	"context"
	"net/http"
	"sync"
	"time"
)

// MetricsSink is a minimal metrics interface exposed to Kernel and Components.
type MetricsSink interface {
	IncCounter(name string, labels map[string]string, delta float64)
	ObserveHistogram(name string, labels map[string]string, val float64)
}

// AuditEvent captures sanitized request/lifecycle telemetry without raw prompts or secrets.
type AuditEvent struct {
	Timestamp       time.Time         `json:"timestamp"`
	RequestID       string            `json:"request_id"`
	TenantID        string            `json:"tenant_id,omitempty"`
	APIKeyID        string            `json:"api_key_id,omitempty"`
	PipelineID      string            `json:"pipeline_id,omitempty"`
	SnapshotVersion string            `json:"snapshot_version,omitempty"`
	EventType       string            `json:"event_type"`
	Outcome         string            `json:"outcome,omitempty"`
	ErrorCode       ErrorCode         `json:"error_code,omitempty"`
	Model           string            `json:"model,omitempty"`
	Channel         string            `json:"channel,omitempty"`
	AttemptIndex    int               `json:"attempt_index,omitempty"`
	Usage           *Usage            `json:"usage,omitempty"`
	Metadata        map[string]string `json:"metadata,omitempty"`
}

// AuditSink records sanitized audit events.
type AuditSink interface {
	Record(ctx context.Context, event AuditEvent)
}

// CredentialStore resolves opaque credential references ONLY inside trusted Transport.
// Components MUST NEVER receive a CredentialStore.
type CredentialStore interface {
	Resolve(ref string) (string, error)
}

// TenantCredentialStore optionally enforces tenant isolation when resolving credential references.
type TenantCredentialStore interface {
	CredentialStore
	ResolveForTenant(tenantID, ref string) (string, error)
}

// AttemptStatus tracks the lifecycle state of a durable attempt metering record.
type AttemptStatus string

const (
	AttemptStatusPending          AttemptStatus = "pending"
	AttemptStatusSettled          AttemptStatus = "settled"
	AttemptStatusPendingReconcile AttemptStatus = "pending_reconcile"
)

// AttemptIntent is persisted BEFORE any real outbound upstream dispatch.
type AttemptIntent struct {
	AttemptID    string    `json:"attempt_id"`
	RequestID    string    `json:"request_id"`
	AttemptIndex int       `json:"attempt_index"`
	TenantID     string    `json:"tenant_id"`
	APIKeyID     string    `json:"api_key_id"`
	LogicalModel string    `json:"logical_model"`
	Model        string    `json:"model"`
	Channel      string    `json:"channel"`
	Provider     string    `json:"provider"`
	CreatedAt    time.Time `json:"created_at"`
}

// AttemptSettlement records the outcome and usage of an upstream attempt idempotently.
type AttemptSettlement struct {
	AttemptID  string         `json:"attempt_id"`
	Outcome    AttemptOutcome `json:"outcome"`
	StatusCode int            `json:"status_code,omitempty"`
	ErrorCode  ErrorCode      `json:"error_code,omitempty"`
	Usage      Usage          `json:"usage"`
	SettledAt  time.Time      `json:"settled_at"`
	Uncertain  bool           `json:"uncertain,omitempty"`
	Reason     string         `json:"reason,omitempty"`
}

// AttemptRecord is the combined durable metering entry for an upstream attempt.
type AttemptRecord struct {
	Intent     AttemptIntent      `json:"intent"`
	Status     AttemptStatus      `json:"status"`
	Settlement *AttemptSettlement `json:"settlement,omitempty"`
	UpdatedAt  time.Time          `json:"updated_at"`
}

// AttemptLedger provides durable pre-dispatch intent persistence and idempotent settlement.
type AttemptLedger interface {
	RecordIntent(ctx context.Context, intent AttemptIntent) error
	SettleAttempt(ctx context.Context, s AttemptSettlement) error
	MarkPendingReconcile(ctx context.Context, attemptID string, reason string) error
	ListRecords(ctx context.Context, tenantID string, status string) ([]AttemptRecord, error)
	RecoverOnStartup(ctx context.Context) (int, error)
}

// QuotaReserveRequest specifies atomic limits checked & reserved before an upstream attempt.
type QuotaReserveRequest struct {
	LeaseID               string
	TenantID              string
	Model                 string
	Channel               string
	EstimatedTokens       int64
	EstimatedCostMicroUSD int64
	RPMLimit              int64
	TPMLimit              int64
	ConcurrencyLimit      int64
	ChannelRPMLimit       int64
	DailyBudgetMicroUSD   int64
	LeaseTTL              time.Duration
}

// QuotaSettleRequest settles reserved tokens/cost and releases the concurrency lease idempotently.
type QuotaSettleRequest struct {
	LeaseID           string
	TenantID          string
	Model             string
	Channel           string
	ReservedTokens    int64
	ActualTokens      int64
	ReservedCostMicro int64
	ActualCostMicro   int64
	Uncertain         bool
	ReservedAt        time.Time
}

// QuotaService provides atomic shared quota, TPM reserve/settle, concurrency leases, and budget control.
type QuotaService interface {
	Reserve(ctx context.Context, req QuotaReserveRequest) error
	Settle(ctx context.Context, req QuotaSettleRequest) error
	ReleaseLease(ctx context.Context, leaseID, tenantID, model string) error
}

// AuxiliaryHTTPRequest is a bounded, SSRF-controlled outbound request for governance components (e.g. SecretGuard).
type AuxiliaryHTTPRequest struct {
	TenantID               string
	Method                 string
	URL                    string
	Headers                http.Header
	Body                   []byte
	Timeout                time.Duration
	CredentialRef          string
	AllowPrivateAuthorized bool
}

// AuxiliaryClient executes controlled auxiliary calls via Transport without exposing credentials or ResponseWriter.
type AuxiliaryClient interface {
	Do(ctx context.Context, req AuxiliaryHTTPRequest) (statusCode int, body []byte, err error)
}

// InMemoryCredentialStore is a thread-safe credential store for M0/testing.
type InMemoryCredentialStore struct {
	mu    sync.RWMutex
	creds map[string]string
}

func NewInMemoryCredentialStore(initial map[string]string) *InMemoryCredentialStore {
	cp := make(map[string]string, len(initial))
	for k, v := range initial {
		cp[k] = v
	}
	return &InMemoryCredentialStore{creds: cp}
}

func (s *InMemoryCredentialStore) Set(ref, secret string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.creds[ref] = secret
}

func (s *InMemoryCredentialStore) Resolve(ref string) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	val, ok := s.creds[ref]
	if !ok {
		return "", NewError(CodeAuthFailed, SourceKernel, "upstream credential reference not found", false)
	}
	return val, nil
}

// MetricSample records a single metric observation in memory for verification.
type MetricSample struct {
	Name   string
	Labels map[string]string
	Value  float64
}

// InMemoryMetrics is a thread-safe MetricsSink for M0 and tests.
type InMemoryMetrics struct {
	mu         sync.Mutex
	Counters   []MetricSample
	Histograms []MetricSample
}

func NewInMemoryMetrics() *InMemoryMetrics {
	return &InMemoryMetrics{}
}

func (m *InMemoryMetrics) IncCounter(name string, labels map[string]string, delta float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Counters = append(m.Counters, MetricSample{
		Name:   name,
		Labels: cloneStringMap(labels),
		Value:  delta,
	})
}

func (m *InMemoryMetrics) ObserveHistogram(name string, labels map[string]string, val float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Histograms = append(m.Histograms, MetricSample{
		Name:   name,
		Labels: cloneStringMap(labels),
		Value:  val,
	})
}

func (m *InMemoryMetrics) SnapshotCounters() []MetricSample {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]MetricSample(nil), m.Counters...)
}

func (m *InMemoryMetrics) SnapshotHistograms() []MetricSample {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]MetricSample(nil), m.Histograms...)
}

// InMemoryAudit is a thread-safe AuditSink that redacts any accidental secret substrings.
type InMemoryAudit struct {
	mu     sync.Mutex
	Events []AuditEvent
}

func NewInMemoryAudit() *InMemoryAudit {
	return &InMemoryAudit{}
}

func (a *InMemoryAudit) Record(_ context.Context, event AuditEvent) {
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}
	if event.Metadata != nil {
		clean := make(map[string]string, len(event.Metadata))
		for k, v := range event.Metadata {
			clean[k] = RedactSecrets(v)
		}
		event.Metadata = clean
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.Events = append(a.Events, event)
}

func (a *InMemoryAudit) SnapshotEvents() []AuditEvent {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]AuditEvent(nil), a.Events...)
}

func cloneStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
