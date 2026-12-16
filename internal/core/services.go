package core

import (
	"context"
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
