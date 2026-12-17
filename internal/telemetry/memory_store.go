package telemetry

import (
	"context"
	"maps"
	"sync"
	"time"
)

const (
	memMaxTraces  = 4000
	memMaxLogs    = 12000
	memMaxSpans   = 12000
	memMaxBatches = 8192
)

// MemoryStore is a thread-safe bounded in-memory telemetry & state store for local single-node runs and unit tests.
type MemoryStore struct {
	mu          sync.RWMutex
	traces      []GatewayTraceRecord
	logs        []ComponentLogRecord
	spans       []ComponentSpanRecord
	metrics     map[string]MetricPointRecord
	batches     map[string]time.Time
	batchOrder  []string
	descriptors map[string]PackageDescriptorSnapshot
	states      map[string]ScopedStateRecord
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		metrics:     make(map[string]MetricPointRecord),
		batches:     make(map[string]time.Time),
		descriptors: make(map[string]PackageDescriptorSnapshot),
		states:      make(map[string]ScopedStateRecord),
	}
}

func (m *MemoryStore) StorageMode() string                 { return "memory" }
func (m *MemoryStore) EnsureSchema(_ context.Context) error { return nil }
func (m *MemoryStore) Close() error                         { return nil }

func (m *MemoryStore) SaveGatewayTrace(_ context.Context, rec GatewayTraceRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = time.Now().UTC()
	}
	if len(m.traces) >= memMaxTraces {
		copy(m.traces, m.traces[1:])
		m.traces[len(m.traces)-1] = rec
		return nil
	}
	m.traces = append(m.traces, rec)
	return nil
}

func (m *MemoryStore) QueryGatewayTraces(_ context.Context, q TraceQuery) ([]GatewayTraceRecord, int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	limit, offset := normalizeLimitOffset(q.Limit, 100, 500, q.Offset)
	matched := make([]GatewayTraceRecord, 0)
	for i := len(m.traces) - 1; i >= 0; i-- {
		tr := m.traces[i]
		if q.TenantID != "" && tr.TenantID != q.TenantID {
			continue
		}
		if q.PipelineID != "" && tr.PipelineID != q.PipelineID {
			continue
		}
		if q.RequestID != "" && tr.RequestID != q.RequestID {
			continue
		}
		if q.TraceID != "" && tr.TraceID != q.TraceID {
			continue
		}
		if q.OnlyError && tr.ErrorCode == "" && tr.Outcome == "ok" {
			continue
		}
		if !q.Since.IsZero() && tr.CreatedAt.Before(q.Since) {
			continue
		}
		if !q.Until.IsZero() && tr.CreatedAt.After(q.Until) {
			continue
		}
		matched = append(matched, tr)
	}
	total := len(matched)
	if offset >= total {
		return nil, total, nil
	}
	end := offset + limit
	if end > total {
		end = total
	}
	return append([]GatewayTraceRecord(nil), matched[offset:end]...), total, nil
}

func (m *MemoryStore) GetGatewayTrace(_ context.Context, requestID, traceID string) (GatewayTraceRecord, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for i := len(m.traces) - 1; i >= 0; i-- {
		tr := m.traces[i]
		if requestID != "" && tr.RequestID == requestID {
			return tr, true, nil
		}
		if traceID != "" && tr.TraceID == traceID {
			return tr, true, nil
		}
	}
	return GatewayTraceRecord{}, false, nil
}

func (m *MemoryStore) IngestBatch(_ context.Context, batch TelemetryBatch) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if batch.BatchID != "" {
		if _, exists := m.batches[batch.BatchID]; exists {
			return true, nil
		}
		if len(m.batchOrder) >= memMaxBatches {
			old := m.batchOrder[0]
			m.batchOrder = m.batchOrder[1:]
			delete(m.batches, old)
		}
		m.batches[batch.BatchID] = time.Now().UTC()
		m.batchOrder = append(m.batchOrder, batch.BatchID)
	}

	for _, lg := range batch.Logs {
		if len(m.logs) >= memMaxLogs {
			copy(m.logs, m.logs[1:])
			m.logs[len(m.logs)-1] = lg
		} else {
			m.logs = append(m.logs, lg)
		}
	}
	for _, sp := range batch.Spans {
		if len(m.spans) >= memMaxSpans {
			copy(m.spans, m.spans[1:])
			m.spans[len(m.spans)-1] = sp
		} else {
			m.spans = append(m.spans, sp)
		}
	}
	for _, pt := range batch.Metrics {
		if pt.DimKey == "" && len(pt.Dimensions) > 0 {
			pt.DimKey = canonicalDimKey(pt.Dimensions)
		}
		key := metricPointMatchKey(pt)
		cur, exists := m.metrics[key]
		if !exists {
			if len(pt.HistCounts) > 0 {
				pt.HistCounts = append([]int64(nil), pt.HistCounts...)
			}
			if len(pt.HistBounds) > 0 {
				pt.HistBounds = append([]float64(nil), pt.HistBounds...)
			}
			m.metrics[key] = pt
			continue
		}
		switch pt.MetricType {
		case "gauge":
			cur.Value = pt.Value
			cur.Count += pt.Count
			if pt.Min < cur.Min {
				cur.Min = pt.Min
			}
			if pt.Max > cur.Max {
				cur.Max = pt.Max
			}
		case "histogram":
			cur.Count += pt.Count
			cur.Value += pt.Value
			if len(cur.HistCounts) == len(pt.HistCounts) {
				for i, c := range pt.HistCounts {
					cur.HistCounts[i] += c
				}
			}
		default: // counter delta increment
			cur.Count += pt.Count
			cur.Value += pt.Value
		}
		m.metrics[key] = cur
	}
	return false, nil
}

func (m *MemoryStore) QueryComponentLogs(_ context.Context, q LogQuery) ([]ComponentLogRecord, int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	limit, offset := normalizeLimitOffset(q.Limit, 100, 500, q.Offset)
	matched := make([]ComponentLogRecord, 0)
	for i := len(m.logs) - 1; i >= 0; i-- {
		lg := m.logs[i]
		if lg.Candidate && !q.IncludeCandidate {
			continue
		}
		if q.ComponentID != "" && lg.ComponentID != q.ComponentID {
			continue
		}
		if q.InstanceID != "" && lg.InstanceID != q.InstanceID {
			continue
		}
		if q.ComponentVersion != "" && lg.ComponentVersion != q.ComponentVersion {
			continue
		}
		if !scopeFilterMatches(lg.TenantScope, q.TenantScope, q.AllowPlatform) {
			continue
		}
		if q.RequestID != "" && lg.RequestID != q.RequestID {
			continue
		}
		if q.TraceID != "" && lg.TraceID != q.TraceID {
			continue
		}
		if q.InvocationID != "" && lg.InvocationID != q.InvocationID {
			continue
		}
		if q.Source != "" && lg.Source != q.Source {
			continue
		}
		if q.Level != "" && lg.Level != q.Level {
			continue
		}
		if !q.Since.IsZero() && lg.Timestamp.Before(q.Since) {
			continue
		}
		if !q.Until.IsZero() && lg.Timestamp.After(q.Until) {
			continue
		}
		matched = append(matched, lg)
	}
	total := len(matched)
	if offset >= total {
		return nil, total, nil
	}
	end := offset + limit
	if end > total {
		end = total
	}
	return append([]ComponentLogRecord(nil), matched[offset:end]...), total, nil
}

func (m *MemoryStore) QueryComponentSpans(_ context.Context, q SpanQuery) ([]ComponentSpanRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	limit, _ := normalizeLimitOffset(q.Limit, 200, 1000, 0)
	out := make([]ComponentSpanRecord, 0)
	for i := len(m.spans) - 1; i >= 0 && len(out) < limit; i-- {
		sp := m.spans[i]
		if q.ComponentID != "" && sp.ComponentID != q.ComponentID {
			continue
		}
		if q.InstanceID != "" && sp.InstanceID != q.InstanceID {
			continue
		}
		if !scopeFilterMatches(sp.TenantScope, q.TenantScope, q.AllowPlatform) {
			continue
		}
		if q.RequestID != "" && sp.RequestID != q.RequestID {
			continue
		}
		if q.TraceID != "" && sp.TraceID != q.TraceID {
			continue
		}
		if q.InvocationID != "" && sp.InvocationID != q.InvocationID {
			continue
		}
		out = append(out, sp)
	}
	return out, nil
}

func (m *MemoryStore) QueryComponentMetrics(_ context.Context, q MetricQuery) ([]MetricAggregateResult, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var pts []MetricPointRecord
	for _, pt := range m.metrics {
		if pt.Candidate {
			continue
		}
		if q.ComponentID != "" && pt.ComponentID != q.ComponentID {
			continue
		}
		if q.InstanceID != "" && pt.InstanceID != q.InstanceID {
			continue
		}
		if q.ComponentVersion != "" && pt.ComponentVersion != q.ComponentVersion {
			continue
		}
		if q.SemanticVersion != "" && pt.SemanticVersion != q.SemanticVersion {
			continue
		}
		if !scopeFilterMatches(pt.TenantScope, q.TenantScope, q.AllowPlatform) {
			continue
		}
		if q.MetricName != "" && pt.MetricName != q.MetricName {
			continue
		}
		if !q.Since.IsZero() && pt.BucketStart.Before(q.Since) {
			continue
		}
		if !q.Until.IsZero() && pt.BucketStart.After(q.Until) {
			continue
		}
		pts = append(pts, pt)
	}
	return aggregateMetricPoints(pts, q.BucketMinutes), nil
}

func descriptorKey(id, version string) string {
	return id + "@" + version
}

func (m *MemoryStore) SaveDescriptor(_ context.Context, snap PackageDescriptorSnapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if snap.CreatedAt.IsZero() {
		snap.CreatedAt = time.Now().UTC()
	}
	k := descriptorKey(snap.ComponentID, snap.Version)
	if existing, ok := m.descriptors[k]; ok && existing.PackageDigest != "" && snap.PackageDigest != "" && existing.PackageDigest != snap.PackageDigest {
		// Preserve historical digest snapshot immutability; do not overwrite existing different digest
		return nil
	}
	m.descriptors[k] = snap
	return nil
}

func (m *MemoryStore) GetDescriptor(_ context.Context, componentID, version string) (PackageDescriptorSnapshot, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	d, ok := m.descriptors[descriptorKey(componentID, version)]
	return d, ok, nil
}

func (m *MemoryStore) ListDescriptors(_ context.Context, componentID string) ([]PackageDescriptorSnapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []PackageDescriptorSnapshot
	for _, d := range m.descriptors {
		if componentID == "" || d.ComponentID == componentID {
			out = append(out, d)
		}
	}
	return out, nil
}

func stateKeyTuple(componentID, instanceID, tenantScope, stateKey string) string {
	return componentID + "|" + instanceID + "|" + tenantScope + "|" + stateKey
}

func (m *MemoryStore) GetState(_ context.Context, componentID, instanceID, tenantScope, stateKey string) (ScopedStateRecord, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	rec, ok := m.states[stateKeyTuple(componentID, instanceID, tenantScope, stateKey)]
	if !ok {
		return ScopedStateRecord{}, false, nil
	}
	cp := rec
	cp.Payload = maps.Clone(rec.Payload)
	return cp, true, nil
}

func (m *MemoryStore) CompareAndSetState(_ context.Context, expectedRev int64, rec ScopedStateRecord) (ScopedStateRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := stateKeyTuple(rec.ComponentID, rec.InstanceID, rec.TenantScope, rec.StateKey)
	cur, exists := m.states[k]
	var curRev int64
	if exists {
		curRev = cur.Revision
	}
	if curRev != expectedRev {
		return ScopedStateRecord{}, ErrStateRevisionConflict
	}
	rec.Revision = curRev + 1
	rec.UpdatedAt = time.Now().UTC()
	rec.Payload = maps.Clone(rec.Payload)
	m.states[k] = rec
	return rec, nil
}

func (m *MemoryStore) PruneOlderThan(_ context.Context, cutoff time.Time) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var removed int64

	keptTraces := m.traces[:0]
	for _, t := range m.traces {
		if t.CreatedAt.Before(cutoff) {
			removed++
			continue
		}
		keptTraces = append(keptTraces, t)
	}
	m.traces = keptTraces

	keptLogs := m.logs[:0]
	for _, l := range m.logs {
		if l.Timestamp.Before(cutoff) {
			removed++
			continue
		}
		keptLogs = append(keptLogs, l)
	}
	m.logs = keptLogs

	keptSpans := m.spans[:0]
	for _, s := range m.spans {
		if s.StartTime.Before(cutoff) {
			removed++
			continue
		}
		keptSpans = append(keptSpans, s)
	}
	m.spans = keptSpans

	for mk, mp := range m.metrics {
		if mp.BucketStart.Before(cutoff) {
			delete(m.metrics, mk)
			removed++
		}
	}
	return removed, nil
}
