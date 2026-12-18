package telemetry

import (
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
)

const (
	defaultIngestQueueCap = 256
	maxAttrPairs          = 12
	maxAttrValLen         = 256
	maxLogMessageLen      = 1024
)

// Ingester performs non-blocking bounded queuing, governance validation/redaction, and async batch persistence (D78, D79).
type Ingester struct {
	store     Store
	queue     chan TelemetryBatch
	syncCh    chan chan struct{}
	retention time.Duration
	stopCh    chan struct{}
	stopOnce  sync.Once
	wg        sync.WaitGroup

	faultMu   sync.RWMutex
	faultHook func() error

	accepted       atomic.Int64
	flushed        atomic.Int64
	duplicates     atomic.Int64
	droppedLogs    atomic.Int64
	droppedSpans   atomic.Int64
	droppedMetrics atomic.Int64
	invalidEvents  atomic.Int64
	lateRejected   atomic.Int64
	flushErrors    atomic.Int64
	lastLatencyMs  atomic.Int64
	inflightFlush  atomic.Int32
	lastErrMu      sync.Mutex
	lastErr        string
}

func NewIngester(store Store, queueCap int, retention time.Duration) *Ingester {
	if queueCap <= 0 {
		queueCap = defaultIngestQueueCap
	}
	if retention <= 0 {
		retention = 24 * time.Hour
	}
	ing := &Ingester{
		store:     store,
		queue:     make(chan TelemetryBatch, queueCap),
		syncCh:    make(chan chan struct{}),
		retention: retention,
		stopCh:    make(chan struct{}),
	}
	ing.wg.Add(1)
	go ing.runLoop()
	return ing
}

func (ing *Ingester) Store() Store {
	if ing == nil {
		return nil
	}
	return ing.store
}

// SetFlushFaultHook injects deterministic storage failure for A14-06 tests.
func (ing *Ingester) SetFlushFaultHook(fn func() error) {
	ing.faultMu.Lock()
	ing.faultHook = fn
	ing.faultMu.Unlock()
}

func (ing *Ingester) RecordLateRejected(n int64) {
	if ing != nil && n > 0 {
		ing.lateRejected.Add(n)
	}
}

func (ing *Ingester) RecordInvalid(n int64) {
	if ing != nil && n > 0 {
		ing.invalidEvents.Add(n)
	}
}

// Enqueue validates governance rules, sanitizes/redacts, and pushes batch without blocking callers (drops if full).
func (ing *Ingester) Enqueue(batch TelemetryBatch, desc *PackageDescriptorSnapshot) bool {
	if ing == nil || ing.store == nil {
		return false
	}
	clean := ing.sanitizeBatch(batch, desc)
	if len(clean.Logs) == 0 && len(clean.Spans) == 0 && len(clean.Metrics) == 0 {
		return true
	}
	select {
	case ing.queue <- clean:
		ing.accepted.Add(1)
		return true
	default:
		ing.droppedLogs.Add(int64(len(clean.Logs)))
		ing.droppedSpans.Add(int64(len(clean.Spans)))
		ing.droppedMetrics.Add(int64(len(clean.Metrics)))
		return false
	}
}

// FlushNow drains queued batches deterministically through the single consumer loop.
func (ing *Ingester) FlushNow(ctx context.Context) error {
	if ing == nil || ing.store == nil {
		return nil
	}
	done := make(chan struct{})
	select {
	case ing.syncCh <- done:
	case <-ing.stopCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (ing *Ingester) Close(ctx context.Context) error {
	if ing == nil {
		return nil
	}
	ing.stopOnce.Do(func() {
		close(ing.stopCh)
	})
	done := make(chan struct{})
	go func() {
		ing.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

func (ing *Ingester) Diagnostics() IngestDiagnostics {
	if ing == nil {
		return IngestDiagnostics{}
	}
	mode := "none"
	if ing.store != nil {
		mode = ing.store.StorageMode()
	}
	ing.lastErrMu.Lock()
	le := ing.lastErr
	ing.lastErrMu.Unlock()
	return IngestDiagnostics{
		StorageMode:        mode,
		QueueLen:           len(ing.queue),
		QueueCap:           cap(ing.queue),
		BatchesAccepted:    ing.accepted.Load(),
		BatchesFlushed:     ing.flushed.Load(),
		DuplicateBatches:   ing.duplicates.Load(),
		DroppedLogs:        ing.droppedLogs.Load(),
		DroppedSpans:       ing.droppedSpans.Load(),
		DroppedMetrics:     ing.droppedMetrics.Load(),
		InvalidEvents:      ing.invalidEvents.Load(),
		LateRejected:       ing.lateRejected.Load(),
		FlushErrors:        ing.flushErrors.Load(),
		LastFlushLatencyMs: ing.lastLatencyMs.Load(),
		LastError:          le,
	}
}

func (ing *Ingester) runLoop() {
	defer ing.wg.Done()
	pruneTicker := time.NewTicker(10 * time.Minute)
	defer pruneTicker.Stop()

	for {
		select {
		case b := <-ing.queue:
			ing.persistWithRetry(context.Background(), b)
		case done := <-ing.syncCh:
			ing.drainQueue(context.Background())
			close(done)
		case <-pruneTicker.C:
			_, _ = ing.store.PruneOlderThan(context.Background(), time.Now().UTC().Add(-ing.retention))
		case <-ing.stopCh:
			drainCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			ing.drainQueue(drainCtx)
			cancel()
			return
		}
	}
}

func (ing *Ingester) drainQueue(ctx context.Context) {
	for {
		select {
		case b := <-ing.queue:
			ing.persistWithRetry(ctx, b)
		default:
			return
		}
	}
}

func (ing *Ingester) persistWithRetry(ctx context.Context, b TelemetryBatch) {
	ing.inflightFlush.Add(1)
	defer ing.inflightFlush.Add(-1)
	start := time.Now()
	var err error
	var dup bool
	for attempt := 0; attempt < 3; attempt++ {
		ing.faultMu.RLock()
		fh := ing.faultHook
		ing.faultMu.RUnlock()
		if fh != nil {
			err = fh()
		} else {
			dup, err = ing.store.IngestBatch(ctx, b)
		}
		if err == nil {
			ing.lastLatencyMs.Store(time.Since(start).Milliseconds())
			ing.flushed.Add(1)
			if dup {
				ing.duplicates.Add(1)
			}
			return
		}
		select {
		case <-ctx.Done():
			break
		case <-time.After(50 * time.Millisecond):
		}
	}
	ing.lastLatencyMs.Store(time.Since(start).Milliseconds())
	ing.flushErrors.Add(1)
	ing.droppedLogs.Add(int64(len(b.Logs)))
	ing.droppedSpans.Add(int64(len(b.Spans)))
	ing.droppedMetrics.Add(int64(len(b.Metrics)))
	ing.lastErrMu.Lock()
	ing.lastErr = core.RedactSecrets(err.Error())
	ing.lastErrMu.Unlock()
}

func (ing *Ingester) sanitizeBatch(batch TelemetryBatch, desc *PackageDescriptorSnapshot) TelemetryBatch {
	out := TelemetryBatch{
		BatchID:          batch.BatchID,
		ComponentID:      batch.ComponentID,
		InstanceID:       batch.InstanceID,
		ComponentVersion: batch.ComponentVersion,
		PackageDigest:    batch.PackageDigest,
		WorkerGeneration: batch.WorkerGeneration,
		ReplicaID:        batch.ReplicaID,
	}

	var metricSpecs map[string]core.MetricDescriptor
	if desc != nil && desc.Observability != nil {
		metricSpecs = make(map[string]core.MetricDescriptor, len(desc.Observability.Metrics))
		for _, md := range desc.Observability.Metrics {
			metricSpecs[md.Name] = md
		}
	}

	for _, lg := range batch.Logs {
		if lg.Message == "" && lg.Source == "" {
			ing.invalidEvents.Add(1)
			continue
		}
		lg.Message = core.RedactSecrets(truncateStr(lg.Message, maxLogMessageLen, &lg.Truncated))
		lg.Attrs = sanitizeAttrs(lg.Attrs, nil)
		switch lg.Level {
		case "debug", "info", "warn", "error":
		default:
			lg.Level = "info"
		}
		if lg.Timestamp.IsZero() {
			lg.Timestamp = time.Now().UTC()
		}
		out.Logs = append(out.Logs, lg)
	}

	for _, sp := range batch.Spans {
		if sp.Name == "" || sp.SpanID == "" || sp.DurationMicros < 0 {
			ing.invalidEvents.Add(1)
			continue
		}
		sp.Name = truncateStr(sp.Name, 128, nil)
		sp.StatusMessage = core.RedactSecrets(truncateStr(sp.StatusMessage, 256, nil))
		sp.Attrs = sanitizeAttrs(sp.Attrs, nil)
		if sp.Status != "error" {
			sp.Status = "ok"
		}
		if sp.StartTime.IsZero() {
			sp.StartTime = time.Now().UTC()
		}
		out.Spans = append(out.Spans, sp)
	}

	for _, pt := range batch.Metrics {
		if math.IsNaN(pt.Value) || math.IsInf(pt.Value, 0) || math.IsNaN(pt.Min) || math.IsNaN(pt.Max) {
			ing.invalidEvents.Add(1)
			continue
		}
		if pt.MetricType == "counter" && (pt.Value < 0 || pt.Count < 0) {
			ing.invalidEvents.Add(1)
			continue
		}
		// Enforce declared metric contract when descriptor has declared metrics (D76, D79)
		var declared *core.MetricDescriptor
		if metricSpecs != nil {
			md, exists := metricSpecs[pt.MetricName]
			if !exists {
				ing.invalidEvents.Add(1)
				continue
			}
			if pt.MetricType != "" && md.Type != "" && pt.MetricType != md.Type {
				ing.invalidEvents.Add(1)
				continue
			}
			declared = &md
			pt.MetricType = md.Type
			pt.Unit = md.Unit
			pt.Aggregation = md.Aggregation
			if pt.SemanticVersion == "" {
				pt.SemanticVersion = md.SemanticVersion
			}
		}
		if pt.SemanticVersion == "" {
			pt.SemanticVersion = "1"
		}
		cleanDims, ok := sanitizeMetricDims(pt.Dimensions, declared)
		if !ok {
			ing.invalidEvents.Add(1)
			continue
		}
		pt.Dimensions = cleanDims
		pt.DimKey = canonicalDimKey(cleanDims)
		if pt.BucketStart.IsZero() {
			pt.BucketStart = time.Now().UTC().Truncate(time.Minute)
		}
		out.Metrics = append(out.Metrics, pt)
	}
	return out
}

func sanitizeAttrs(in map[string]string, _ *core.MetricDescriptor) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, minInt(len(in), maxAttrPairs))
	count := 0
	for k, v := range in {
		if count >= maxAttrPairs {
			break
		}
		if k == "" {
			continue
		}
		if core.IsForbiddenMetricLabelKey(k) {
			out[k] = "[REDACTED_DIM]"
			count++
			continue
		}
		out[truncateStr(k, 64, nil)] = core.RedactSecrets(truncateStr(v, maxAttrValLen, nil))
		count++
	}
	return out
}

func sanitizeMetricDims(in map[string]string, md *core.MetricDescriptor) (map[string]string, bool) {
	if len(in) == 0 {
		return nil, true
	}
	if len(in) > core.MaxDimsPerMetric {
		return nil, false
	}
	var allowed map[string]map[string]bool
	if md != nil {
		allowed = make(map[string]map[string]bool, len(md.Dimensions))
		for _, d := range md.Dimensions {
			vals := make(map[string]bool, len(d.AllowedValues))
			for _, av := range d.AllowedValues {
				vals[av] = true
			}
			allowed[d.Name] = vals
		}
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		if core.IsForbiddenMetricLabelKey(k) {
			return nil, false
		}
		if allowed != nil {
			valSet, ok := allowed[k]
			if !ok {
				return nil, false
			}
			if len(valSet) > 0 && !valSet[v] {
				return nil, false
			}
		}
		out[truncateStr(k, 64, nil)] = core.RedactSecrets(truncateStr(v, 64, nil))
	}
	return out, true
}

func truncateStr(s string, limit int, truncatedFlag *bool) string {
	if len(s) <= limit {
		return s
	}
	if truncatedFlag != nil {
		*truncatedFlag = true
	}
	return s[:limit] + "...[truncated]"
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// Helper for human-readable error strings
func DescribeAggregate(r MetricAggregateResult) string {
	if !r.HasData {
		return "no data"
	}
	if r.Scalar != nil {
		return fmt.Sprintf("%s=%.2f (%s)", r.MetricName, *r.Scalar, r.Aggregation)
	}
	return fmt.Sprintf("%s count=%d", r.MetricName, r.Count)
}
