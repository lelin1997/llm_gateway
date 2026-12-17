package componentsdk

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	sdkMaxBufferedLogs   = 512
	sdkMaxBufferedSpans  = 512
	sdkMaxMetricSeries   = 512
	sdkFlushInterval     = 500 * time.Millisecond
	sdkFlushThreshold    = 64
	sdkDrainTimeout      = 800 * time.Millisecond
	sdkMaxMessageBytes   = 1024
	sdkMaxAttrPairs      = 12
	sdkMaxAttrValBytes   = 256
)

var (
	// ErrStateRevisionConflict is returned by ctx.State.CompareAndSet when Master reports a stale revision.
	ErrStateRevisionConflict = errors.New("component state revision conflict")
	// ErrForbiddenMetricLabel is returned locally if caller attempts high-cardinality or secret metric dimensions.
	ErrForbiddenMetricLabel = errors.New("forbidden metric dimension label")

	sdkSecretBearerRe = regexp.MustCompile(`(?i)(bearer\s+|sk-|api[_-]?key\s*[:=]\s*)[a-zA-Z0-9._-]{6,}`)
	defaultHistBounds = []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000}
)

var sdkForbiddenLabelKeys = map[string]bool{
	"request_id":    true,
	"trace_id":      true,
	"invocation_id": true,
	"span_id":       true,
	"prompt":        true,
	"messages":      true,
	"body":          true,
	"authorization": true,
	"api_key":       true,
	"secret":        true,
	"password":      true,
	"token":         true,
}

func randomHexID(nbytes int) string {
	b := make([]byte, nbytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// SanitizeSDKString strips newlines/secrets and enforces length caps on component telemetry strings.
func SanitizeSDKString(s string, maxLen int) string {
	s = strings.ReplaceAll(strings.ReplaceAll(s, "\r", " "), "\n", " ")
	s = sdkSecretBearerRe.ReplaceAllString(s, "${1}[REDACTED]")
	if maxLen > 0 && len(s) > maxLen {
		return s[:maxLen] + "...[truncated]"
	}
	return s
}

func sdkAttrsFromKV(kv ...any) map[string]string {
	if len(kv) < 2 {
		return nil
	}
	out := make(map[string]string, minSDKInt(len(kv)/2, sdkMaxAttrPairs))
	for i := 0; i+1 < len(kv) && len(out) < sdkMaxAttrPairs; i += 2 {
		k := SanitizeSDKString(fmt.Sprint(kv[i]), 64)
		if k == "" {
			continue
		}
		if sdkForbiddenLabelKeys[strings.ToLower(k)] {
			out[k] = "[REDACTED]"
			continue
		}
		out[k] = SanitizeSDKString(fmt.Sprint(kv[i+1]), sdkMaxAttrValBytes)
	}
	return out
}

func minSDKInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// telemetryCollector buffers Logs, Spans, and locally aggregated Metrics inside the Worker process
// and flushes them asynchronously over low-priority FrameTelemetryBatch frames (D74, D78).
type telemetryCollector struct {
	mu       sync.Mutex
	muxFn    func() *MuxConn
	wireFn   func() uint8
	logs     []TelemetryLogItem
	spans    []TelemetrySpanItem
	counters map[string]*aggMetricEntry
	gauges   map[string]*aggMetricEntry
	hists    map[string]*aggMetricEntry

	seq          atomic.Uint64
	droppedLogs  atomic.Int64
	droppedSpans atomic.Int64
	droppedMets  atomic.Int64
	invalidMets  atomic.Int64

	flushCh chan struct{}
	stopCh  chan struct{}
	doneCh  chan struct{}
	once    sync.Once
}

type aggMetricEntry struct {
	item TelemetryMetricItem
}

func newTelemetryCollector(muxFn func() *MuxConn, wireFn func() uint8) *telemetryCollector {
	tc := &telemetryCollector{
		muxFn:    muxFn,
		wireFn:   wireFn,
		counters: make(map[string]*aggMetricEntry),
		gauges:   make(map[string]*aggMetricEntry),
		hists:    make(map[string]*aggMetricEntry),
		flushCh:  make(chan struct{}, 1),
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
	go tc.loop()
	return tc
}

func (tc *telemetryCollector) triggerFlush() {
	select {
	case tc.flushCh <- struct{}{}:
	default:
	}
}

func (tc *telemetryCollector) loop() {
	defer close(tc.doneCh)
	tk := time.NewTicker(sdkFlushInterval)
	defer tk.Stop()
	for {
		select {
		case <-tc.flushCh:
			tc.flushOnce()
		case <-tk.C:
			tc.flushOnce()
		case <-tc.stopCh:
			tc.flushOnce()
			return
		}
	}
}

// Drain attempts one bounded final telemetry flush during graceful Worker shutdown (<= sdkDrainTimeout).
func (tc *telemetryCollector) Drain(timeout time.Duration) {
	if tc == nil {
		return
	}
	if timeout <= 0 {
		timeout = sdkDrainTimeout
	}
	tc.once.Do(func() { close(tc.stopCh) })
	select {
	case <-tc.doneCh:
	case <-time.After(timeout):
	}
}

func (tc *telemetryCollector) addLog(item TelemetryLogItem) {
	if tc == nil {
		return
	}
	if item.ID == "" {
		item.ID = fmt.Sprintf("wl-%d-%d", time.Now().UnixNano(), tc.seq.Add(1))
	}
	if item.TimestampMS == 0 {
		item.TimestampMS = time.Now().UTC().UnixMilli()
	}
	item.Message = SanitizeSDKString(item.Message, sdkMaxMessageBytes)

	var needFlush bool
	tc.mu.Lock()
	if len(tc.logs) >= sdkMaxBufferedLogs {
		tc.droppedLogs.Add(1)
		tc.mu.Unlock()
		return
	}
	tc.logs = append(tc.logs, item)
	needFlush = len(tc.logs)+len(tc.spans) >= sdkFlushThreshold
	tc.mu.Unlock()
	if needFlush {
		tc.triggerFlush()
	}
}

func (tc *telemetryCollector) addSpan(item TelemetrySpanItem) {
	if tc == nil || item.DurationMicros < 0 {
		return
	}
	if item.SpanID == "" {
		item.SpanID = randomHexID(8)
	}
	var needFlush bool
	tc.mu.Lock()
	if len(tc.spans) >= sdkMaxBufferedSpans {
		tc.droppedSpans.Add(1)
		tc.mu.Unlock()
		return
	}
	tc.spans = append(tc.spans, item)
	needFlush = len(tc.logs)+len(tc.spans) >= sdkFlushThreshold
	tc.mu.Unlock()
	if needFlush {
		tc.triggerFlush()
	}
}

func canonicalSDKDims(dims map[string]string) (string, map[string]string, bool) {
	if len(dims) == 0 {
		return "", nil, true
	}
	if len(dims) > 6 {
		return "", nil, false
	}
	keys := make([]string, 0, len(dims))
	clean := make(map[string]string, len(dims))
	for k, v := range dims {
		lk := strings.ToLower(strings.TrimSpace(k))
		if lk == "" || sdkForbiddenLabelKeys[lk] {
			return "", nil, false
		}
		sk := SanitizeSDKString(k, 64)
		sv := SanitizeSDKString(v, 64)
		clean[sk] = sv
		keys = append(keys, sk)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte('|')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(clean[k])
	}
	return b.String(), clean, true
}

func (tc *telemetryCollector) recordCounter(name, instanceID, tenantScope string, dims map[string]string, delta float64, candidate bool) {
	if tc == nil || math.IsNaN(delta) || math.IsInf(delta, 0) || delta < 0 || name == "" {
		if tc != nil {
			tc.invalidMets.Add(1)
		}
		return
	}
	dk, cleanDims, ok := canonicalSDKDims(dims)
	if !ok {
		tc.invalidMets.Add(1)
		return
	}
	bSec := time.Now().UTC().Truncate(time.Minute).Unix()
	key := fmt.Sprintf("c|%s|%s|%s|%d|%s|%v", name, instanceID, tenantScope, bSec, dk, candidate)

	tc.mu.Lock()
	e, exists := tc.counters[key]
	if !exists {
		if len(tc.counters)+len(tc.gauges)+len(tc.hists) >= sdkMaxMetricSeries {
			tc.droppedMets.Add(1)
			tc.mu.Unlock()
			return
		}
		e = &aggMetricEntry{item: TelemetryMetricItem{
			MetricName: name, MetricType: "counter", InstanceID: instanceID, TenantScope: tenantScope,
			Dimensions: cleanDims, BucketUnixSec: bSec, Candidate: candidate,
		}}
		tc.counters[key] = e
	}
	e.item.Count++
	e.item.Value += delta
	tc.mu.Unlock()
}

func (tc *telemetryCollector) recordGauge(name, instanceID, tenantScope string, dims map[string]string, val float64, candidate bool) {
	if tc == nil || math.IsNaN(val) || math.IsInf(val, 0) || name == "" {
		if tc != nil {
			tc.invalidMets.Add(1)
		}
		return
	}
	dk, cleanDims, ok := canonicalSDKDims(dims)
	if !ok {
		tc.invalidMets.Add(1)
		return
	}
	bSec := time.Now().UTC().Truncate(time.Minute).Unix()
	key := fmt.Sprintf("g|%s|%s|%s|%d|%s|%v", name, instanceID, tenantScope, bSec, dk, candidate)

	tc.mu.Lock()
	e, exists := tc.gauges[key]
	if !exists {
		if len(tc.counters)+len(tc.gauges)+len(tc.hists) >= sdkMaxMetricSeries {
			tc.droppedMets.Add(1)
			tc.mu.Unlock()
			return
		}
		e = &aggMetricEntry{item: TelemetryMetricItem{
			MetricName: name, MetricType: "gauge", InstanceID: instanceID, TenantScope: tenantScope,
			Dimensions: cleanDims, BucketUnixSec: bSec, Min: val, Max: val, Candidate: candidate,
		}}
		tc.gauges[key] = e
	}
	e.item.Count++
	e.item.Value = val
	if val < e.item.Min {
		e.item.Min = val
	}
	if val > e.item.Max {
		e.item.Max = val
	}
	tc.mu.Unlock()
}

func (tc *telemetryCollector) recordHistogram(name, instanceID, tenantScope string, dims map[string]string, bounds []float64, val float64, candidate bool) {
	if tc == nil || math.IsNaN(val) || math.IsInf(val, 0) || name == "" {
		if tc != nil {
			tc.invalidMets.Add(1)
		}
		return
	}
	if len(bounds) == 0 {
		bounds = defaultHistBounds
	}
	dk, cleanDims, ok := canonicalSDKDims(dims)
	if !ok {
		tc.invalidMets.Add(1)
		return
	}
	bSec := time.Now().UTC().Truncate(time.Minute).Unix()
	key := fmt.Sprintf("h|%s|%s|%s|%d|%s|%v", name, instanceID, tenantScope, bSec, dk, candidate)

	tc.mu.Lock()
	e, exists := tc.hists[key]
	if !exists {
		if len(tc.counters)+len(tc.gauges)+len(tc.hists) >= sdkMaxMetricSeries {
			tc.droppedMets.Add(1)
			tc.mu.Unlock()
			return
		}
		e = &aggMetricEntry{item: TelemetryMetricItem{
			MetricName: name, MetricType: "histogram", InstanceID: instanceID, TenantScope: tenantScope,
			Dimensions: cleanDims, BucketUnixSec: bSec, Min: val, Max: val, Candidate: candidate,
			HistBounds: append([]float64(nil), bounds...),
			HistCounts: make([]int64, len(bounds)+1),
		}}
		tc.hists[key] = e
	}
	e.item.Count++
	e.item.Value += val
	if val < e.item.Min {
		e.item.Min = val
	}
	if val > e.item.Max {
		e.item.Max = val
	}
	placed := false
	for i, ub := range e.item.HistBounds {
		if val <= ub {
			e.item.HistCounts[i]++
			placed = true
			break
		}
	}
	if !placed {
		e.item.HistCounts[len(e.item.HistBounds)]++
	}
	tc.mu.Unlock()
}

func (tc *telemetryCollector) flushOnce() {
	if tc == nil || tc.muxFn == nil {
		return
	}
	mux := tc.muxFn()
	if mux == nil {
		return
	}

	tc.mu.Lock()
	if len(tc.logs) == 0 && len(tc.spans) == 0 && len(tc.counters) == 0 && len(tc.gauges) == 0 && len(tc.hists) == 0 {
		tc.mu.Unlock()
		return
	}
	logs := tc.logs
	tc.logs = nil
	spans := tc.spans
	tc.spans = nil
	var metrics []TelemetryMetricItem
	for _, e := range tc.counters {
		metrics = append(metrics, e.item)
	}
	tc.counters = make(map[string]*aggMetricEntry)
	for _, e := range tc.gauges {
		metrics = append(metrics, e.item)
	}
	tc.gauges = make(map[string]*aggMetricEntry)
	for _, e := range tc.hists {
		metrics = append(metrics, e.item)
	}
	tc.hists = make(map[string]*aggMetricEntry)
	tc.mu.Unlock()

	batch := TelemetryBatchMsg{
		BatchID: fmt.Sprintf("b-%d-%d-%d", os.Getpid(), time.Now().UnixNano(), tc.seq.Add(1)),
		Logs:    logs,
		Spans:   spans,
		Metrics: metrics,
	}
	raw, err := MarshalPayload(batch)
	if err != nil {
		return
	}
	ver := WireVersion1
	if tc.wireFn != nil {
		ver = tc.wireFn()
	}
	if len(raw) <= MaxTelemetryFrameBytes {
		if !mux.NotifyLowPriority(FrameTelemetryBatch, ver, raw) {
			tc.droppedLogs.Add(int64(len(logs)))
			tc.droppedSpans.Add(int64(len(spans)))
			tc.droppedMets.Add(int64(len(metrics)))
		}
		return
	}

	// Chunk oversized batches safely under MaxTelemetryFrameBytes
	chunk := TelemetryBatchMsg{BatchID: batch.BatchID + "-m", Metrics: metrics}
	if cb, cerr := MarshalPayload(chunk); cerr == nil && len(cb) <= MaxTelemetryFrameBytes {
		if !mux.NotifyLowPriority(FrameTelemetryBatch, ver, cb) {
			tc.droppedMets.Add(int64(len(metrics)))
		}
	}
	for i := 0; i < len(logs); i += 50 {
		end := minSDKInt(i+50, len(logs))
		lb := TelemetryBatchMsg{BatchID: batch.BatchID + "-l" + strconv.Itoa(i), Logs: logs[i:end]}
		if cb, cerr := MarshalPayload(lb); cerr == nil && len(cb) <= MaxTelemetryFrameBytes {
			if !mux.NotifyLowPriority(FrameTelemetryBatch, ver, cb) {
				tc.droppedLogs.Add(int64(end - i))
			}
		}
	}
	for i := 0; i < len(spans); i += 50 {
		end := minSDKInt(i+50, len(spans))
		sb := TelemetryBatchMsg{BatchID: batch.BatchID + "-s" + strconv.Itoa(i), Spans: spans[i:end]}
		if cb, cerr := MarshalPayload(sb); cerr == nil && len(cb) <= MaxTelemetryFrameBytes {
			if !mux.NotifyLowPriority(FrameTelemetryBatch, ver, cb) {
				tc.droppedSpans.Add(int64(end - i))
			}
		}
	}
}

// ---------- Ergonomic HookContext Helpers: Log, Trace, Metrics/Stats, State ----------

type SDKLogger struct {
	tc           *telemetryCollector
	reqID        string
	traceID      string
	invocationID string
	attemptID    string
	instanceID   string
	candidate    bool
}

func (l *SDKLogger) log(level, msg string, kv ...any) {
	if l == nil || l.tc == nil {
		return
	}
	l.tc.addLog(TelemetryLogItem{
		Level:        level,
		Message:      msg,
		Attrs:        sdkAttrsFromKV(kv...),
		RequestID:    l.reqID,
		TraceID:      l.traceID,
		InvocationID: l.invocationID,
		AttemptID:    l.attemptID,
		InstanceID:   l.instanceID,
		Candidate:    l.candidate,
	})
}

func (l *SDKLogger) Debug(msg string, kv ...any) { l.log("debug", msg, kv...) }
func (l *SDKLogger) Info(msg string, kv ...any)  { l.log("info", msg, kv...) }
func (l *SDKLogger) Warn(msg string, kv ...any)  { l.log("warn", msg, kv...) }
func (l *SDKLogger) Error(msg string, kv ...any) { l.log("error", msg, kv...) }

type SDKTracer struct {
	tc           *telemetryCollector
	reqID        string
	traceID      string
	invocationID string
	attemptID    string
	instanceID   string
	parentSpanID string
}

type Span struct {
	tracer    *SDKTracer
	spanID    string
	parentID  string
	name      string
	startWall time.Time
	startMono time.Time
	attrs     map[string]string
	status    string
	statusMsg string
	ended     bool
}

func (t *SDKTracer) Start(name string, kv ...any) *Span {
	if t == nil {
		return &Span{name: name, startWall: time.Now().UTC(), startMono: time.Now()}
	}
	sid := randomHexID(8)
	sp := &Span{
		tracer:    t,
		spanID:    sid,
		parentID:  t.parentSpanID,
		name:      SanitizeSDKString(name, 128),
		startWall: time.Now().UTC(),
		startMono: time.Now(), // Go monotonic clock for accurate elapsed duration inside process (D74)
		attrs:     sdkAttrsFromKV(kv...),
		status:    "ok",
	}
	t.parentSpanID = sid
	return sp
}

func (s *Span) SpanID() string { return s.spanID }

func (s *Span) SetAttr(k, v string) {
	if s == nil || s.ended {
		return
	}
	if s.attrs == nil {
		s.attrs = make(map[string]string)
	}
	if len(s.attrs) < sdkMaxAttrPairs {
		s.attrs[SanitizeSDKString(k, 64)] = SanitizeSDKString(v, sdkMaxAttrValBytes)
	}
}

func (s *Span) RecordError(err error) {
	if s == nil || err == nil || s.ended {
		return
	}
	s.status = "error"
	s.statusMsg = SanitizeSDKString(err.Error(), 256)
}

func (s *Span) End() {
	if s == nil || s.ended {
		return
	}
	s.ended = true
	if s.tracer == nil || s.tracer.tc == nil {
		return
	}
	durUs := time.Since(s.startMono).Microseconds()
	if durUs < 0 {
		durUs = 0
	}
	s.tracer.tc.addSpan(TelemetrySpanItem{
		SpanID:         s.spanID,
		ParentSpanID:   s.parentID,
		Name:           s.name,
		RequestID:      s.tracer.reqID,
		TraceID:        s.tracer.traceID,
		InvocationID:   s.tracer.invocationID,
		AttemptID:      s.tracer.attemptID,
		InstanceID:     s.tracer.instanceID,
		StartUnixNano:  s.startWall.UnixNano(),
		DurationMicros: durUs,
		Status:         s.status,
		StatusMessage:  s.statusMsg,
		Attrs:          s.attrs,
	})
}

type SDKMetrics struct {
	tc          *telemetryCollector
	instanceID  string
	tenantScope string
	candidate   bool
}

func (m *SDKMetrics) Counter(name string) *CounterMetric {
	return &CounterMetric{m: m, name: name}
}

func (m *SDKMetrics) Gauge(name string) *GaugeMetric {
	return &GaugeMetric{m: m, name: name}
}

func (m *SDKMetrics) Histogram(name string, bounds ...float64) *HistogramMetric {
	return &HistogramMetric{m: m, name: name, bounds: bounds}
}

type CounterMetric struct {
	m    *SDKMetrics
	name string
	dims map[string]string
}

func (c *CounterMetric) With(kv ...string) *CounterMetric {
	return &CounterMetric{m: c.m, name: c.name, dims: mergeKVStrings(c.dims, kv...)}
}
func (c *CounterMetric) Inc()          { c.Add(1) }
func (c *CounterMetric) Add(v float64) {
	if c == nil || c.m == nil || c.m.tc == nil {
		return
	}
	c.m.tc.recordCounter(c.name, c.m.instanceID, c.m.tenantScope, c.dims, v, c.m.candidate)
}

type GaugeMetric struct {
	m    *SDKMetrics
	name string
	dims map[string]string
}

func (g *GaugeMetric) With(kv ...string) *GaugeMetric {
	return &GaugeMetric{m: g.m, name: g.name, dims: mergeKVStrings(g.dims, kv...)}
}
func (g *GaugeMetric) Set(v float64) {
	if g == nil || g.m == nil || g.m.tc == nil {
		return
	}
	g.m.tc.recordGauge(g.name, g.m.instanceID, g.m.tenantScope, g.dims, v, g.m.candidate)
}

type HistogramMetric struct {
	m      *SDKMetrics
	name   string
	dims   map[string]string
	bounds []float64
}

func (h *HistogramMetric) With(kv ...string) *HistogramMetric {
	return &HistogramMetric{m: h.m, name: h.name, dims: mergeKVStrings(h.dims, kv...), bounds: h.bounds}
}
func (h *HistogramMetric) Observe(v float64) {
	if h == nil || h.m == nil || h.m.tc == nil {
		return
	}
	h.m.tc.recordHistogram(h.name, h.m.instanceID, h.m.tenantScope, h.dims, h.bounds, v, h.m.candidate)
}

func mergeKVStrings(base map[string]string, kv ...string) map[string]string {
	out := make(map[string]string, len(base)+len(kv)/2)
	for k, v := range base {
		out[k] = v
	}
	for i := 0; i+1 < len(kv); i += 2 {
		out[kv[i]] = kv[i+1]
	}
	return out
}

// StateSnapshot represents a typed scoped business state returned by Master Core Services State (D81, D83).
type StateSnapshot struct {
	Found    bool
	Revision int64
	Payload  map[string]any
}

type SDKStateClient struct {
	ctx        context.Context
	mux        *MuxConn
	wireVer    uint8
	instanceID string
	requestID  string
	tenantID   string
}

func (s *SDKStateClient) Get(stateKey string) (StateSnapshot, error) {
	if s == nil || s.mux == nil {
		return StateSnapshot{}, errors.New("state service unavailable")
	}
	req := StateOpReq{
		Op:          "get",
		InstanceID:  s.instanceID,
		RequestID:   s.requestID,
		TenantScope: s.tenantID,
		StateKey:    stateKey,
	}
	raw, err := MarshalPayload(req)
	if err != nil {
		return StateSnapshot{}, err
	}
	respFrame, err := s.mux.CallRaw(s.ctx, FrameStateReq, s.wireVer, raw)
	if err != nil {
		return StateSnapshot{}, err
	}
	var resp StateOpResp
	if err := UnmarshalPayload(respFrame.Payload, &resp); err != nil {
		return StateSnapshot{}, err
	}
	if !resp.OK {
		return StateSnapshot{}, fmt.Errorf("%s: %s", resp.ErrorCode, resp.Error)
	}
	return StateSnapshot{Found: resp.Found, Revision: resp.Revision, Payload: resp.Payload}, nil
}

func (s *SDKStateClient) CompareAndSet(stateKey string, expectedRev int64, releaseID, schemaVersion string, payload map[string]any) (StateSnapshot, error) {
	if s == nil || s.mux == nil {
		return StateSnapshot{}, errors.New("state service unavailable")
	}
	req := StateOpReq{
		Op:            "cas",
		InstanceID:    s.instanceID,
		RequestID:     s.requestID,
		TenantScope:   s.tenantID,
		StateKey:      stateKey,
		ReleaseID:     releaseID,
		SchemaVersion: schemaVersion,
		ExpectedRev:   expectedRev,
		Payload:       payload,
	}
	raw, err := MarshalPayload(req)
	if err != nil {
		return StateSnapshot{}, err
	}
	respFrame, err := s.mux.CallRaw(s.ctx, FrameStateReq, s.wireVer, raw)
	if err != nil {
		return StateSnapshot{}, err
	}
	var resp StateOpResp
	if err := UnmarshalPayload(respFrame.Payload, &resp); err != nil {
		return StateSnapshot{}, err
	}
	if resp.Conflict {
		return StateSnapshot{}, ErrStateRevisionConflict
	}
	if !resp.OK {
		return StateSnapshot{}, fmt.Errorf("%s: %s", resp.ErrorCode, resp.Error)
	}
	return StateSnapshot{Found: true, Revision: resp.Revision, Payload: resp.Payload}, nil
}
