package telemetry

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

// Store defines unified persistence & bounded read-only queries for v1.4/v1.5 observability and scoped state.
type Store interface {
	StorageMode() string
	EnsureSchema(ctx context.Context) error
	Close() error

	SaveGatewayTrace(ctx context.Context, rec GatewayTraceRecord) error
	QueryGatewayTraces(ctx context.Context, q TraceQuery) ([]GatewayTraceRecord, int, error)
	GetGatewayTrace(ctx context.Context, requestID, traceID string) (GatewayTraceRecord, bool, error)

	IngestBatch(ctx context.Context, batch TelemetryBatch) (duplicate bool, err error)
	QueryComponentLogs(ctx context.Context, q LogQuery) ([]ComponentLogRecord, int, error)
	QueryComponentSpans(ctx context.Context, q SpanQuery) ([]ComponentSpanRecord, error)
	QueryComponentMetrics(ctx context.Context, q MetricQuery) ([]MetricAggregateResult, error)

	SaveDescriptor(ctx context.Context, snap PackageDescriptorSnapshot) error
	GetDescriptor(ctx context.Context, componentID, version string) (PackageDescriptorSnapshot, bool, error)
	ListDescriptors(ctx context.Context, componentID string) ([]PackageDescriptorSnapshot, error)

	GetState(ctx context.Context, componentID, instanceID, tenantScope, stateKey string) (ScopedStateRecord, bool, error)
	CompareAndSetState(ctx context.Context, expectedRev int64, rec ScopedStateRecord) (ScopedStateRecord, error)

	PruneOlderThan(ctx context.Context, cutoff time.Time) (int64, error)
}

func canonicalDimKey(dims map[string]string) string {
	if len(dims) == 0 {
		return ""
	}
	keys := make([]string, 0, len(dims))
	for k := range dims {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte('|')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(dims[k])
	}
	return b.String()
}

// aggregateMetricPoints computes canonical statistics from stored metric points cleanly:
// - Counters sum increments
// - Gauges support latest / max / min / avg / per_replica (never blindly summed across replicas)
// - Histograms merge aligned bucket counts first, then estimate quantiles (never averages replica P99s).
func aggregateMetricPoints(points []MetricPointRecord, bucketMinutes int) []MetricAggregateResult {
	if len(points) == 0 {
		return nil
	}
	if bucketMinutes <= 0 {
		bucketMinutes = 1
	}
	type groupKey struct {
		name string
		sem  string
	}
	grouped := make(map[groupKey][]MetricPointRecord)
	for _, pt := range points {
		gk := groupKey{name: pt.MetricName, sem: pt.SemanticVersion}
		grouped[gk] = append(grouped[gk], pt)
	}

	keys := make([]groupKey, 0, len(grouped))
	for k := range grouped {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].name != keys[j].name {
			return keys[i].name < keys[j].name
		}
		return keys[i].sem < keys[j].sem
	})

	out := make([]MetricAggregateResult, 0, len(keys))
	for _, gk := range keys {
		pts := grouped[gk]
		first := pts[0]
		aggMode := first.Aggregation
		if aggMode == "" {
			switch first.MetricType {
			case "counter":
				aggMode = "sum"
			case "gauge":
				aggMode = "latest"
			case "histogram":
				aggMode = "bucket_merge"
			}
		}
		res := MetricAggregateResult{
			MetricName:      gk.name,
			MetricType:      first.MetricType,
			SemanticVersion: gk.sem,
			Unit:            first.Unit,
			HasData:         true,
			Aggregation:     aggMode,
		}

		// Track per-replica latest gauge & bucketed time series & dimension distribution
		replicaLatest := make(map[string]ReplicaGaugeSnapshot)
		bucketMap := make(map[int64]*TimePoint)
		dimMap := make(map[string]*DistributionSlice)
		var totalCount int64
		var totalSum float64
		var mergedBounds []float64
		var mergedCounts []int64
		var latestPoint MetricPointRecord

		for _, pt := range pts {
			if pt.BucketStart.After(latestPoint.BucketStart) {
				latestPoint = pt
			}
			totalCount += pt.Count
			totalSum += pt.Value

			repID := pt.ReplicaID
			if repID == "" {
				repID = "default"
			}
			prevRep, ok := replicaLatest[repID]
			if !ok || !pt.BucketStart.Before(prevRep.UpdatedAt) {
				replicaLatest[repID] = ReplicaGaugeSnapshot{ReplicaID: repID, Value: pt.Value, UpdatedAt: pt.BucketStart}
			}

			bUnix := pt.BucketStart.UTC().Truncate(time.Duration(bucketMinutes) * time.Minute).Unix()
			tp, ok := bucketMap[bUnix]
			if !ok {
				tp = &TimePoint{Timestamp: time.Unix(bUnix, 0).UTC()}
				bucketMap[bUnix] = tp
			}
			if first.MetricType == "gauge" {
				tp.Value = pt.Value
				tp.Count += 1
			} else {
				tp.Value += pt.Value
				tp.Count += pt.Count
			}

			dk := pt.DimKey
			if dk == "" && len(pt.Dimensions) > 0 {
				dk = canonicalDimKey(pt.Dimensions)
			}
			if dk == "" {
				dk = "default"
			}
			ds, ok := dimMap[dk]
			if !ok {
				ds = &DistributionSlice{Dimensions: pt.Dimensions, Label: dk}
				dimMap[dk] = ds
			}
			ds.Value += pt.Value
			ds.Count += pt.Count

			if first.MetricType == "histogram" && len(pt.HistBounds) > 0 && len(pt.HistCounts) == len(pt.HistBounds)+1 {
				if len(mergedBounds) == 0 {
					mergedBounds = append([]float64(nil), pt.HistBounds...)
					mergedCounts = make([]int64, len(pt.HistCounts))
				}
				if len(mergedCounts) == len(pt.HistCounts) && floatSlicesEqual(mergedBounds, pt.HistBounds) {
					for i, c := range pt.HistCounts {
						mergedCounts[i] += c
					}
				}
			}
		}

		res.Count = totalCount
		res.ReplicaCount = len(replicaLatest)

		switch first.MetricType {
		case "counter":
			val := totalSum
			res.Scalar = &val
		case "gauge":
			repSnaps := make([]ReplicaGaugeSnapshot, 0, len(replicaLatest))
			for _, rs := range replicaLatest {
				repSnaps = append(repSnaps, rs)
			}
			sort.Slice(repSnaps, func(i, j int) bool { return repSnaps[i].ReplicaID < repSnaps[j].ReplicaID })
			res.PerReplica = repSnaps
			if len(repSnaps) > 0 {
				var gVal float64
				switch aggMode {
				case "max":
					gVal = repSnaps[0].Value
					for _, rs := range repSnaps[1:] {
						if rs.Value > gVal {
							gVal = rs.Value
						}
					}
				case "min":
					gVal = repSnaps[0].Value
					for _, rs := range repSnaps[1:] {
						if rs.Value < gVal {
							gVal = rs.Value
						}
					}
				case "avg":
					sum := 0.0
					for _, rs := range repSnaps {
						sum += rs.Value
					}
					gVal = sum / float64(len(repSnaps))
				default: // latest / per_replica
					best := repSnaps[0]
					for _, rs := range repSnaps[1:] {
						if rs.UpdatedAt.After(best.UpdatedAt) {
							best = rs
						}
					}
					gVal = best.Value
				}
				res.Scalar = &gVal
			}
		case "histogram":
			if len(mergedCounts) > 0 {
				hs := &HistogramSummary{
					Bounds:    mergedBounds,
					Counts:    mergedCounts,
					Sum:       totalSum,
					Count:     totalCount,
					ApproxP50: approxHistogramQuantile(mergedBounds, mergedCounts, 0.50),
					ApproxP95: approxHistogramQuantile(mergedBounds, mergedCounts, 0.95),
					ApproxP99: approxHistogramQuantile(mergedBounds, mergedCounts, 0.99),
				}
				res.Histogram = hs
				if totalCount > 0 {
					mean := totalSum / float64(totalCount)
					res.Scalar = &mean
				}
			}
		}

		// Populate sorted time series
		bKeys := make([]int64, 0, len(bucketMap))
		for bk := range bucketMap {
			bKeys = append(bKeys, bk)
		}
		sort.Slice(bKeys, func(i, j int) bool { return bKeys[i] < bKeys[j] })
		res.Series = make([]TimePoint, 0, len(bKeys))
		for _, bk := range bKeys {
			res.Series = append(res.Series, *bucketMap[bk])
		}

		// Populate sorted distribution slices with safe non-zero denominator percentages
		var distTotal float64
		for _, ds := range dimMap {
			distTotal += ds.Value
		}
		res.Distribution = make([]DistributionSlice, 0, len(dimMap))
		for _, ds := range dimMap {
			cp := *ds
			if distTotal > 0 {
				cp.Percent = math.Round((cp.Value/distTotal)*10000) / 100
			}
			res.Distribution = append(res.Distribution, cp)
		}
		sort.Slice(res.Distribution, func(i, j int) bool {
			if res.Distribution[i].Value != res.Distribution[j].Value {
				return res.Distribution[i].Value > res.Distribution[j].Value
			}
			return res.Distribution[i].Label < res.Distribution[j].Label
		})

		out = append(out, res)
	}
	return out
}

func floatSlicesEqual(a, b []float64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func approxHistogramQuantile(bounds []float64, counts []int64, q float64) float64 {
	var total int64
	for _, c := range counts {
		total += c
	}
	if total <= 0 {
		return 0
	}
	target := float64(total) * q
	var cum int64
	for i, c := range counts {
		prevCum := cum
		cum += c
		if float64(cum) >= target {
			lower := 0.0
			if i > 0 {
				lower = bounds[i-1]
			}
			upper := lower * 1.5
			if i < len(bounds) {
				upper = bounds[i]
			} else if len(bounds) > 0 && lower == 0 {
				upper = bounds[len(bounds)-1]
			}
			if c == 0 {
				return upper
			}
			frac := (target - float64(prevCum)) / float64(c)
			return lower + frac*(upper-lower)
		}
	}
	if len(bounds) > 0 {
		return bounds[len(bounds)-1]
	}
	return 0
}

func scopeFilterMatches(recTenant string, filterTenant string, allowPlatform bool) bool {
	if recTenant == "" {
		return allowPlatform && filterTenant == ""
	}
	if filterTenant != "" {
		return recTenant == filterTenant
	}
	return allowPlatform
}

func normalizeLimitOffset(limit, defaultLimit, maxLimit, offset int) (int, int) {
	if limit <= 0 {
		limit = defaultLimit
	}
	if limit > maxLimit {
		limit = maxLimit
	}
	if offset < 0 {
		offset = 0
	}
	return limit, offset
}

func metricPointMatchKey(p MetricPointRecord) string {
	return fmt.Sprintf("%s|%s|%s|%s|%s|%s|%s|%d|%s|%v",
		p.ComponentID, p.InstanceID, p.ComponentVersion, p.SemanticVersion, p.ReplicaID, p.TenantScope,
		p.MetricName, p.BucketStart.UTC().Unix(), p.DimKey, p.Candidate)
}
