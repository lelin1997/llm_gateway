package core

import (
	"fmt"
	"sort"
	"strings"
)

// PrometheusText exports accumulated counters and histograms in Prometheus text exposition format.
func (m *InMemoryMetrics) PrometheusText() string {
	counters := m.SnapshotCounters()
	histograms := m.SnapshotHistograms()

	counterTotals := make(map[string]float64)
	histSum := make(map[string]float64)
	histCount := make(map[string]int64)
	metricTypes := make(map[string]string)

	for _, c := range counters {
		metricTypes[c.Name] = "counter"
		key := formatMetricKey(c.Name, c.Labels)
		counterTotals[key] += c.Value
	}
	for _, h := range histograms {
		metricTypes[h.Name] = "summary"
		key := formatMetricKey(h.Name, h.Labels)
		histSum[key] += h.Value
		histCount[key]++
	}

	var names []string
	for n := range metricTypes {
		names = append(names, n)
	}
	sort.Strings(names)

	var sb strings.Builder
	for _, name := range names {
		typ := metricTypes[name]
		fmt.Fprintf(&sb, "# TYPE %s %s\n", name, typ)
		if typ == "counter" {
			var keys []string
			prefix := name + "|"
			for k := range counterTotals {
				if strings.HasPrefix(k, prefix) {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)
			for _, k := range keys {
				lbl := strings.TrimPrefix(k, prefix)
				if lbl == "" {
					fmt.Fprintf(&sb, "%s %g\n", name, counterTotals[k])
				} else {
					fmt.Fprintf(&sb, "%s{%s} %g\n", name, lbl, counterTotals[k])
				}
			}
		} else {
			var keys []string
			prefix := name + "|"
			for k := range histCount {
				if strings.HasPrefix(k, prefix) {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)
			for _, k := range keys {
				lbl := strings.TrimPrefix(k, prefix)
				if lbl == "" {
					fmt.Fprintf(&sb, "%s_sum %g\n%s_count %d\n", name, histSum[k], name, histCount[k])
				} else {
					fmt.Fprintf(&sb, "%s_sum{%s} %g\n%s_count{%s} %d\n", name, lbl, histSum[k], name, lbl, histCount[k])
				}
			}
		}
	}
	return sb.String()
}

func formatMetricKey(name string, labels map[string]string) string {
	if len(labels) == 0 {
		return name + "|"
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		v := strings.ReplaceAll(labels[k], `"`, `\"`)
		parts = append(parts, fmt.Sprintf(`%s="%s"`, k, v))
	}
	return name + "|" + strings.Join(parts, ",")
}
