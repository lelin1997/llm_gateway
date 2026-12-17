package core

import (
	"fmt"
	"regexp"
	"strings"
)

var (
	validIdentRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)
	validUnitRe  = regexp.MustCompile(`^[a-zA-Z0-9_%/-]{1,24}$`)
)

const (
	MaxDeclaredMetrics   = 64
	MaxDimsPerMetric     = 6
	MaxValuesPerDim      = 32
	MaxDeclaredStateView = 16
	MaxDashboardWidgets  = 32
	MaxDescriptorNameLen = 64
	MaxDescriptorTextLen = 256
)

// SupportedHostCapabilities enumerates all versioned Core Service capabilities exposed by Master.
var SupportedHostCapabilities = map[string]bool{
	"telemetry_batch@1":      true,
	"scoped_state@1":         true,
	"approved_detector_call": true,
	"inc_metric":             true,
	"record_audit":           true,
}

// CapabilityDecl declares a host capability required or optionally used by a Component ZIP.
type CapabilityDecl struct {
	Name     string `yaml:"name" json:"name"`
	Version  string `yaml:"version,omitempty" json:"version,omitempty"`
	Required bool   `yaml:"required,omitempty" json:"required,omitempty"`
}

func (c CapabilityDecl) Key() string {
	n := strings.TrimSpace(c.Name)
	v := strings.TrimSpace(c.Version)
	if v == "" {
		return n
	}
	return n + "@" + v
}

// DimensionSpec declares a bounded, allowlisted label dimension on a metric.
type DimensionSpec struct {
	Name          string   `yaml:"name" json:"name"`
	Description   string   `yaml:"description,omitempty" json:"description,omitempty"`
	AllowedValues []string `yaml:"allowed_values,omitempty" json:"allowed_values,omitempty"`
}

// MetricDescriptor self-describes a runtime or business operational metric in manifest.yaml (D76).
type MetricDescriptor struct {
	Name            string          `yaml:"name" json:"name"`
	Title           string          `yaml:"title,omitempty" json:"title,omitempty"`
	Description     string          `yaml:"description,omitempty" json:"description,omitempty"`
	Category        string          `yaml:"category,omitempty" json:"category,omitempty"` // business | runtime
	Type            string          `yaml:"type" json:"type"`                             // counter | gauge | histogram
	Unit            string          `yaml:"unit,omitempty" json:"unit,omitempty"`
	SemanticVersion string          `yaml:"semantic_version,omitempty" json:"semantic_version,omitempty"`
	Aggregation     string          `yaml:"aggregation,omitempty" json:"aggregation,omitempty"` // sum | latest | max | min | avg | per_replica | bucket_merge
	Buckets         []float64       `yaml:"buckets,omitempty" json:"buckets,omitempty"`         // histogram bucket upper bounds
	Dimensions      []DimensionSpec `yaml:"dimensions,omitempty" json:"dimensions,omitempty"`
	Display         string          `yaml:"display,omitempty" json:"display,omitempty"` // number | timeseries | distribution | table
}

// ObservabilitySpec groups self-described operational metrics & retention/sampling hints inside manifest.yaml.
type ObservabilitySpec struct {
	Metrics []MetricDescriptor `yaml:"metrics,omitempty" json:"metrics,omitempty"`
}

// StateFieldSpec declares an allowed read-only field projected from a scoped State view (D83).
type StateFieldSpec struct {
	Name        string `yaml:"name" json:"name"`
	Type        string `yaml:"type" json:"type"` // string | number | object | array | progress | status | steps
	Description string `yaml:"description,omitempty" json:"description,omitempty"`
	Secret      bool   `yaml:"secret,omitempty" json:"secret,omitempty"`
}

// StateViewSpec declares a scoped read-only state object maintained by the Component via Core Services State.
type StateViewSpec struct {
	Name          string           `yaml:"name" json:"name"`
	Description   string           `yaml:"description,omitempty" json:"description,omitempty"`
	SchemaVersion string           `yaml:"schema_version,omitempty" json:"schema_version,omitempty"`
	TenantScoped  bool             `yaml:"tenant_scoped,omitempty" json:"tenant_scoped,omitempty"`
	Fields        []StateFieldSpec `yaml:"fields,omitempty" json:"fields,omitempty"`
}

// DashboardSourceSpec identifies a validated read-only widget backing source (D83).
type DashboardSourceSpec struct {
	Kind  string `yaml:"kind" json:"kind"`                       // config | metric | state
	Ref   string `yaml:"ref" json:"ref"`                         // config property, metric name, or state view name
	Field string `yaml:"field,omitempty" json:"field,omitempty"` // bounded field within state object
}

// DashboardWidgetSpec declares one bounded generic UI widget rendered without custom code (D82).
type DashboardWidgetSpec struct {
	ID         string              `yaml:"id" json:"id"`
	Title      string              `yaml:"title" json:"title"`
	Type       string              `yaml:"type" json:"type"` // number | timeseries | distribution | table | progress | status | steps
	Source     DashboardSourceSpec `yaml:"source" json:"source"`
	Unit       string              `yaml:"unit,omitempty" json:"unit,omitempty"`
	Max        *float64            `yaml:"max,omitempty" json:"max,omitempty"`
	Denominator string             `yaml:"denominator,omitempty" json:"denominator,omitempty"`
	StatusMap  map[string]string   `yaml:"status_map,omitempty" json:"status_map,omitempty"` // raw_status -> ok|warn|danger|neutral|info
	Description string             `yaml:"description,omitempty" json:"description,omitempty"`
}

// DashboardSpec declares the generic component dashboard layout (D82).
type DashboardSpec struct {
	Version int                   `yaml:"version" json:"version"`
	Widgets []DashboardWidgetSpec `yaml:"widgets,omitempty" json:"widgets,omitempty"`
}

var forbiddenMetricLabelKeys = map[string]bool{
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

// IsForbiddenMetricLabelKey reports whether a label key violates high-cardinality or privacy governance (D79).
func IsForbiddenMetricLabelKey(k string) bool {
	lk := strings.ToLower(strings.TrimSpace(k))
	return forbiddenMetricLabelKeys[lk]
}

// ContainsUnsafeMarkupOrQuery rejects HTML, script tags, JS handlers, JSONPath, or SQL/script injection strings.
func ContainsUnsafeMarkupOrQuery(s string) bool {
	if s == "" {
		return false
	}
	ls := strings.ToLower(s)
	bad := []string{
		"<script", "</script", "<iframe", "<img", "<svg", "<object",
		"javascript:", "onerror=", "onload=", "onclick=",
		"$.", "${", "{{", "}}", "; drop ", "select *", "union select",
	}
	for _, pat := range bad {
		if strings.Contains(ls, pat) {
			return true
		}
	}
	return false
}

func validateSafeText(field, val string, maxLen int) error {
	if len(val) > maxLen {
		return fmt.Errorf("%s exceeds max length %d", field, maxLen)
	}
	if ContainsUnsafeMarkupOrQuery(val) {
		return fmt.Errorf("%s contains unsafe markup, script, or query pattern", field)
	}
	return nil
}

// ValidateComponentDescriptors validates Capabilities, Observability, StateViews, and Dashboard against JSON Schema (D76, D79, D81-D83).
func ValidateComponentDescriptors(caps []CapabilityDecl, obs *ObservabilitySpec, stateViews []StateViewSpec, dash *DashboardSpec, jsonSchema map[string]any) error {
	seenCap := make(map[string]bool)
	for _, c := range caps {
		name := strings.TrimSpace(c.Name)
		if !validIdentRe.MatchString(name) {
			return fmt.Errorf("invalid capability name %q", c.Name)
		}
		key := c.Key()
		if seenCap[key] {
			return fmt.Errorf("duplicate capability %q", key)
		}
		seenCap[key] = true
		if c.Required && !SupportedHostCapabilities[key] && !SupportedHostCapabilities[name] {
			return fmt.Errorf("required capability %q is not supported by host", key)
		}
	}

	metricMap := make(map[string]MetricDescriptor)
	if obs != nil {
		if len(obs.Metrics) > MaxDeclaredMetrics {
			return fmt.Errorf("observability declares %d metrics (max %d)", len(obs.Metrics), MaxDeclaredMetrics)
		}
		for i, m := range obs.Metrics {
			if !validIdentRe.MatchString(m.Name) {
				return fmt.Errorf("invalid metric name %q", m.Name)
			}
			if _, dup := metricMap[m.Name]; dup {
				return fmt.Errorf("duplicate metric descriptor %q", m.Name)
			}
			if err := validateSafeText("metric.title", m.Title, MaxDescriptorTextLen); err != nil {
				return err
			}
			if err := validateSafeText("metric.description", m.Description, MaxDescriptorTextLen); err != nil {
				return err
			}
			switch m.Type {
			case "counter", "gauge", "histogram":
			default:
				return fmt.Errorf("metric %q has unsupported type %q", m.Name, m.Type)
			}
			if m.Category != "" && m.Category != "business" && m.Category != "runtime" {
				return fmt.Errorf("metric %q has invalid category %q", m.Name, m.Category)
			}
			if m.Unit != "" && !validUnitRe.MatchString(m.Unit) {
				return fmt.Errorf("metric %q has invalid unit %q", m.Name, m.Unit)
			}
			switch m.Display {
			case "", "number", "timeseries", "distribution", "table":
			default:
				return fmt.Errorf("metric %q has unsupported display hint %q", m.Name, m.Display)
			}
			if m.Type == "gauge" && m.Aggregation != "" {
				switch m.Aggregation {
				case "latest", "max", "min", "avg", "per_replica":
				default:
					return fmt.Errorf("gauge metric %q has unsupported aggregation %q", m.Name, m.Aggregation)
				}
			}
			if m.Type == "histogram" && len(m.Buckets) > 0 {
				for bi := 1; bi < len(m.Buckets); bi++ {
					if m.Buckets[bi] <= m.Buckets[bi-1] {
						return fmt.Errorf("histogram metric %q buckets must be strictly increasing", m.Name)
					}
				}
			}
			if len(m.Dimensions) > MaxDimsPerMetric {
				return fmt.Errorf("metric %q declares %d dimensions (max %d)", m.Name, len(m.Dimensions), MaxDimsPerMetric)
			}
			seenDims := make(map[string]bool)
			for _, d := range m.Dimensions {
				if !validIdentRe.MatchString(d.Name) {
					return fmt.Errorf("metric %q has invalid dimension name %q", m.Name, d.Name)
				}
				if IsForbiddenMetricLabelKey(d.Name) {
					return fmt.Errorf("metric %q forbids high-cardinality/sensitive dimension %q", m.Name, d.Name)
				}
				if seenDims[d.Name] {
					return fmt.Errorf("metric %q has duplicate dimension %q", m.Name, d.Name)
				}
				seenDims[d.Name] = true
				if len(d.AllowedValues) > MaxValuesPerDim {
					return fmt.Errorf("metric %q dimension %q exceeds max allowed_values %d", m.Name, d.Name, MaxValuesPerDim)
				}
				for _, av := range d.AllowedValues {
					if err := validateSafeText("allowed_value", av, 64); err != nil {
						return err
					}
				}
			}
			if m.SemanticVersion == "" {
				m.SemanticVersion = "1"
				obs.Metrics[i].SemanticVersion = "1"
			}
			metricMap[m.Name] = m
		}
	}

	if len(stateViews) > MaxDeclaredStateView {
		return fmt.Errorf("state_views count %d exceeds max %d", len(stateViews), MaxDeclaredStateView)
	}
	stateMap := make(map[string]StateViewSpec, len(stateViews))
	for _, sv := range stateViews {
		if !validIdentRe.MatchString(sv.Name) {
			return fmt.Errorf("invalid state view name %q", sv.Name)
		}
		if _, dup := stateMap[sv.Name]; dup {
			return fmt.Errorf("duplicate state view %q", sv.Name)
		}
		if err := validateSafeText("state_view.description", sv.Description, MaxDescriptorTextLen); err != nil {
			return err
		}
		seenFields := make(map[string]bool)
		for _, sf := range sv.Fields {
			if !validIdentRe.MatchString(sf.Name) {
				return fmt.Errorf("state view %q has invalid field name %q", sv.Name, sf.Name)
			}
			if seenFields[sf.Name] {
				return fmt.Errorf("state view %q has duplicate field %q", sv.Name, sf.Name)
			}
			seenFields[sf.Name] = true
			if err := validateSafeText("state_view.field.description", sf.Description, MaxDescriptorTextLen); err != nil {
				return err
			}
		}
		stateMap[sv.Name] = sv
	}

	if dash != nil {
		if dash.Version <= 0 {
			return fmt.Errorf("dashboard.version must be >= 1")
		}
		if dash.Version > 1 {
			return fmt.Errorf("unsupported dashboard.version %d (supported: 1)", dash.Version)
		}
		if len(dash.Widgets) > MaxDashboardWidgets {
			return fmt.Errorf("dashboard widgets %d exceeds max %d", len(dash.Widgets), MaxDashboardWidgets)
		}
		schemaProps, _ := jsonSchema["properties"].(map[string]any)
		seenWidgets := make(map[string]bool, len(dash.Widgets))
		for _, w := range dash.Widgets {
			if !validIdentRe.MatchString(w.ID) {
				return fmt.Errorf("invalid dashboard widget id %q", w.ID)
			}
			if seenWidgets[w.ID] {
				return fmt.Errorf("duplicate dashboard widget id %q", w.ID)
			}
			seenWidgets[w.ID] = true
			if strings.TrimSpace(w.Title) == "" {
				return fmt.Errorf("dashboard widget %q requires non-empty title", w.ID)
			}
			if err := validateSafeText("widget.title", w.Title, MaxDescriptorTextLen); err != nil {
				return err
			}
			if err := validateSafeText("widget.description", w.Description, MaxDescriptorTextLen); err != nil {
				return err
			}
			if err := validateSafeText("widget.denominator", w.Denominator, 64); err != nil {
				return err
			}
			switch w.Type {
			case "number", "timeseries", "distribution", "table", "progress", "status", "steps":
			default:
				return fmt.Errorf("dashboard widget %q has unsupported type %q", w.ID, w.Type)
			}
			if w.Max != nil && *w.Max <= 0 {
				return fmt.Errorf("dashboard widget %q max must be positive", w.ID)
			}
			if w.Source.Field != "" && !validIdentRe.MatchString(w.Source.Field) {
				return fmt.Errorf("dashboard widget %q has invalid source.field %q", w.ID, w.Source.Field)
			}
			switch w.Source.Kind {
			case "config":
				if w.Type != "number" && w.Type != "progress" && w.Type != "status" {
					return fmt.Errorf("widget %q with source kind=config does not support type %q", w.ID, w.Type)
				}
				if w.Source.Field != "" {
					return fmt.Errorf("widget %q with source kind=config cannot specify nested expression/field %q", w.ID, w.Source.Field)
				}
				propRaw, exists := schemaProps[w.Source.Ref]
				if !exists {
					return fmt.Errorf("widget %q references unknown config field %q", w.ID, w.Source.Ref)
				}
				if propMap, ok := propRaw.(map[string]any); ok {
					if isSec, _ := propMap["x-secret-ref"].(bool); isSec {
						return fmt.Errorf("widget %q forbidden from displaying secret config ref %q", w.ID, w.Source.Ref)
					}
				}
			case "metric":
				mDesc, exists := metricMap[w.Source.Ref]
				if !exists {
					return fmt.Errorf("widget %q references undeclared metric %q", w.ID, w.Source.Ref)
				}
				if w.Type == "steps" || w.Type == "status" {
					return fmt.Errorf("widget %q with source kind=metric does not support type %q", w.ID, w.Type)
				}
				if w.Type == "distribution" && mDesc.Type == "histogram" && len(mDesc.Buckets) == 0 && len(mDesc.Dimensions) == 0 {
					// valid scalar/empty distribution
				}
			case "state":
				sv, exists := stateMap[w.Source.Ref]
				if !exists {
					return fmt.Errorf("widget %q references undeclared state view %q", w.ID, w.Source.Ref)
				}
				if w.Source.Field != "" && len(sv.Fields) > 0 {
					var matched *StateFieldSpec
					for idx := range sv.Fields {
						if sv.Fields[idx].Name == w.Source.Field {
							matched = &sv.Fields[idx]
							break
						}
					}
					if matched == nil {
						return fmt.Errorf("widget %q references undeclared field %q on state view %q", w.ID, w.Source.Field, sv.Name)
					}
					if matched.Secret {
						return fmt.Errorf("widget %q forbidden from displaying secret state field %q", w.ID, w.Source.Field)
					}
				}
			default:
				return fmt.Errorf("widget %q has invalid source.kind %q", w.ID, w.Source.Kind)
			}
			for sk, sv := range w.StatusMap {
				if err := validateSafeText("status_map key", sk, 64); err != nil {
					return err
				}
				switch sv {
				case "ok", "warn", "danger", "neutral", "info":
				default:
					return fmt.Errorf("widget %q status_map[%q] has invalid tone %q", w.ID, sk, sv)
				}
			}
		}
	}

	return nil
}
