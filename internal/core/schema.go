package core

import (
	"fmt"
	"math"
	"slices"
)

// FieldType constrains component configuration schema types.
type FieldType string

const (
	FieldString      FieldType = "string"
	FieldInt         FieldType = "int"
	FieldFloat       FieldType = "float"
	FieldBool        FieldType = "bool"
	FieldStringSlice FieldType = "string_slice"
	FieldObject      FieldType = "object"
)

// FieldSchema describes a single configuration field for validation and Web editing.
type FieldSchema struct {
	Name        string    `json:"name"`
	Type        FieldType `json:"type"`
	Required    bool      `json:"required"`
	Default     any       `json:"default,omitempty"`
	Min         *float64  `json:"min,omitempty"`
	Max         *float64  `json:"max,omitempty"`
	Enum        []string  `json:"enum,omitempty"`
	Description string    `json:"description,omitempty"`
}

// ConfigSchema defines the full schema of a component's configuration.
type ConfigSchema struct {
	Fields       []FieldSchema `json:"fields"`
	AllowUnknown bool          `json:"allow_unknown,omitempty"`
}

// ComponentDescriptor is the static + runtime metadata exported for validation and Web UI.
type ComponentDescriptor struct {
	Type           string         `json:"type"`
	Version        string         `json:"version"`
	Description    string         `json:"description"`
	Schema         ConfigSchema   `json:"schema"`
	JSONSchema     map[string]any `json:"json_schema,omitempty"`
	MountedHooks   []HookID       `json:"mounted_hooks"`
	RequiresBefore []string       `json:"requires_before,omitempty"`
	Services       []string       `json:"services,omitempty"`
	Source         string         `json:"source,omitempty"` // "builtin" | "worker_zip"
	Digest         string         `json:"digest,omitempty"`
}

// ValidateAndApplyDefaults validates raw config against schema, applies defaults, and rejects invalid/unknown fields.
func ValidateAndApplyDefaults(schema ConfigSchema, raw map[string]any) (map[string]any, error) {
	out := make(map[string]any)
	known := make(map[string]FieldSchema, len(schema.Fields))
	for _, f := range schema.Fields {
		known[f.Name] = f
	}

	if !schema.AllowUnknown {
		for k := range raw {
			if _, ok := known[k]; !ok {
				return nil, fmt.Errorf("unknown config field %q", k)
			}
		}
	} else {
		for k, v := range raw {
			if _, ok := known[k]; !ok {
				out[k] = v
			}
		}
	}

	for _, f := range schema.Fields {
		val, exists := raw[f.Name]
		if !exists || val == nil {
			if f.Default != nil {
				val = f.Default
			} else if f.Required {
				return nil, fmt.Errorf("missing required config field %q", f.Name)
			} else {
				continue
			}
		}

		norm, err := validateFieldValue(f, val)
		if err != nil {
			return nil, fmt.Errorf("field %q: %w", f.Name, err)
		}
		out[f.Name] = norm
	}

	return out, nil
}

func validateFieldValue(f FieldSchema, val any) (any, error) {
	switch f.Type {
	case FieldString:
		s, ok := val.(string)
		if !ok {
			return nil, fmt.Errorf("expected string, got %T", val)
		}
		if len(f.Enum) > 0 && !slices.Contains(f.Enum, s) {
			return nil, fmt.Errorf("value %q not in allowed enum %v", s, f.Enum)
		}
		return s, nil

	case FieldBool:
		b, ok := val.(bool)
		if !ok {
			return nil, fmt.Errorf("expected bool, got %T", val)
		}
		return b, nil

	case FieldInt:
		var n int
		switch v := val.(type) {
		case int:
			n = v
		case int64:
			n = int(v)
		case float64:
			if math.Trunc(v) != v {
				return nil, fmt.Errorf("expected integer, got float %v", v)
			}
			n = int(v)
		default:
			return nil, fmt.Errorf("expected int, got %T", val)
		}
		if f.Min != nil && float64(n) < *f.Min {
			return nil, fmt.Errorf("value %d < min %v", n, *f.Min)
		}
		if f.Max != nil && float64(n) > *f.Max {
			return nil, fmt.Errorf("value %d > max %v", n, *f.Max)
		}
		return n, nil

	case FieldFloat:
		var n float64
		switch v := val.(type) {
		case float64:
			n = v
		case float32:
			n = float64(v)
		case int:
			n = float64(v)
		case int64:
			n = float64(v)
		default:
			return nil, fmt.Errorf("expected float, got %T", val)
		}
		if math.IsNaN(n) || math.IsInf(n, 0) {
			return nil, fmt.Errorf("invalid float value")
		}
		if f.Min != nil && n < *f.Min {
			return nil, fmt.Errorf("value %v < min %v", n, *f.Min)
		}
		if f.Max != nil && n > *f.Max {
			return nil, fmt.Errorf("value %v > max %v", n, *f.Max)
		}
		return n, nil

	case FieldStringSlice:
		switch v := val.(type) {
		case []string:
			return append([]string(nil), v...), nil
		case []any:
			res := make([]string, 0, len(v))
			for _, item := range v {
				s, ok := item.(string)
				if !ok {
					return nil, fmt.Errorf("expected string element in slice, got %T", item)
				}
				res = append(res, s)
			}
			return res, nil
		default:
			return nil, fmt.Errorf("expected string_slice, got %T", val)
		}

	case FieldObject:
		m, ok := val.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("expected object, got %T", val)
		}
		return m, nil

	default:
		return nil, fmt.Errorf("unsupported schema field type %q", f.Type)
	}
}

// PtrFloat64 is a small helper for schema min/max declarations.
func PtrFloat64(v float64) *float64 {
	return &v
}
