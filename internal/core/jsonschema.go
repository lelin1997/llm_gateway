package core

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

// ValidateJSONSchemaDefinition checks that a component's declared JSON Schema uses only supported
// schema constructs and obeys security hygiene (e.g. no plaintext defaults on x-secret-ref fields).
func ValidateJSONSchemaDefinition(schema map[string]any) error {
	if len(schema) == 0 {
		return nil
	}
	return validateSchemaNode(schema, "$")
}

func validateSchemaNode(node map[string]any, path string) error {
	for _, unsupported := range []string{"$ref", "oneOf", "anyOf", "allOf", "not", "patternProperties"} {
		if _, exists := node[unsupported]; exists {
			return fmt.Errorf("schema at %s uses unsupported keyword %q", path, unsupported)
		}
	}
	typ, _ := node["type"].(string)
	switch typ {
	case "", "object", "string", "integer", "number", "boolean", "array":
	default:
		return fmt.Errorf("schema at %s uses unsupported type %q", path, typ)
	}

	if isSecretRefField(node) {
		if def, exists := node["default"]; exists && def != nil && fmt.Sprint(def) != "" {
			return fmt.Errorf("schema at %s: x-secret-ref field must not define a plaintext default", path)
		}
	}

	if props, ok := node["properties"].(map[string]any); ok {
		for k, rawChild := range props {
			child, ok := rawChild.(map[string]any)
			if !ok {
				return fmt.Errorf("schema property %s.%s must be an object", path, k)
			}
			if err := validateSchemaNode(child, path+"."+k); err != nil {
				return err
			}
		}
	}
	if itemsRaw, exists := node["items"]; exists {
		itemsMap, ok := itemsRaw.(map[string]any)
		if !ok {
			return fmt.Errorf("schema items at %s must be an object", path)
		}
		if err := validateSchemaNode(itemsMap, path+"[]"); err != nil {
			return err
		}
	}
	return nil
}

func isSecretRefField(node map[string]any) bool {
	if b, ok := node["x-secret-ref"].(bool); ok && b {
		return true
	}
	if rt, ok := node["x-resource-type"].(string); ok && strings.EqualFold(strings.TrimSpace(rt), "secret") {
		return true
	}
	return false
}

// ValidateAndApplyJSONSchema validates a configuration object against a standard JSON Schema subset,
// fills defaults recursively, enforces required/range/enum constraints, and checks additionalProperties.
func ValidateAndApplyJSONSchema(schema map[string]any, raw map[string]any) (map[string]any, error) {
	if len(schema) == 0 {
		out := make(map[string]any, len(raw))
		for k, v := range raw {
			out[k] = v
		}
		return out, nil
	}
	if err := ValidateJSONSchemaDefinition(schema); err != nil {
		return nil, err
	}
	if raw == nil {
		raw = map[string]any{}
	}
	val, err := validateObjectNode(schema, raw, "$")
	if err != nil {
		return nil, err
	}
	return val, nil
}

func validateObjectNode(schema map[string]any, raw map[string]any, path string) (map[string]any, error) {
	out := make(map[string]any)
	props, _ := schema["properties"].(map[string]any)

	allowAdditional := true
	if ap, ok := schema["additionalProperties"].(bool); ok {
		allowAdditional = ap
	}

	for k, v := range raw {
		if _, known := props[k]; !known {
			if !allowAdditional {
				return nil, fmt.Errorf("%s: unknown config field %q (additionalProperties is false)", path, k)
			}
			out[k] = v
		}
	}

	requiredSet := make(map[string]bool)
	switch req := schema["required"].(type) {
	case []string:
		for _, r := range req {
			requiredSet[r] = true
		}
	case []any:
		for _, item := range req {
			if s, ok := item.(string); ok {
				requiredSet[s] = true
			}
		}
	}

	for name, rawProp := range props {
		propSchema, ok := rawProp.(map[string]any)
		if !ok {
			continue
		}
		val, exists := raw[name]
		if !exists || val == nil {
			if def, hasDef := propSchema["default"]; hasDef && def != nil {
				val = def
			} else if requiredSet[name] {
				return nil, fmt.Errorf("%s.%s: missing required field", path, name)
			} else {
				continue
			}
		}
		norm, err := validateValueNode(propSchema, val, path+"."+name)
		if err != nil {
			return nil, err
		}
		out[name] = norm
	}

	// Ensure required fields absent from properties are still enforced.
	for reqName := range requiredSet {
		if _, inProps := props[reqName]; !inProps {
			if val, ok := raw[reqName]; !ok || val == nil {
				return nil, fmt.Errorf("%s.%s: missing required field", path, reqName)
			}
		}
	}

	return out, nil
}

func validateValueNode(schema map[string]any, val any, path string) (any, error) {
	typ, _ := schema["type"].(string)
	switch typ {
	case "":
		return val, nil
	case "string":
		s, ok := val.(string)
		if !ok {
			return nil, fmt.Errorf("%s: expected string, got %T", path, val)
		}
		if err := checkEnum(schema, s, path); err != nil {
			return nil, err
		}
		return s, nil
	case "boolean":
		b, ok := val.(bool)
		if !ok {
			return nil, fmt.Errorf("%s: expected boolean, got %T", path, val)
		}
		return b, nil
	case "integer":
		n, err := toInt(val)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		if minV, has := toFloatOpt(schema["minimum"]); has && float64(n) < minV {
			return nil, fmt.Errorf("%s: value %d < minimum %v", path, n, minV)
		}
		if maxV, has := toFloatOpt(schema["maximum"]); has && float64(n) > maxV {
			return nil, fmt.Errorf("%s: value %d > maximum %v", path, n, maxV)
		}
		if err := checkEnum(schema, n, path); err != nil {
			return nil, err
		}
		return n, nil
	case "number":
		f, err := toFloat(val)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, fmt.Errorf("%s: invalid number", path)
		}
		if minV, has := toFloatOpt(schema["minimum"]); has && f < minV {
			return nil, fmt.Errorf("%s: value %v < minimum %v", path, f, minV)
		}
		if maxV, has := toFloatOpt(schema["maximum"]); has && f > maxV {
			return nil, fmt.Errorf("%s: value %v > maximum %v", path, f, maxV)
		}
		return f, nil
	case "array":
		itemsSchema, _ := schema["items"].(map[string]any)
		var rawItems []any
		switch arr := val.(type) {
		case []any:
			rawItems = arr
		case []string:
			rawItems = make([]any, len(arr))
			for i, s := range arr {
				rawItems[i] = s
			}
		default:
			return nil, fmt.Errorf("%s: expected array, got %T", path, val)
		}
		out := make([]any, 0, len(rawItems))
		for i, item := range rawItems {
			if itemsSchema != nil {
				norm, err := validateValueNode(itemsSchema, item, fmt.Sprintf("%s[%d]", path, i))
				if err != nil {
					return nil, err
				}
				out = append(out, norm)
			} else {
				out = append(out, item)
			}
		}
		return out, nil
	case "object":
		m, ok := val.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%s: expected object, got %T", path, val)
		}
		return validateObjectNode(schema, m, path)
	default:
		return nil, fmt.Errorf("%s: unsupported type %q", path, typ)
	}
}

func checkEnum(schema map[string]any, val any, path string) error {
	rawEnum, exists := schema["enum"]
	if !exists || rawEnum == nil {
		return nil
	}
	switch ev := rawEnum.(type) {
	case []string:
		if s, ok := val.(string); ok && !slices.Contains(ev, s) {
			return fmt.Errorf("%s: value %q not in enum %v", path, s, ev)
		}
	case []any:
		matched := false
		for _, cand := range ev {
			if fmt.Sprint(cand) == fmt.Sprint(val) {
				matched = true
				break
			}
		}
		if !matched {
			return fmt.Errorf("%s: value %v not in enum %v", path, val, ev)
		}
	}
	return nil
}

func toInt(val any) (int, error) {
	switch v := val.(type) {
	case int:
		return v, nil
	case int64:
		return int(v), nil
	case float64:
		if math.Trunc(v) != v {
			return 0, fmt.Errorf("expected integer, got %v", v)
		}
		return int(v), nil
	default:
		return 0, fmt.Errorf("expected integer, got %T", val)
	}
}

func toFloat(val any) (float64, error) {
	switch v := val.(type) {
	case float64:
		return v, nil
	case float32:
		return float64(v), nil
	case int:
		return float64(v), nil
	case int64:
		return float64(v), nil
	default:
		return 0, fmt.Errorf("expected number, got %T", val)
	}
}

func toFloatOpt(val any) (float64, bool) {
	if val == nil {
		return 0, false
	}
	f, err := toFloat(val)
	if err != nil {
		return 0, false
	}
	return f, true
}

// ConfigSchemaToJSONSchema converts legacy v1.1 ConfigSchema descriptors into standard JSON Schema
// so Web UI renders all components through a single unified JSON Schema engine.
func ConfigSchemaToJSONSchema(cs ConfigSchema) map[string]any {
	props := make(map[string]any, len(cs.Fields))
	var required []string
	for _, f := range cs.Fields {
		prop := map[string]any{
			"title": f.Name,
		}
		if f.Description != "" {
			prop["description"] = f.Description
		}
		if f.Default != nil {
			prop["default"] = f.Default
		}
		if f.Min != nil {
			prop["minimum"] = *f.Min
		}
		if f.Max != nil {
			prop["maximum"] = *f.Max
		}
		if len(f.Enum) > 0 {
			prop["enum"] = append([]string(nil), f.Enum...)
		}
		if f.Name == "credential_ref" {
			prop["x-secret-ref"] = true
		}
		switch f.Type {
		case FieldString:
			prop["type"] = "string"
		case FieldInt:
			prop["type"] = "integer"
		case FieldFloat:
			prop["type"] = "number"
		case FieldBool:
			prop["type"] = "boolean"
		case FieldStringSlice:
			prop["type"] = "array"
			prop["items"] = map[string]any{"type": "string"}
		case FieldObject:
			prop["type"] = "object"
		default:
			prop["type"] = "string"
		}
		props[f.Name] = prop
		if f.Required {
			required = append(required, f.Name)
		}
	}
	out := map[string]any{
		"type":                 "object",
		"properties":           props,
		"additionalProperties": cs.AllowUnknown,
	}
	if len(required) > 0 {
		out["required"] = required
	}
	return out
}
