package config

import (
	"bytes"
	"encoding/json"
	"fmt"

	"gopkg.in/yaml.v3"

	"github.com/lelin1997/llm_gateway/internal/kernel"
)

// ParseGatewayConfig parses either JSON or YAML into a unified GatewayConfig.
// Web, YAML files, and Management API share this exact parser and Kernel compiler.
func ParseGatewayConfig(raw []byte) (kernel.GatewayConfig, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return kernel.GatewayConfig{}, fmt.Errorf("empty gateway config")
	}

	var cfg kernel.GatewayConfig
	if trimmed[0] == '{' {
		if err := json.Unmarshal(trimmed, &cfg); err != nil {
			return kernel.GatewayConfig{}, fmt.Errorf("invalid JSON config: %w", err)
		}
		return cfg, nil
	}

	var rawYAML any
	if err := yaml.Unmarshal(trimmed, &rawYAML); err != nil {
		return kernel.GatewayConfig{}, fmt.Errorf("invalid YAML config: %w", err)
	}
	normalized := normalizeYAMLValue(rawYAML)
	jsonBytes, err := json.Marshal(normalized)
	if err != nil {
		return kernel.GatewayConfig{}, fmt.Errorf("convert YAML config to JSON: %w", err)
	}
	if err := json.Unmarshal(jsonBytes, &cfg); err != nil {
		return kernel.GatewayConfig{}, fmt.Errorf("decode normalized config: %w", err)
	}
	return cfg, nil
}

func normalizeYAMLValue(v any) any {
	switch val := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(val))
		for k, item := range val {
			out[k] = normalizeYAMLValue(item)
		}
		return out
	case map[any]any:
		out := make(map[string]any, len(val))
		for k, item := range val {
			out[fmt.Sprintf("%v", k)] = normalizeYAMLValue(item)
		}
		return out
	case []any:
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = normalizeYAMLValue(item)
		}
		return out
	default:
		return val
	}
}
