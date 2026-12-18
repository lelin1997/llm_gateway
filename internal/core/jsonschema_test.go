package core_test

import (
	"testing"

	"github.com/lelin1997/llm_gateway/internal/core"
)

func TestJSONSchemaValidationDefaultsAndSecurity(t *testing.T) {
	schema := map[string]any{
		"type":     "object",
		"required": []string{"detector", "timeout_ms"},
		"properties": map[string]any{
			"detector": map[string]any{
				"type":            "string",
				"x-resource-type": "detector",
			},
			"timeout_ms": map[string]any{
				"type":    "integer",
				"minimum": 50.0,
				"maximum": 30000.0,
				"default": 500,
			},
			"threshold": map[string]any{
				"type":    "number",
				"minimum": 0.0,
				"maximum": 1.0,
				"default": 0.8,
			},
			"mode": map[string]any{
				"type":    "string",
				"enum":    []string{"audit", "strict"},
				"default": "strict",
			},
			"tags": map[string]any{
				"type":    "array",
				"items":   map[string]any{"type": "string"},
				"default": []string{"pii"},
			},
			"nested": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"enabled": map[string]any{"type": "boolean", "default": true},
				},
			},
		},
		"additionalProperties": false,
	}

	// 1. Valid with defaults applied
	norm, err := core.ValidateAndApplyJSONSchema(schema, map[string]any{
		"detector": "det-a",
		"nested":   map[string]any{},
	})
	if err != nil {
		t.Fatalf("unexpected validation err: %v", err)
	}
	if norm["timeout_ms"] != 500 || norm["mode"] != "strict" {
		t.Fatalf("defaults not applied: %+v", norm)
	}

	// 2. Reject unknown field when additionalProperties=false
	if _, err := core.ValidateAndApplyJSONSchema(schema, map[string]any{
		"detector": "det-a",
		"bogus":    123,
	}); err == nil {
		t.Fatalf("expected unknown field rejected")
	}

	// 3. Reject out-of-range minimum / invalid enum
	if _, err := core.ValidateAndApplyJSONSchema(schema, map[string]any{
		"detector":   "det-a",
		"timeout_ms": 10,
	}); err == nil {
		t.Fatalf("expected minimum violation rejected")
	}
	if _, err := core.ValidateAndApplyJSONSchema(schema, map[string]any{
		"detector": "det-a",
		"mode":     "invalid",
	}); err == nil {
		t.Fatalf("expected enum violation rejected")
	}

	// 4. Reject plaintext default on x-secret-ref field
	badSecretSchema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"api_key_ref": map[string]any{
				"type":         "string",
				"x-secret-ref": true,
				"default":      "sk-plaintext-secret",
			},
		},
	}
	if err := core.ValidateJSONSchemaDefinition(badSecretSchema); err == nil {
		t.Fatalf("expected plaintext default on x-secret-ref rejected")
	}

	// 5. Reject unsupported $ref
	if err := core.ValidateJSONSchemaDefinition(map[string]any{"$ref": "#/defs/foo"}); err == nil {
		t.Fatalf("expected $ref rejected")
	}
}
