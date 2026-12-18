package core_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/lelin1997/llm_gateway/internal/core"
)

func TestSchemaValidationAndDefaults(t *testing.T) {
	schema := core.ConfigSchema{
		Fields: []core.FieldSchema{
			{Name: "model", Type: core.FieldString, Required: true},
			{Name: "retries", Type: core.FieldInt, Default: 2, Min: core.PtrFloat64(0), Max: core.PtrFloat64(5)},
			{Name: "mode", Type: core.FieldString, Default: "fast", Enum: []string{"fast", "accurate"}},
		},
	}

	out, err := core.ValidateAndApplyDefaults(schema, map[string]any{"model": "gpt-mock"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if out["retries"] != 2 || out["mode"] != "fast" {
		t.Fatalf("defaults not applied: %+v", out)
	}

	if _, err := core.ValidateAndApplyDefaults(schema, map[string]any{}); err == nil {
		t.Fatalf("expected error for missing required field")
	}
	if _, err := core.ValidateAndApplyDefaults(schema, map[string]any{"model": "m", "retries": 10}); err == nil {
		t.Fatalf("expected error for max constraint violation")
	}
	if _, err := core.ValidateAndApplyDefaults(schema, map[string]any{"model": "m", "mode": "invalid"}); err == nil {
		t.Fatalf("expected error for invalid enum")
	}
	if _, err := core.ValidateAndApplyDefaults(schema, map[string]any{"model": "m", "extra": 1}); err == nil {
		t.Fatalf("expected error for unknown field")
	}
}

func TestSecretRedaction(t *testing.T) {
	raw := "failed with Bearer sk-abc123456789 and api_key=mysecretvalue"
	redacted := core.RedactSecrets(raw, "mysecretvalue")
	if strings.Contains(redacted, "sk-abc123456789") || strings.Contains(redacted, "mysecretvalue") {
		t.Fatalf("secret leaked in redacted output: %s", redacted)
	}

	h := http.Header{
		"Authorization": []string{"Bearer sk-secret123"},
		"X-Api-Key":     []string{"key-secret"},
		"Content-Type":  []string{"application/json"},
	}
	rh := core.RedactHeaders(h)
	if rh.Get("Authorization") != "[REDACTED]" || rh.Get("X-Api-Key") != "[REDACTED]" || rh.Get("Content-Type") != "application/json" {
		t.Fatalf("unexpected redacted headers: %+v", rh)
	}
}
