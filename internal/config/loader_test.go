package config_test

import (
	"testing"

	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/config"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
)

func TestParseGatewayConfigYAMLAndJSON(t *testing.T) {
	yamlCfg := []byte(`
version: yaml-v1
policy_version: v1
mandatory_components:
  - mandatory_guard
tenants:
  - id: t1
    default_pipeline_id: p1
    allowed_pipelines: ["p1"]
    allowed_models: ["claude-3-5-sonnet"]
    allowed_channels: ["ant-primary"]
api_keys:
  - id: k1
    tenant_id: t1
    subject_id: u1
    role: caller
    key_sha256: "abc"
pipelines:
  - id: p1
    components:
      - id: guard-1
        type: mandatory_guard
      - id: router-1
        type: router_catalog
        config:
          strategy: priority
          routes:
            claude-3-5-sonnet:
              - model: claude-3-5-sonnet
                channel: ant-primary
                provider: anthropic
                endpoint_url: http://127.0.0.1:9999/v1/messages
                credential_ref: ref-1
                allow_private: true
`)

	cfg, err := config.ParseGatewayConfig(yamlCfg)
	if err != nil {
		t.Fatalf("ParseGatewayConfig YAML: %v", err)
	}
	if cfg.Version != "yaml-v1" || len(cfg.Pipelines) != 1 || cfg.Pipelines[0].ID != "p1" {
		t.Fatalf("unexpected parsed YAML config: %+v", cfg)
	}

	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	snap, err := kernel.CompileSnapshot(cfg, reg, kernel.ComponentDeps{
		Metrics: core.NewInMemoryMetrics(),
		Audit:   core.NewInMemoryAudit(),
	})
	if err != nil {
		t.Fatalf("CompileSnapshot from YAML: %v", err)
	}
	if snap.Version != "yaml-v1" {
		t.Fatalf("expected snapshot version yaml-v1, got %s", snap.Version)
	}
}
