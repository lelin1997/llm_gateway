package config_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/config"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
)

func TestExampleTemplatesParseAndCompile(t *testing.T) {
	srvCfg, err := config.LoadServerConfig(filepath.Join("..", "..", "configs", "server.example.yaml"))
	if err != nil {
		t.Fatalf("LoadServerConfig(server.example.yaml): %v", err)
	}
	rt, err := srvCfg.Validate()
	if err != nil {
		t.Fatalf("Validate(server.example.yaml): %v", err)
	}
	if rt.ShutdownTimeout != 30*time.Second || rt.TTFBTimeout != 60*time.Second {
		t.Fatalf("unexpected defaults from server.example.yaml: %+v", rt)
	}
	if srvCfg.Storage.Postgres.LedgerMaxConns != 25 || srvCfg.Storage.Redis.Prefix != "llmgw" {
		t.Fatalf("unexpected storage settings: %+v", srvCfg.Storage)
	}

	rawGW, err := os.ReadFile(filepath.Join("..", "..", "configs", "gateway.example.yaml"))
	if err != nil {
		t.Fatalf("read gateway.example.yaml: %v", err)
	}
	gwCfg, err := config.ParseGatewayConfig(rawGW)
	if err != nil {
		t.Fatalf("ParseGatewayConfig(gateway.example.yaml): %v", err)
	}
	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	deps := kernel.ComponentDeps{Metrics: core.NewInMemoryMetrics(), Audit: core.NewInMemoryAudit()}
	if _, err := kernel.NewSnapshotManager(gwCfg, reg, deps); err != nil {
		t.Fatalf("gateway.example.yaml failed SnapshotManager compile: %v", err)
	}
}

func TestServerConfigEnvOverridesAndValidation(t *testing.T) {
	cfg := config.DefaultServerConfig()
	t.Setenv("GATEWAY_ADDR", "0.0.0.0:9090")
	t.Setenv("GATEWAY_REDIS_URL", "rediss://:s3cr3t@redis.internal:6380/2")
	t.Setenv("GATEWAY_REDIS_DB", "3")
	t.Setenv("GATEWAY_ALLOWED_PRIVATE_CIDRS", "10.10.0.0/16, 192.168.1.0/24")
	t.Setenv("GATEWAY_UPSTREAM_TTFB_TIMEOUT", "90s")
	t.Setenv("GATEWAY_ENV", "production")

	config.ApplyEnvOverrides(&cfg)
	rt, err := cfg.Validate()
	if err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if cfg.Server.Addr != "0.0.0.0:9090" || !cfg.Security.Prod {
		t.Fatalf("env override missing: addr=%s prod=%v", cfg.Server.Addr, cfg.Security.Prod)
	}
	if cfg.Storage.Redis.DB != 3 || rt.TTFBTimeout != 90*time.Second || len(rt.AllowedPrivateCIDRs) != 2 {
		t.Fatalf("unexpected resolved env config: db=%d ttfb=%s cidrs=%v", cfg.Storage.Redis.DB, rt.TTFBTimeout, rt.AllowedPrivateCIDRs)
	}

	// Unpaired TLS cert/key must fail validation
	badTLS := config.DefaultServerConfig()
	badTLS.Server.TLSCertFile = "/etc/llmgw/tls.crt"
	if _, err := badTLS.Validate(); err == nil {
		t.Fatalf("expected error for unpaired tls_cert_file/tls_key_file")
	}

	// Invalid CIDR must fail validation
	badCIDR := config.DefaultServerConfig()
	badCIDR.Transport.AllowedPrivateCIDRs = []string{"not-a-cidr"}
	if _, err := badCIDR.Validate(); err == nil {
		t.Fatalf("expected error for invalid CIDR")
	}

	// Invalid duration must fail validation
	badDur := config.DefaultServerConfig()
	badDur.Transport.TTFBTimeout = "-5s"
	if _, err := badDur.Validate(); err == nil {
		t.Fatalf("expected error for negative duration")
	}
}
