package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// ServerConfig defines process-level infrastructure, storage, transport, security,
// sandbox, and telemetry settings loaded from YAML/JSON and overridden by env/CLI flags.
type ServerConfig struct {
	Server        ServerSection        `yaml:"server" json:"server"`
	Storage       StorageSection       `yaml:"storage" json:"storage"`
	Transport     TransportSection     `yaml:"transport" json:"transport"`
	Security      SecuritySection      `yaml:"security" json:"security"`
	WorkerSandbox WorkerSandboxSection `yaml:"worker_sandbox" json:"worker_sandbox"`
	Telemetry     TelemetrySection     `yaml:"telemetry" json:"telemetry"`
	Sync          SyncSection          `yaml:"sync" json:"sync"`
}

type ServerSection struct {
	Addr                 string `yaml:"addr" json:"addr"`
	Mode                 string `yaml:"mode" json:"mode"`
	ReplicaID            string `yaml:"replica_id" json:"replica_id"`
	GatewayConfig        string `yaml:"gateway_config" json:"gateway_config"`
	MockUpstream         *bool  `yaml:"mock_upstream" json:"mock_upstream"`
	ShutdownTimeout      string `yaml:"shutdown_timeout" json:"shutdown_timeout"`
	TLSCertFile          string `yaml:"tls_cert_file" json:"tls_cert_file"`
	TLSKeyFile           string `yaml:"tls_key_file" json:"tls_key_file"`
	TrustProxy           bool   `yaml:"trust_proxy" json:"trust_proxy"`
	SecureCookie         bool   `yaml:"secure_cookie" json:"secure_cookie"`
	EnableDebugEndpoints bool   `yaml:"enable_debug_endpoints" json:"enable_debug_endpoints"`
}

type StorageSection struct {
	Postgres PostgresSection `yaml:"postgres" json:"postgres"`
	Redis    RedisSection    `yaml:"redis" json:"redis"`
	Local    LocalSection    `yaml:"local" json:"local"`
}

type PostgresSection struct {
	DSN               string `yaml:"dsn" json:"dsn"`
	LedgerMaxConns    int    `yaml:"ledger_max_conns" json:"ledger_max_conns"`
	ReplicaMaxConns   int    `yaml:"replica_max_conns" json:"replica_max_conns"`
	TelemetryMaxConns int    `yaml:"telemetry_max_conns" json:"telemetry_max_conns"`
	RolloutMaxConns   int    `yaml:"rollout_max_conns" json:"rollout_max_conns"`
}

type RedisSection struct {
	URL      string `yaml:"url" json:"url"`
	Addr     string `yaml:"addr" json:"addr"`
	Username string `yaml:"username" json:"username"`
	Password string `yaml:"password" json:"password"`
	DB       int    `yaml:"db" json:"db"`
	Prefix   string `yaml:"prefix" json:"prefix"`
	TLS      bool   `yaml:"tls" json:"tls"`
}

type LocalSection struct {
	LedgerPath string `yaml:"ledger_path" json:"ledger_path"`
	BundlesDir string `yaml:"bundles_dir" json:"bundles_dir"`
}

type TransportSection struct {
	ConnectTimeout      string   `yaml:"connect_timeout" json:"connect_timeout"`
	TTFBTimeout         string   `yaml:"ttfb_timeout" json:"ttfb_timeout"`
	IdleTimeout         string   `yaml:"idle_timeout" json:"idle_timeout"`
	MaxResponseBytes    int64    `yaml:"max_response_bytes" json:"max_response_bytes"`
	AllowedPrivateCIDRs []string `yaml:"allowed_private_cidrs" json:"allowed_private_cidrs"`
}

type SecuritySection struct {
	Prod                 bool   `yaml:"prod" json:"prod"`
	BundleVerifyPubKey   string `yaml:"bundle_verify_pubkey" json:"bundle_verify_pubkey"`
	LoginRateLimitPerMin int    `yaml:"login_rate_limit_per_min" json:"login_rate_limit_per_min"`
	APIRateLimitPerMin   int    `yaml:"api_rate_limit_per_min" json:"api_rate_limit_per_min"`
	MaxSessions          int    `yaml:"max_sessions" json:"max_sessions"`
	SessionTTL           string `yaml:"session_ttl" json:"session_ttl"`
	MaxSelfKeys          int    `yaml:"max_self_keys" json:"max_self_keys"`
}

type WorkerSandboxSection struct {
	Mode                 string `yaml:"mode" json:"mode"`
	BwrapPath            string `yaml:"bwrap_path" json:"bwrap_path"`
	PrlimitPath          string `yaml:"prlimit_path" json:"prlimit_path"`
	MaxOpenFiles         uint64 `yaml:"max_open_files" json:"max_open_files"`
	MaxProcesses         uint64 `yaml:"max_processes" json:"max_processes"`
	MaxFileSizeBytes     uint64 `yaml:"max_file_size_bytes" json:"max_file_size_bytes"`
	MaxAddressSpaceBytes uint64 `yaml:"max_address_space_bytes" json:"max_address_space_bytes"`
}

type TelemetrySection struct {
	BatchSize int    `yaml:"batch_size" json:"batch_size"`
	Retention string `yaml:"retention" json:"retention"`
}

type SyncSection struct {
	ReconcileInterval string `yaml:"reconcile_interval" json:"reconcile_interval"`
	RolloutInterval   string `yaml:"rollout_interval" json:"rollout_interval"`
}

// ResolvedServerRuntime holds validated, typed durations and CIDR prefixes parsed from ServerConfig.
type ResolvedServerRuntime struct {
	ShutdownTimeout     time.Duration
	ConnectTimeout      time.Duration
	TTFBTimeout         time.Duration
	IdleTimeout         time.Duration
	SessionTTL          time.Duration
	TelemetryRetention  time.Duration
	ReconcileInterval   time.Duration
	RolloutInterval     time.Duration
	AllowedPrivateCIDRs []netip.Prefix
}

func boolPtr(v bool) *bool { return &v }

// DefaultServerConfig returns safe defaults preserving local developer ergonomics.
func DefaultServerConfig() ServerConfig {
	return ServerConfig{
		Server: ServerSection{
			Addr:            "127.0.0.1:18080",
			Mode:            "all",
			GatewayConfig:   "configs/m0-local.json",
			MockUpstream:    boolPtr(true),
			ShutdownTimeout: "30s",
		},
		Storage: StorageSection{
			Postgres: PostgresSection{
				LedgerMaxConns:    25,
				ReplicaMaxConns:   16,
				TelemetryMaxConns: 6,
				RolloutMaxConns:   4,
			},
			Redis: RedisSection{
				Prefix: "llmgw",
			},
			Local: LocalSection{
				LedgerPath: "var/attempt-ledger.jsonl",
				BundlesDir: "var/bundles",
			},
		},
		Transport: TransportSection{
			ConnectTimeout:   "5s",
			TTFBTimeout:      "60s",
			IdleTimeout:      "60s",
			MaxResponseBytes: 16 << 20,
		},
		Security: SecuritySection{
			LoginRateLimitPerMin: 10,
			APIRateLimitPerMin:   120,
			MaxSessions:          1024,
			SessionTTL:           "1h",
			MaxSelfKeys:          10,
		},
		WorkerSandbox: WorkerSandboxSection{
			Mode:             "none",
			MaxOpenFiles:     256,
			MaxProcesses:     64,
			MaxFileSizeBytes: 64 << 20,
		},
		Telemetry: TelemetrySection{
			BatchSize: 256,
			Retention: "24h",
		},
		Sync: SyncSection{
			ReconcileInterval: "2s",
			RolloutInterval:   "2s",
		},
	}
}

// LoadServerConfig starts from DefaultServerConfig and overlays values from a YAML or JSON file.
func LoadServerConfig(path string) (ServerConfig, error) {
	cfg := DefaultServerConfig()
	if strings.TrimSpace(path) == "" {
		return cfg, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return ServerConfig{}, fmt.Errorf("read server config %s: %w", path, err)
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return cfg, nil
	}
	if trimmed[0] == '{' {
		if err := json.Unmarshal(trimmed, &cfg); err != nil {
			return ServerConfig{}, fmt.Errorf("parse JSON server config %s: %w", path, err)
		}
	} else {
		if err := yaml.Unmarshal(trimmed, &cfg); err != nil {
			return ServerConfig{}, fmt.Errorf("parse YAML server config %s: %w", path, err)
		}
	}
	if cfg.Server.MockUpstream == nil {
		cfg.Server.MockUpstream = boolPtr(true)
	}
	return cfg, nil
}

// ApplyEnvOverrides applies recognized environment variables on top of cfg.
func ApplyEnvOverrides(cfg *ServerConfig) {
	if v := strings.TrimSpace(os.Getenv("GATEWAY_CONFIG")); v != "" {
		cfg.Server.GatewayConfig = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_ADDR")); v != "" {
		cfg.Server.Addr = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_MODE")); v != "" {
		cfg.Server.Mode = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_REPLICA_ID")); v != "" {
		cfg.Server.ReplicaID = v
	} else if v := strings.TrimSpace(os.Getenv("POD_NAME")); v != "" {
		cfg.Server.ReplicaID = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_ENV")); strings.EqualFold(v, "production") {
		cfg.Security.Prod = true
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_SHUTDOWN_TIMEOUT")); v != "" {
		cfg.Server.ShutdownTimeout = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_TLS_CERT_FILE")); v != "" {
		cfg.Server.TLSCertFile = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_TLS_KEY_FILE")); v != "" {
		cfg.Server.TLSKeyFile = v
	}
	if v, ok := parseEnvBool("GATEWAY_TRUST_PROXY"); ok {
		cfg.Server.TrustProxy = v
	}
	if v, ok := parseEnvBool("GATEWAY_SECURE_COOKIE"); ok {
		cfg.Server.SecureCookie = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_PG_DSN")); v != "" {
		cfg.Storage.Postgres.DSN = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_REDIS_URL")); v != "" {
		cfg.Storage.Redis.URL = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_REDIS_ADDR")); v != "" {
		cfg.Storage.Redis.Addr = v
	}
	if v := os.Getenv("GATEWAY_REDIS_USERNAME"); v != "" {
		cfg.Storage.Redis.Username = v
	}
	if v := os.Getenv("GATEWAY_REDIS_PASSWORD"); v != "" {
		cfg.Storage.Redis.Password = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_REDIS_DB")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			cfg.Storage.Redis.DB = n
		}
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_REDIS_PREFIX")); v != "" {
		cfg.Storage.Redis.Prefix = v
	}
	if v, ok := parseEnvBool("GATEWAY_REDIS_TLS"); ok {
		cfg.Storage.Redis.TLS = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_LEDGER_PATH")); v != "" {
		cfg.Storage.Local.LedgerPath = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_BUNDLES_DIR")); v != "" {
		cfg.Storage.Local.BundlesDir = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_UPSTREAM_CONNECT_TIMEOUT")); v != "" {
		cfg.Transport.ConnectTimeout = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_UPSTREAM_TTFB_TIMEOUT")); v != "" {
		cfg.Transport.TTFBTimeout = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_UPSTREAM_IDLE_TIMEOUT")); v != "" {
		cfg.Transport.IdleTimeout = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_ALLOWED_PRIVATE_CIDRS")); v != "" {
		cfg.Transport.AllowedPrivateCIDRs = SplitCSV(v)
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_WORKER_SANDBOX")); v != "" {
		cfg.WorkerSandbox.Mode = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_BUNDLE_VERIFY_PUBKEY")); v != "" {
		cfg.Security.BundleVerifyPubKey = v
	}
	if v := strings.TrimSpace(os.Getenv("GATEWAY_TELEMETRY_RETENTION")); v != "" {
		cfg.Telemetry.Retention = v
	}
}

// Validate parses duration strings, CIDR prefixes, and TLS pairing, returning typed runtime parameters.
func (c *ServerConfig) Validate() (ResolvedServerRuntime, error) {
	var rt ResolvedServerRuntime
	var err error
	if c.Server.TLSCertFile != "" || c.Server.TLSKeyFile != "" {
		if c.Server.TLSCertFile == "" || c.Server.TLSKeyFile == "" {
			return rt, fmt.Errorf("tls_cert_file and tls_key_file must both be set")
		}
	}
	if rt.ShutdownTimeout, err = parsePositiveDuration("shutdown_timeout", c.Server.ShutdownTimeout, 30*time.Second); err != nil {
		return rt, err
	}
	if rt.ConnectTimeout, err = parsePositiveDuration("transport.connect_timeout", c.Transport.ConnectTimeout, 5*time.Second); err != nil {
		return rt, err
	}
	if rt.TTFBTimeout, err = parsePositiveDuration("transport.ttfb_timeout", c.Transport.TTFBTimeout, 60*time.Second); err != nil {
		return rt, err
	}
	if rt.IdleTimeout, err = parsePositiveDuration("transport.idle_timeout", c.Transport.IdleTimeout, 60*time.Second); err != nil {
		return rt, err
	}
	if rt.SessionTTL, err = parsePositiveDuration("security.session_ttl", c.Security.SessionTTL, time.Hour); err != nil {
		return rt, err
	}
	if rt.TelemetryRetention, err = parsePositiveDuration("telemetry.retention", c.Telemetry.Retention, 24*time.Hour); err != nil {
		return rt, err
	}
	if rt.ReconcileInterval, err = parsePositiveDuration("sync.reconcile_interval", c.Sync.ReconcileInterval, 2*time.Second); err != nil {
		return rt, err
	}
	if rt.RolloutInterval, err = parsePositiveDuration("sync.rollout_interval", c.Sync.RolloutInterval, 2*time.Second); err != nil {
		return rt, err
	}
	for _, raw := range c.Transport.AllowedPrivateCIDRs {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		prefix, perr := netip.ParsePrefix(raw)
		if perr != nil {
			return rt, fmt.Errorf("invalid transport.allowed_private_cidrs entry %q: %w", raw, perr)
		}
		rt.AllowedPrivateCIDRs = append(rt.AllowedPrivateCIDRs, prefix)
	}
	return rt, nil
}

func parsePositiveDuration(name, raw string, def time.Duration) (time.Duration, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return def, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("invalid positive duration for %s: %q", name, raw)
	}
	return d, nil
}

func parseEnvBool(key string) (bool, bool) {
	raw, ok := os.LookupEnv(key)
	if !ok {
		return false, false
	}
	b, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return false, false
	}
	return b, true
}

// SplitCSV splits a comma-separated string into trimmed non-empty items.
func SplitCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}
