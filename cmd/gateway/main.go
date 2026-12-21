package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/lelin1997/llm_gateway/internal/admin"
	"github.com/lelin1997/llm_gateway/internal/bundle"
	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/config"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/crypto"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/metering"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/quota"
	"github.com/lelin1997/llm_gateway/internal/replica"
	"github.com/lelin1997/llm_gateway/internal/resources"
	"github.com/lelin1997/llm_gateway/internal/rollout"
	"github.com/lelin1997/llm_gateway/internal/telemetry"
	"github.com/lelin1997/llm_gateway/internal/transport"
	"github.com/lelin1997/llm_gateway/internal/web"
	"github.com/lelin1997/llm_gateway/internal/worker"
)

func main() {
	serverCfgPath := flag.String("server-config", os.Getenv("GATEWAY_SERVER_CONFIG"), "Optional YAML/JSON server infrastructure config (precedence: CLI flag > env > server-config > default)")
	cfgPath := flag.String("config", "configs/m0-local.json", "Path to gateway JSON or YAML config")
	listenAddr := flag.String("addr", "127.0.0.1:18080", "Listen address (use 127.0.0.1 for local runs)")
	mode := flag.String("mode", "all", "Server mode: all | data | control")
	ledgerPath := flag.String("ledger", "var/attempt-ledger.jsonl", "Path to durable attempt metering ledger (when -pg-dsn empty)")
	pgDSN := flag.String("pg-dsn", "", "Optional PostgreSQL DSN for durable ledger/telemetry/replica/rollout")
	redisURL := flag.String("redis-url", "", "Optional Redis URL (redis:// or rediss://) with auth/DB/TLS support")
	redisAddr := flag.String("redis-addr", "", "Optional Redis address (host:port or redis:// URL)")
	enableMock := flag.Bool("mock-upstream", true, "Run built-in local mock upstream server on 127.0.0.1")
	bundlesDir := flag.String("bundles-dir", "var/bundles", "Directory for component ZIP packages and extracted Worker binaries")
	replicaID := flag.String("replica-id", "", "Unique replica identifier for multi-replica convergence")
	prodMode := flag.Bool("prod", false, "Enable strict production security mode (requires GATEWAY_MASTER_KEY)")
	enableDebugEndpoints := flag.Bool("enable-debug-endpoints", false, "Expose /_debug/chains and /_debug/reload on loopback addresses only")
	trustProxy := flag.Bool("trust-proxy", false, "Trust X-Forwarded-Proto and X-Forwarded-For headers from a reverse proxy")
	secureCookie := flag.Bool("secure-cookie", false, "Enforce Secure and __Host- cookie prefix on Web console sessions")
	tlsCert := flag.String("tls-cert", "", "Optional TLS certificate PEM file for native HTTPS listener")
	tlsKey := flag.String("tls-key", "", "Optional TLS private key PEM file for native HTTPS listener")
	shutdownTimeoutFlag := flag.String("shutdown-timeout", "", "Graceful shutdown timeout (e.g. 30s)")
	upstreamTTFBFlag := flag.String("upstream-ttfb-timeout", "", "Upstream time-to-first-byte timeout (e.g. 60s)")
	allowedPrivateCIDRsFlag := flag.String("allowed-private-cidrs", "", "Comma-separated CIDR allowlist restricting allow_private targets")
	workerSandbox := flag.String("worker-sandbox", "none", "Worker OS sandbox mode: none | auto | bwrap (Linux)")
	bundlePubKey := flag.String("bundle-verify-pubkey", "", "Ed25519 public key(s) (hex/base64 or @file, comma-separated) to enforce signed ZIP component uploads")
	flag.Parse()

	// Precedence: default < server-config file < environment variables < explicitly passed CLI flags.
	srvCfg, err := config.LoadServerConfig(*serverCfgPath)
	if err != nil {
		log.Fatalf("load server config: %v", err)
	}
	config.ApplyEnvOverrides(&srvCfg)
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "config":
			srvCfg.Server.GatewayConfig = *cfgPath
		case "addr":
			srvCfg.Server.Addr = *listenAddr
		case "mode":
			srvCfg.Server.Mode = *mode
		case "ledger":
			srvCfg.Storage.Local.LedgerPath = *ledgerPath
		case "pg-dsn":
			srvCfg.Storage.Postgres.DSN = *pgDSN
		case "redis-url":
			srvCfg.Storage.Redis.URL = *redisURL
		case "redis-addr":
			srvCfg.Storage.Redis.Addr = *redisAddr
		case "mock-upstream":
			v := *enableMock
			srvCfg.Server.MockUpstream = &v
		case "bundles-dir":
			srvCfg.Storage.Local.BundlesDir = *bundlesDir
		case "replica-id":
			srvCfg.Server.ReplicaID = *replicaID
		case "prod":
			srvCfg.Security.Prod = *prodMode
		case "enable-debug-endpoints":
			srvCfg.Server.EnableDebugEndpoints = *enableDebugEndpoints
		case "trust-proxy":
			srvCfg.Server.TrustProxy = *trustProxy
		case "secure-cookie":
			srvCfg.Server.SecureCookie = *secureCookie
		case "tls-cert":
			srvCfg.Server.TLSCertFile = *tlsCert
		case "tls-key":
			srvCfg.Server.TLSKeyFile = *tlsKey
		case "shutdown-timeout":
			srvCfg.Server.ShutdownTimeout = *shutdownTimeoutFlag
		case "upstream-ttfb-timeout":
			srvCfg.Transport.TTFBTimeout = *upstreamTTFBFlag
		case "allowed-private-cidrs":
			srvCfg.Transport.AllowedPrivateCIDRs = config.SplitCSV(*allowedPrivateCIDRsFlag)
		case "worker-sandbox":
			srvCfg.WorkerSandbox.Mode = *workerSandbox
		case "bundle-verify-pubkey":
			srvCfg.Security.BundleVerifyPubKey = *bundlePubKey
		}
	})

	rt, err := srvCfg.Validate()
	if err != nil {
		log.Fatalf("invalid server configuration: %v", err)
	}
	if strings.TrimSpace(srvCfg.Server.ReplicaID) == "" {
		host, _ := os.Hostname()
		if host == "" {
			host = "node"
		}
		srvCfg.Server.ReplicaID = host + "-1"
	}
	useMock := srvCfg.Server.MockUpstream == nil || *srvCfg.Server.MockUpstream

	var mockURL string
	if useMock {
		mockSrv, _ := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
			var req map[string]any
			_ = json.Unmarshal(body, &req)
			stream, _ := req["stream"].(bool)
			model, _ := req["model"].(string)
			if model == "" {
				model = "gpt-mock"
			}
			if stream {
				provider.WriteMockSSEResponse(w, model, []string{"Hello ", "from ", "LLM Gateway!"}, &core.Usage{
					PromptTokens: 12, CompletionTokens: 6, TotalTokens: 18, CachedTokens: 4,
				}, 0)
				return
			}
			provider.WriteMockJSONResponse(w, model, "Hello from LLM Gateway M0!", core.Usage{
				PromptTokens: 12, CompletionTokens: 6, TotalTokens: 18, CachedTokens: 4,
			})
		})
		defer mockSrv.Close()
		mockURL = mockSrv.URL + "/v1/chat/completions"
		log.Printf("mock upstream listening on %s", mockURL)
	}

	reg := kernel.NewRegistry()
	if err := components.RegisterAll(reg); err != nil {
		log.Fatalf("register components: %v", err)
	}

	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	creds, err := crypto.NewEncryptedCredentialStoreFromEnvStrict(srvCfg.Security.Prod)
	if err != nil {
		log.Fatalf("init encrypted credential store: %v", err)
	}
	if useMock {
		_ = creds.SetForTenant("tenant-demo", "mock-upstream-key", "sk-mock-upstream-secret-value")
	}

	tr := transport.NewSafeTransport(creds, transport.Config{
		ConnectTimeout:      rt.ConnectTimeout,
		TTFBTimeout:         rt.TTFBTimeout,
		IdleTimeout:         rt.IdleTimeout,
		MaxResponseBytes:    srvCfg.Transport.MaxResponseBytes,
		AllowedPrivateCIDRs: rt.AllowedPrivateCIDRs,
	})

	pgDSNVal := strings.TrimSpace(srvCfg.Storage.Postgres.DSN)
	var ledger core.AttemptLedger
	if pgDSNVal != "" {
		pgL, err := metering.NewPGLedger(context.Background(), pgDSNVal)
		if err != nil {
			log.Fatalf("connect postgres ledger: %v", err)
		}
		pgL.SetPoolLimits(srvCfg.Storage.Postgres.LedgerMaxConns, maxInt(1, srvCfg.Storage.Postgres.LedgerMaxConns/5))
		defer pgL.Close()
		if err := pgL.EnsureSchema(context.Background()); err != nil {
			log.Fatalf("ensure pg schema: %v", err)
		}
		ledger = pgL
		log.Printf("using PostgreSQL durable attempt ledger (max_conns=%d)", srvCfg.Storage.Postgres.LedgerMaxConns)
	} else {
		fl, err := metering.NewFileLedger(srvCfg.Storage.Local.LedgerPath)
		if err != nil {
			log.Fatalf("open durable ledger %s: %v", srvCfg.Storage.Local.LedgerPath, err)
		}
		ledger = fl
	}
	recovered, err := ledger.RecoverOnStartup(context.Background())
	if err != nil {
		log.Fatalf("recover ledger: %v", err)
	}
	if recovered > 0 {
		log.Printf("recovered %d pre-crash pending attempts into pending_reconcile", recovered)
	}

	var quotaSvc core.QuotaService
	if strings.TrimSpace(srvCfg.Storage.Redis.URL) != "" || strings.TrimSpace(srvCfg.Storage.Redis.Addr) != "" {
		rCfg := quota.RedisConfig{
			URL:      srvCfg.Storage.Redis.URL,
			Addr:     srvCfg.Storage.Redis.Addr,
			Username: srvCfg.Storage.Redis.Username,
			Password: srvCfg.Storage.Redis.Password,
			DB:       srvCfg.Storage.Redis.DB,
			Prefix:   srvCfg.Storage.Redis.Prefix,
			TLS:      srvCfg.Storage.Redis.TLS,
		}
		rq, err := quota.NewRedisQuotaEngineWithConfig(rCfg)
		if err != nil {
			log.Fatalf("connect redis quota engine: %v", err)
		}
		defer rq.Close()
		quotaSvc = rq
		log.Printf("using Redis distributed quota engine (prefix=%s db=%d tls=%v)", rCfg.Prefix, rCfg.DB, rCfg.TLS || strings.HasPrefix(strings.TrimSpace(rCfg.URL), "rediss://"))
	}

	loadConfig := func() (kernel.GatewayConfig, error) {
		raw, err := os.ReadFile(srvCfg.Server.GatewayConfig)
		if err != nil {
			return kernel.GatewayConfig{}, err
		}
		if mockURL != "" {
			raw = []byte(strings.ReplaceAll(string(raw), "MOCK_UPSTREAM", mockURL))
		}
		return config.ParseGatewayConfig(raw)
	}

	cfg, err := loadConfig()
	if err != nil {
		log.Fatalf("load config %s: %v", srvCfg.Server.GatewayConfig, err)
	}

	deps := kernel.ComponentDeps{
		Metrics:   metrics,
		Audit:     audit,
		Quota:     quotaSvc,
		AuxClient: tr,
	}

	resReg := resources.NewRegistry()
	if useMock {
		_ = resReg.Upsert(resources.ApprovedResource{
			ID:            "mock-detector-local",
			Type:          "detector",
			Name:          "Local Mock Safety Detector",
			TenantID:      "tenant-demo",
			Protocol:      "custom_http",
			EndpointURL:   "http://127.0.0.1:18080/api/v1/health",
			CredentialRef: "mock-upstream-key",
			AllowPrivate:  true,
			Approved:      true,
			Enabled:       true,
		})
	}

	var telStore telemetry.Store
	if pgDSNVal != "" {
		pgTel, err := telemetry.NewPGStore(context.Background(), pgDSNVal)
		if err != nil {
			log.Fatalf("init telemetry pg store: %v", err)
		}
		pgTel.SetPoolLimits(srvCfg.Storage.Postgres.TelemetryMaxConns, maxInt(1, srvCfg.Storage.Postgres.TelemetryMaxConns/3))
		defer pgTel.Close()
		telStore = pgTel
		log.Printf("using PostgreSQL telemetry & scoped state store (max_conns=%d)", srvCfg.Storage.Postgres.TelemetryMaxConns)
	} else {
		telStore = telemetry.NewMemoryStore()
	}
	telIngester := telemetry.NewIngester(telStore, srvCfg.Telemetry.BatchSize, rt.TelemetryRetention)
	defer func() {
		dctx, dcancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = telIngester.Close(dctx)
		dcancel()
	}()

	sup, err := worker.NewSupervisor(filepath.Join(srvCfg.Storage.Local.BundlesDir, "sockets"), worker.ServiceDeps{
		Metrics:        metrics,
		Audit:          audit,
		AuxClient:      tr,
		Resources:      resReg,
		Telemetry:      telIngester,
		TelemetryStore: telStore,
		ReplicaID:      srvCfg.Server.ReplicaID,
	})
	if err != nil {
		log.Fatalf("init worker supervisor: %v", err)
	}
	sbMode, err := worker.ParseSandboxMode(srvCfg.WorkerSandbox.Mode)
	if err != nil {
		log.Fatalf("invalid worker_sandbox.mode %q: %v", srvCfg.WorkerSandbox.Mode, err)
	}
	if err := sup.SetSandboxConfig(worker.SandboxConfig{
		Mode:                 sbMode,
		BwrapPath:            srvCfg.WorkerSandbox.BwrapPath,
		PrlimitPath:          srvCfg.WorkerSandbox.PrlimitPath,
		MaxOpenFiles:         srvCfg.WorkerSandbox.MaxOpenFiles,
		MaxProcesses:         srvCfg.WorkerSandbox.MaxProcesses,
		MaxFileSizeBytes:     srvCfg.WorkerSandbox.MaxFileSizeBytes,
		MaxAddressSpaceBytes: srvCfg.WorkerSandbox.MaxAddressSpaceBytes,
	}); err != nil {
		log.Fatalf("configure worker sandbox: %v", err)
	}
	defer sup.Shutdown()

	bundleStore, err := bundle.NewStore(srvCfg.Storage.Local.BundlesDir, reg, sup)
	if err != nil {
		log.Fatalf("init bundle store: %v", err)
	}
	if strings.TrimSpace(srvCfg.Security.BundleVerifyPubKey) != "" {
		pubKeys, err := bundle.ParseEd25519PublicKeys(srvCfg.Security.BundleVerifyPubKey)
		if err != nil {
			log.Fatalf("parse bundle_verify_pubkey: %v", err)
		}
		bundleStore.SetTrustedPublicKeys(pubKeys)
		log.Printf("component bundle Ed25519 signature verification enabled (%d trusted public key(s))", len(pubKeys))
	}
	bundleStore.SetTelemetryStore(telStore)
	if err := bundleStore.RestoreOnStartup(context.Background()); err != nil {
		log.Printf("WARNING: restore installed component packages: %v", err)
	}

	var repStore replica.StateStore
	if pgDSNVal != "" {
		ps, err := replica.NewPGStateStore(context.Background(), pgDSNVal)
		if err != nil {
			log.Fatalf("init pg replica store: %v", err)
		}
		ps.SetPoolLimits(srvCfg.Storage.Postgres.ReplicaMaxConns, maxInt(1, srvCfg.Storage.Postgres.ReplicaMaxConns/4))
		defer ps.Close()
		repStore = ps
	} else {
		repStore = replica.NewMemoryStateStore()
	}
	bundleStore.SetArtifactSyncHook(func(ctx context.Context, rec bundle.PackageRecord, rawZip []byte) error {
		var defJSON string
		if len(rec.DefaultConfig) > 0 {
			if b, err := json.Marshal(rec.DefaultConfig); err == nil {
				defJSON = string(b)
			}
		}
		return repStore.PutArtifact(ctx, replica.ArtifactBlob{
			PackageID:         rec.ID,
			Version:           rec.Version,
			PackageDigest:     rec.PackageDigest,
			Status:            string(rec.Status),
			ZipBytes:          rawZip,
			DefaultConfigJSON: defJSON,
			ApprovedBy:        rec.ApprovedBy,
		})
	})

	mgr, err := kernel.NewSnapshotManager(cfg, reg, deps)
	if err != nil {
		log.Fatalf("compile initial snapshot: %v", err)
	}

	providers := map[string]provider.Provider{
		"mock-openai": provider.NewMockProvider("mock-openai", nil),
		"openai":      provider.NewOpenAIProvider("openai", nil),
		"anthropic":   provider.NewAnthropicProvider("anthropic", nil),
	}
	engine := kernel.NewEngine(mgr, providers, tr, metrics, audit)
	engine.SetLedger(ledger, true)
	engine.SetTraceStore(telStore)

	reloadFn := func() error {
		newCfg, err := loadConfig()
		if err != nil {
			return err
		}
		return mgr.Reload(context.Background(), newCfg, 5*time.Second)
	}

	dataHandler := kernel.NewHTTPHandler(engine, reloadFn)
	rec := replica.NewReconciler(srvCfg.Server.ReplicaID, repStore, bundleStore, reg, sup, mgr)
	if cfgBytes, merr := json.Marshal(cfg); merr == nil {
		_, _ = repStore.PublishDesiredRevision(context.Background(), cfg.Version, string(cfgBytes), "bootstrap")
	}
	_ = rec.ReconcileOnce(context.Background())
	repCtx, repCancel := context.WithCancel(context.Background())
	defer repCancel()
	rec.Start(repCtx, rt.ReconcileInterval)

	controlHandler := admin.NewHandler(mgr, reg, deps, metrics, audit, ledger, cfg)
	controlHandler.SetMode(srvCfg.Server.Mode)
	controlHandler.SetCredentialStore(creds)
	controlHandler.SetV12Services(engine, bundleStore, sup, resReg, repStore, rec, srvCfg.Server.ReplicaID)
	controlHandler.SetObservability(telStore, telIngester)
	controlHandler.SetLimits(
		srvCfg.Security.LoginRateLimitPerMin,
		srvCfg.Security.APIRateLimitPerMin,
		srvCfg.Security.MaxSessions,
		rt.SessionTTL,
		srvCfg.Security.MaxSelfKeys,
	)

	var roStore rollout.Store
	if pgDSNVal != "" {
		pgR, err := rollout.NewPGStore(context.Background(), pgDSNVal)
		if err != nil {
			log.Fatalf("init rollout pg store: %v", err)
		}
		pgR.SetPoolLimits(srvCfg.Storage.Postgres.RolloutMaxConns, maxInt(1, srvCfg.Storage.Postgres.RolloutMaxConns/2))
		defer pgR.Close()
		roStore = pgR
	} else {
		roStore = rollout.NewMemoryStore()
	}
	rolloutCtrl := rollout.NewController(roStore, telStore, func(pctx context.Context, pid, iid string, patch map[string]any, actor, reason string) (string, error) {
		return controlHandler.PatchComponentConfig(pctx, pid, iid, "", patch, actor, reason)
	}, srvCfg.Server.ReplicaID, rt.RolloutInterval)
	controlHandler.SetRolloutController(rolloutCtrl)
	controlHandler.SetSecurityOptions(srvCfg.Server.TrustProxy, srvCfg.Server.SecureCookie || srvCfg.Security.Prod)
	rolloutCtrl.Start(repCtx)
	defer rolloutCtrl.Stop()

	if srvCfg.Server.EnableDebugEndpoints {
		if isLoopbackListenAddr(srvCfg.Server.Addr) {
			dataHandler.SetDebugEndpointsEnabled(true)
			log.Printf("WARNING: /_debug/chains and /_debug/reload enabled on loopback address %s", srvCfg.Server.Addr)
		} else {
			log.Printf("SECURITY WARNING: ignoring enable_debug_endpoints on non-loopback address %s", srvCfg.Server.Addr)
		}
	}

	webHandler := web.Handler()

	mux := http.NewServeMux()
	switch srvCfg.Server.Mode {
	case "data":
		mux.Handle("/", dataHandler)
	case "control":
		mux.Handle("/api/v1/", controlHandler)
		mux.Handle("/readyz", controlHandler)
		mux.Handle("/metrics", controlHandler)
		mux.Handle("/ui/", webHandler)
		mux.Handle("/healthz", dataHandler)
		mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/" {
				http.Redirect(w, r, "/ui/", http.StatusFound)
				return
			}
			http.NotFound(w, r)
		})
	default: // "all"
		mux.Handle("/api/v1/", controlHandler)
		mux.Handle("/readyz", controlHandler)
		mux.Handle("/metrics", controlHandler)
		mux.Handle("/ui/", webHandler)
		mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/" {
				http.Redirect(w, r, "/ui/", http.StatusFound)
				return
			}
			dataHandler.ServeHTTP(w, r)
		})
	}

	srv := &http.Server{
		Addr:              srvCfg.Server.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    64 << 10,
	}

	sighup := make(chan os.Signal, 1)
	signal.Notify(sighup, syscall.SIGHUP)
	go func() {
		for range sighup {
			if err := reloadFn(); err != nil {
				log.Printf("SIGHUP reload failed (kept old snapshot): %v", err)
			} else {
				log.Printf("SIGHUP reloaded snapshot version=%s", mgr.Current().Version)
			}
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		if srvCfg.Server.TLSCertFile != "" {
			log.Printf("llm-gateway (%s) listening on https://%s (snapshot=%s)", srvCfg.Server.Mode, srvCfg.Server.Addr, mgr.Current().Version)
			if err := srv.ListenAndServeTLS(srvCfg.Server.TLSCertFile, srvCfg.Server.TLSKeyFile); err != nil && err != http.ErrServerClosed {
				log.Fatalf("listen TLS error: %v", err)
			}
			return
		}
		log.Printf("llm-gateway (%s) listening on http://%s (snapshot=%s)", srvCfg.Server.Mode, srvCfg.Server.Addr, mgr.Current().Version)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen error: %v", err)
		}
	}()

	<-stop
	log.Printf("shutting down gracefully (timeout=%s)...", rt.ShutdownTimeout)
	ctx, cancel := context.WithTimeout(context.Background(), rt.ShutdownTimeout)
	defer cancel()
	_ = srv.Shutdown(ctx)
	_ = engine.Close(ctx)
}

func isLoopbackListenAddr(addr string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		host = strings.TrimSpace(addr)
	}
	host = strings.Trim(host, "[]")
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
