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
	cfgPath := flag.String("config", "configs/m0-local.json", "Path to gateway JSON or YAML config")
	listenAddr := flag.String("addr", "127.0.0.1:18080", "Listen address (use 127.0.0.1 for local runs)")
	mode := flag.String("mode", "all", "Server mode: all | data | control")
	ledgerPath := flag.String("ledger", "var/attempt-ledger.jsonl", "Path to durable attempt metering ledger (when -pg-dsn empty)")
	pgDSN := flag.String("pg-dsn", os.Getenv("GATEWAY_PG_DSN"), "Optional PostgreSQL DSN for durable attempt ledger")
	redisAddr := flag.String("redis-addr", os.Getenv("GATEWAY_REDIS_ADDR"), "Optional Redis address for distributed quota engine")
	enableMock := flag.Bool("mock-upstream", true, "Run built-in local mock upstream server on 127.0.0.1")
	bundlesDir := flag.String("bundles-dir", "var/bundles", "Directory for component ZIP packages and extracted Worker binaries")
	replicaID := flag.String("replica-id", os.Getenv("POD_NAME"), "Unique replica identifier for multi-replica convergence")
	prodMode := flag.Bool("prod", strings.EqualFold(os.Getenv("GATEWAY_ENV"), "production"), "Enable strict production security mode (requires GATEWAY_MASTER_KEY)")
	enableDebugEndpoints := flag.Bool("enable-debug-endpoints", false, "Expose /_debug/chains and /_debug/reload on loopback addresses only")
	trustProxy := flag.Bool("trust-proxy", false, "Trust X-Forwarded-Proto and X-Forwarded-For headers from a reverse proxy")
	secureCookie := flag.Bool("secure-cookie", false, "Enforce Secure and __Host- cookie prefix on Web console sessions")
	workerSandbox := flag.String("worker-sandbox", envOrDefault("GATEWAY_WORKER_SANDBOX", "none"), "Worker OS sandbox mode: none | auto | bwrap (Linux)")
	bundlePubKey := flag.String("bundle-verify-pubkey", os.Getenv("GATEWAY_BUNDLE_VERIFY_PUBKEY"), "Ed25519 public key(s) (hex/base64 or @file, comma-separated) to enforce signed ZIP component uploads")
	flag.Parse()
	if strings.TrimSpace(*replicaID) == "" {
		host, _ := os.Hostname()
		if host == "" {
			host = "node"
		}
		*replicaID = host + "-1"
	}

	var mockURL string
	if *enableMock {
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
	creds, err := crypto.NewEncryptedCredentialStoreFromEnvStrict(*prodMode)
	if err != nil {
		log.Fatalf("init encrypted credential store: %v", err)
	}
	if *enableMock {
		_ = creds.SetForTenant("tenant-demo", "mock-upstream-key", "sk-mock-upstream-secret-value")
	}

	tr := transport.NewSafeTransport(creds, transport.Config{
		ConnectTimeout: 3 * time.Second,
		TTFBTimeout:    15 * time.Second,
		IdleTimeout:    30 * time.Second,
	})

	var ledger core.AttemptLedger
	if *pgDSN != "" {
		pgL, err := metering.NewPGLedger(context.Background(), *pgDSN)
		if err != nil {
			log.Fatalf("connect postgres ledger: %v", err)
		}
		defer pgL.Close()
		if err := pgL.EnsureSchema(context.Background()); err != nil {
			log.Fatalf("ensure pg schema: %v", err)
		}
		ledger = pgL
		log.Printf("using PostgreSQL durable attempt ledger")
	} else {
		fl, err := metering.NewFileLedger(*ledgerPath)
		if err != nil {
			log.Fatalf("open durable ledger %s: %v", *ledgerPath, err)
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
	if *redisAddr != "" {
		rq, err := quota.NewRedisQuotaEngine(*redisAddr, "llmgw")
		if err != nil {
			log.Fatalf("connect redis quota engine: %v", err)
		}
		defer rq.Close()
		quotaSvc = rq
		log.Printf("using Redis distributed quota engine at %s", *redisAddr)
	}

	loadConfig := func() (kernel.GatewayConfig, error) {
		raw, err := os.ReadFile(*cfgPath)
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
		log.Fatalf("load config %s: %v", *cfgPath, err)
	}

	deps := kernel.ComponentDeps{
		Metrics:   metrics,
		Audit:     audit,
		Quota:     quotaSvc,
		AuxClient: tr,
	}

	resReg := resources.NewRegistry()
	if *enableMock {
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
	if *pgDSN != "" {
		pgTel, err := telemetry.NewPGStore(context.Background(), *pgDSN)
		if err != nil {
			log.Fatalf("init telemetry pg store: %v", err)
		}
		defer pgTel.Close()
		telStore = pgTel
		log.Printf("using PostgreSQL telemetry & scoped state store")
	} else {
		telStore = telemetry.NewMemoryStore()
	}
	telIngester := telemetry.NewIngester(telStore, 256, 24*time.Hour)
	defer func() {
		dctx, dcancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = telIngester.Close(dctx)
		dcancel()
	}()

	sup, err := worker.NewSupervisor(filepath.Join(*bundlesDir, "sockets"), worker.ServiceDeps{
		Metrics:        metrics,
		Audit:          audit,
		AuxClient:      tr,
		Resources:      resReg,
		Telemetry:      telIngester,
		TelemetryStore: telStore,
		ReplicaID:      *replicaID,
	})
	if err != nil {
		log.Fatalf("init worker supervisor: %v", err)
	}
	sbMode, err := worker.ParseSandboxMode(*workerSandbox)
	if err != nil {
		log.Fatalf("invalid -worker-sandbox %q: %v", *workerSandbox, err)
	}
	if err := sup.SetSandboxConfig(worker.SandboxConfig{Mode: sbMode}); err != nil {
		log.Fatalf("configure worker sandbox: %v", err)
	}
	defer sup.Shutdown()

	bundleStore, err := bundle.NewStore(*bundlesDir, reg, sup)
	if err != nil {
		log.Fatalf("init bundle store: %v", err)
	}
	if strings.TrimSpace(*bundlePubKey) != "" {
		pubKeys, err := bundle.ParseEd25519PublicKeys(*bundlePubKey)
		if err != nil {
			log.Fatalf("parse -bundle-verify-pubkey: %v", err)
		}
		bundleStore.SetTrustedPublicKeys(pubKeys)
		log.Printf("component bundle Ed25519 signature verification enabled (%d trusted public key(s))", len(pubKeys))
	}
	bundleStore.SetTelemetryStore(telStore)
	if err := bundleStore.RestoreOnStartup(context.Background()); err != nil {
		log.Printf("WARNING: restore installed component packages: %v", err)
	}

	var repStore replica.StateStore
	if *pgDSN != "" {
		ps, err := replica.NewPGStateStore(context.Background(), *pgDSN)
		if err != nil {
			log.Fatalf("init pg replica store: %v", err)
		}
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
	rec := replica.NewReconciler(*replicaID, repStore, bundleStore, reg, sup, mgr)
	if cfgBytes, merr := json.Marshal(cfg); merr == nil {
		_, _ = repStore.PublishDesiredRevision(context.Background(), cfg.Version, string(cfgBytes), "bootstrap")
	}
	_ = rec.ReconcileOnce(context.Background())
	repCtx, repCancel := context.WithCancel(context.Background())
	defer repCancel()
	rec.Start(repCtx, 2*time.Second)

	controlHandler := admin.NewHandler(mgr, reg, deps, metrics, audit, ledger, cfg)
	controlHandler.SetMode(*mode)
	controlHandler.SetCredentialStore(creds)
	controlHandler.SetV12Services(engine, bundleStore, sup, resReg, repStore, rec, *replicaID)
	controlHandler.SetObservability(telStore, telIngester)

	var roStore rollout.Store
	if *pgDSN != "" {
		pgR, err := rollout.NewPGStore(context.Background(), *pgDSN)
		if err != nil {
			log.Fatalf("init rollout pg store: %v", err)
		}
		defer pgR.Close()
		roStore = pgR
	} else {
		roStore = rollout.NewMemoryStore()
	}
	rolloutCtrl := rollout.NewController(roStore, telStore, func(pctx context.Context, pid, iid string, patch map[string]any, actor, reason string) (string, error) {
		return controlHandler.PatchComponentConfig(pctx, pid, iid, "", patch, actor, reason)
	}, *replicaID, 2*time.Second)
	controlHandler.SetRolloutController(rolloutCtrl)
	controlHandler.SetSecurityOptions(*trustProxy, *secureCookie || *prodMode)
	rolloutCtrl.Start(repCtx)
	defer rolloutCtrl.Stop()

	if *enableDebugEndpoints {
		if isLoopbackListenAddr(*listenAddr) {
			dataHandler.SetDebugEndpointsEnabled(true)
			log.Printf("WARNING: /_debug/chains and /_debug/reload enabled on loopback address %s", *listenAddr)
		} else {
			log.Printf("SECURITY WARNING: ignoring -enable-debug-endpoints on non-loopback address %s", *listenAddr)
		}
	}

	webHandler := web.Handler()

	mux := http.NewServeMux()
	switch *mode {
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
		Addr:              *listenAddr,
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
		log.Printf("llm-gateway (%s) listening on http://%s (snapshot=%s)", *mode, *listenAddr, mgr.Current().Version)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen error: %v", err)
		}
	}()

	<-stop
	log.Printf("shutting down gracefully...")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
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

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}
