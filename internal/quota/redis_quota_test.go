package quota_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/metering"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/quota"
	"github.com/lelin1997/llm_gateway/internal/transport"
)

func TestRedisQuotaTwoReplicasAtomicityLeasesAndFailClosed(t *testing.T) {
	redisAddr := os.Getenv("TEST_REDIS_ADDR")
	pgDSN := os.Getenv("TEST_PG_DSN")
	if redisAddr == "" || pgDSN == "" {
		t.Fatalf("TEST_REDIS_ADDR and TEST_PG_DSN are required (run via scripts/run-m2-tests.sh)")
	}
	ctx := context.Background()

	rq, err := quota.NewRedisQuotaEngine(redisAddr, fmt.Sprintf("test-%d", time.Now().UnixNano()))
	if err != nil {
		t.Fatalf("NewRedisQuotaEngine: %v", err)
	}
	defer rq.Close()

	pg, err := metering.NewPGLedger(ctx, pgDSN)
	if err != nil {
		t.Fatalf("NewPGLedger: %v", err)
	}
	defer pg.Close()
	if err := pg.EnsureSchema(ctx); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}

	// Upstream returns fixed token usage
	var inFlight atomic.Int64
	var maxObservedInFlight atomic.Int64
	holdCh := make(chan struct{})
	srv, beh := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		cur := inFlight.Add(1)
		for {
			prev := maxObservedInFlight.Load()
			if cur <= prev || maxObservedInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		if strings.Contains(string(body), "HOLD_FOR_CONCURRENCY") {
			<-holdCh
		}
		inFlight.Add(-1)
		provider.WriteMockJSONResponse(w, "gpt-4o-mini", "ok", core.Usage{PromptTokens: 20, CompletionTokens: 10, TotalTokens: 30})
	})
	defer srv.Close()

	buildReplica := func(rpmLimit, tpmLimit, concLimit, leaseTTLms int) *kernel.Engine {
		reg := kernel.NewRegistry()
		_ = components.RegisterAll(reg)
		metrics := core.NewInMemoryMetrics()
		audit := core.NewInMemoryAudit()
		deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit, Quota: rq}
		cfg := kernel.GatewayConfig{
			Version:             "m2-rep",
			MandatoryComponents: []string{components.MandatoryGuardType},
			Tenants: []kernel.TenantConfig{{
				ID: "t-rep", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"gpt-4o-mini"}, AllowedChannels: []string{"ch1"},
			}},
			APIKeys: []kernel.APIKeyConfig{{
				ID: "k1", TenantID: "t-rep", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("rep-key"),
			}},
			Pipelines: []kernel.PipelineConfig{{
				ID: "p1",
				Components: []kernel.ComponentInstanceConfig{
					{ID: "guard-1", Type: components.MandatoryGuardType},
					{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{
						"model": "gpt-4o-mini", "channel": "ch1", "provider": "openai", "endpoint_url": srv.URL, "credential_ref": "mock-key", "allow_private": true,
					}},
					{ID: "quota-1", Type: components.QuotaGuardType, Config: map[string]any{
						"rpm_limit":                rpmLimit,
						"tpm_limit":                tpmLimit,
						"concurrency_limit":        concLimit,
						"channel_rpm_limit":        100,
						"daily_budget_usd":         10.0,
						"lease_ttl_ms":             leaseTTLms,
						"default_estimated_tokens": 50,
					}},
				},
			}},
		}
		mgr, err := kernel.NewSnapshotManager(cfg, reg, deps)
		if err != nil {
			t.Fatalf("NewSnapshotManager: %v", err)
		}
		creds := core.NewInMemoryCredentialStore(map[string]string{"mock-key": "sk-mock"})
		tr := transport.NewSafeTransport(creds, transport.Config{})
		eng := kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, metrics, audit)
		eng.SetLedger(pg, true)
		return eng
	}

	// 1a. Two-Replica Global Concurrency Atomicity:
	// Set global concurrency=2 across TWO independent Gateway engines sharing Redis!
	// Launch 6 concurrent requests holding at upstream -> strictly 2 MUST enter concurrently, 4 rejected!
	concRepA := buildReplica(100, 100000, 2, 5000)
	concRepB := buildReplica(100, 100000, 2, 5000)
	var concOK atomic.Int32
	var concWg sync.WaitGroup
	for i := 0; i < 6; i++ {
		concWg.Add(1)
		go func(idx int) {
			defer concWg.Done()
			eng := concRepA
			if idx%2 == 1 {
				eng = concRepB
			}
			s := &qSink{}
			eng.HandleChatCompletion(ctx, http.Header{"Authorization": []string{"Bearer rep-key"}},
				strings.NewReader(`{"model":"gpt-4o-mini","max_tokens":20,"messages":[{"role":"user","content":"HOLD_FOR_CONCURRENCY"}]}`), s)
			if s.status == http.StatusOK {
				concOK.Add(1)
			}
		}(i)
	}
	time.Sleep(150 * time.Millisecond)
	close(holdCh)
	concWg.Wait()
	if concOK.Load() != 2 || maxObservedInFlight.Load() > 2 {
		t.Fatalf("expected global concurrency=2 across two replicas, got ok=%d maxInFlight=%d", concOK.Load(), maxObservedInFlight.Load())
	}

	// 1b. Two-Replica Global RPM Atomicity:
	// Fresh Redis prefix with global RPM=5, concurrency=10 across TWO independent Gateway engines!
	rqRPM, err := quota.NewRedisQuotaEngine(redisAddr, fmt.Sprintf("rpm-%d", time.Now().UnixNano()))
	if err != nil {
		t.Fatalf("NewRedisQuotaEngine rpm: %v", err)
	}
	defer rqRPM.Close()
	buildRPMReplica := func() *kernel.Engine {
		reg := kernel.NewRegistry()
		_ = components.RegisterAll(reg)
		metrics := core.NewInMemoryMetrics()
		audit := core.NewInMemoryAudit()
		deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit, Quota: rqRPM}
		cfg := kernel.GatewayConfig{
			Version:             "m2-rpm",
			MandatoryComponents: []string{components.MandatoryGuardType},
			Tenants:             []kernel.TenantConfig{{ID: "t-rep", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"gpt-4o-mini"}, AllowedChannels: []string{"ch1"}}},
			APIKeys:             []kernel.APIKeyConfig{{ID: "k1", TenantID: "t-rep", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("rep-key")}},
			Pipelines: []kernel.PipelineConfig{{ID: "p1", Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{"model": "gpt-4o-mini", "channel": "ch1", "provider": "openai", "endpoint_url": srv.URL, "credential_ref": "mock-key", "allow_private": true}},
				{ID: "quota-1", Type: components.QuotaGuardType, Config: map[string]any{"rpm_limit": 5, "tpm_limit": 100000, "concurrency_limit": 10, "channel_rpm_limit": 100, "daily_budget_usd": 10.0, "lease_ttl_ms": 5000}},
			}}},
		}
		mgr, _ := kernel.NewSnapshotManager(cfg, reg, deps)
		eng := kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, transport.NewSafeTransport(core.NewInMemoryCredentialStore(map[string]string{"mock-key": "sk-mock"}), transport.Config{}), metrics, audit)
		eng.SetLedger(pg, true)
		return eng
	}
	repA := buildRPMReplica()
	repB := buildRPMReplica()

	var okCnt atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			eng := repA
			if idx%2 == 1 {
				eng = repB
			}
			s := &qSink{}
			eng.HandleChatCompletion(ctx, http.Header{"Authorization": []string{"Bearer rep-key"}},
				strings.NewReader(`{"model":"gpt-4o-mini","max_tokens":20,"messages":[{"role":"user","content":"hi"}]}`), s)
			if s.status == http.StatusOK {
				okCnt.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if okCnt.Load() != 5 {
		t.Fatalf("expected global RPM=5 across two replicas (no 2x amplification), got %d succeeded", okCnt.Load())
	}

	// 2. Concurrency Limit = 2 + Lease TTL Recovery (simulating crashed Pod holding un-settled lease!)
	rqLease, _ := quota.NewRedisQuotaEngine(redisAddr, fmt.Sprintf("lease-%d", time.Now().UnixNano()))
	defer rqLease.Close()
	err = rqLease.Reserve(ctx, core.QuotaReserveRequest{
		LeaseID: "dead-pod-lease-1", TenantID: "t-lease", Model: "gpt-4o-mini", Channel: "ch1",
		ConcurrencyLimit: 1, RPMLimit: 100, LeaseTTL: 150 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("initial lease reserve: %v", err)
	}
	// Immediate second reserve must fail due to concurrency=1
	if err := rqLease.Reserve(ctx, core.QuotaReserveRequest{
		LeaseID: "live-pod-lease-2", TenantID: "t-lease", Model: "gpt-4o-mini", Channel: "ch1",
		ConcurrencyLimit: 1, RPMLimit: 100, LeaseTTL: 150 * time.Millisecond,
	}); err == nil {
		t.Fatalf("expected concurrency=1 to block while dead-pod-lease-1 active")
	}
	// Wait for lease TTL expiration -> next reserve recovers cleanly!
	time.Sleep(200 * time.Millisecond)
	if err := rqLease.Reserve(ctx, core.QuotaReserveRequest{
		LeaseID: "live-pod-lease-3", TenantID: "t-lease", Model: "gpt-4o-mini", Channel: "ch1",
		ConcurrencyLimit: 1, RPMLimit: 100, LeaseTTL: 1000 * time.Millisecond,
	}); err != nil {
		t.Fatalf("expected expired concurrency lease to auto-recover, got %v", err)
	}

	// 3. Atomic TPM Reserve -> Settle -> Idempotent Double-Settle!
	rqTPM, _ := quota.NewRedisQuotaEngine(redisAddr, fmt.Sprintf("tpm-%d", time.Now().UnixNano()))
	defer rqTPM.Close()
	now := time.Now().UTC()
	// Reserve 80 tokens out of TPM=100
	if err := rqTPM.Reserve(ctx, core.QuotaReserveRequest{
		LeaseID: "tpm-1", TenantID: "t-tpm", Model: "gpt-4o-mini", Channel: "ch1",
		EstimatedTokens: 80, TPMLimit: 100, RPMLimit: 100, ConcurrencyLimit: 10, LeaseTTL: 5 * time.Second,
	}); err != nil {
		t.Fatalf("reserve 80 tokens: %v", err)
	}
	// Reserve 30 more tokens BEFORE settle -> 80+30 > 100 -> rejected!
	if err := rqTPM.Reserve(ctx, core.QuotaReserveRequest{
		LeaseID: "tpm-2", TenantID: "t-tpm", Model: "gpt-4o-mini", Channel: "ch1",
		EstimatedTokens: 30, TPMLimit: 100, RPMLimit: 100, ConcurrencyLimit: 10, LeaseTTL: 5 * time.Second,
	}); err == nil {
		t.Fatalf("expected TPM limit 100 to reject 80+30")
	}
	// Settle tpm-1 with actual=20 tokens -> refunds 60 tokens! Settle TWICE to verify idempotency!
	for i := 0; i < 2; i++ {
		if err := rqTPM.Settle(ctx, core.QuotaSettleRequest{
			LeaseID: "tpm-1", TenantID: "t-tpm", Model: "gpt-4o-mini", Channel: "ch1",
			ReservedTokens: 80, ActualTokens: 20, ReservedAt: now,
		}); err != nil {
			t.Fatalf("settle %d failed: %v", i, err)
		}
	}
	// Now actual=20, so reserving 70 tokens (20+70=90 <= 100) MUST succeed, while 85 (20+85=105 > 100) fails!
	if err := rqTPM.Reserve(ctx, core.QuotaReserveRequest{
		LeaseID: "tpm-3", TenantID: "t-tpm", Model: "gpt-4o-mini", Channel: "ch1",
		EstimatedTokens: 85, TPMLimit: 100, RPMLimit: 100, ConcurrencyLimit: 10, LeaseTTL: 5 * time.Second,
	}); err == nil {
		t.Fatalf("double settle must NOT over-refund TPM! 20+85=105 should fail")
	}
	if err := rqTPM.Reserve(ctx, core.QuotaReserveRequest{
		LeaseID: "tpm-4", TenantID: "t-tpm", Model: "gpt-4o-mini", Channel: "ch1",
		EstimatedTokens: 70, TPMLimit: 100, RPMLimit: 100, ConcurrencyLimit: 10, LeaseTTL: 5 * time.Second,
	}); err != nil {
		t.Fatalf("expected 20+70=90 <= 100 to succeed after idempotent settle, got %v", err)
	}

	// 4. Redis unavailable -> Fail Closed (MUST NOT allow request through!)
	deadRedis, _ := quota.NewRedisQuotaEngine(redisAddr, "dead")
	_ = deadRedis.Close() // closed client simulates Redis outage immediately
	regFail := kernel.NewRegistry()
	_ = components.RegisterAll(regFail)
	depsFail := kernel.ComponentDeps{Metrics: core.NewInMemoryMetrics(), Audit: core.NewInMemoryAudit(), Quota: deadRedis}
	cfgFail := kernel.GatewayConfig{
		Version:             "fail-v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants:             []kernel.TenantConfig{{ID: "t-dead", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"gpt-4o-mini"}, AllowedChannels: []string{"ch1"}}},
		APIKeys:             []kernel.APIKeyConfig{{ID: "k1", TenantID: "t-dead", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("dead-key")}},
		Pipelines: []kernel.PipelineConfig{{ID: "p1", Components: []kernel.ComponentInstanceConfig{
			{ID: "guard-1", Type: components.MandatoryGuardType},
			{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{"model": "gpt-4o-mini", "channel": "ch1", "provider": "openai", "endpoint_url": srv.URL, "credential_ref": "mock-key", "allow_private": true}},
			{ID: "quota-1", Type: components.QuotaGuardType},
		}}},
	}
	mgrFail, _ := kernel.NewSnapshotManager(cfgFail, regFail, depsFail)
	engFail := kernel.NewEngine(mgrFail, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, transport.NewSafeTransport(core.NewInMemoryCredentialStore(map[string]string{"mock-key": "sk"}), transport.Config{}), depsFail.Metrics, depsFail.Audit)
	beforeBeh := beh.AttemptCount()
	sDead := &qSink{}
	engFail.HandleChatCompletion(ctx, http.Header{"Authorization": []string{"Bearer dead-key"}},
		strings.NewReader(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"redis down"}]}`), sDead)
	if sDead.status != http.StatusServiceUnavailable || beh.AttemptCount() != beforeBeh {
		t.Fatalf("expected 503 fail-closed and 0 upstream calls on Redis outage, got status=%d attempts=%d", sDead.status, beh.AttemptCount()-beforeBeh)
	}
}

type qSink struct {
	status int
	body   bytes.Buffer
}

func (s *qSink) WriteHeaders(status int, _ http.Header) { s.status = status }
func (s *qSink) WriteChunk(b []byte) error            { s.body.Write(b); return nil }
func (s *qSink) Flush()                               {}
