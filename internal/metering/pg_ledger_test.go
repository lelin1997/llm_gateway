package metering_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/metering"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/transport"
)

func TestPGLedgerPreDispatchIdempotencyAndRecovery(t *testing.T) {
	dsn := os.Getenv("TEST_PG_DSN")
	if dsn == "" {
		t.Fatalf("TEST_PG_DSN is required (run via scripts/run-m2-tests.sh against real local PostgreSQL)")
	}
	ctx := context.Background()
	pg, err := metering.NewPGLedger(ctx, dsn)
	if err != nil {
		t.Fatalf("NewPGLedger: %v", err)
	}
	defer pg.Close()

	if err := pg.EnsureSchema(ctx); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}

	prefix := fmt.Sprintf("pgtest-%d", time.Now().UnixNano())
	tenantID := "t-" + prefix

	// 1. Pre-dispatch intent persistence -> double idempotent SettleAttempt
	a1 := prefix + ":1"
	if err := pg.RecordIntent(ctx, core.AttemptIntent{
		AttemptID: a1, RequestID: prefix, AttemptIndex: 1, TenantID: tenantID,
		APIKeyID: "k1", LogicalModel: "gpt-4o-mini", Model: "gpt-4o-mini", Channel: "ch1", Provider: "openai",
	}); err != nil {
		t.Fatalf("RecordIntent a1: %v", err)
	}
	_ = pg.SettleAttempt(ctx, core.AttemptSettlement{
		AttemptID: a1, Outcome: core.AttemptSuccess, Usage: core.Usage{PromptTokens: 10, CompletionTokens: 20, TotalTokens: 30, CachedTokens: 5},
	})
	// Second settle with bogus numbers MUST be ignored (idempotent!)
	_ = pg.SettleAttempt(ctx, core.AttemptSettlement{
		AttemptID: a1, Outcome: core.AttemptSuccess, Usage: core.Usage{PromptTokens: 999, CompletionTokens: 999, TotalTokens: 1998},
	})

	settled, err := pg.ListRecords(ctx, tenantID, string(core.AttemptStatusSettled))
	if err != nil || len(settled) != 1 || settled[0].Settlement.Usage.TotalTokens != 30 || settled[0].Settlement.Usage.CachedTokens != 5 {
		t.Fatalf("expected 1 idempotent settled record (total=30, cached=5), got %+v err=%v", settled, err)
	}

	// 2. Crash recovery: insert pending intent a2 without settling -> RecoverOnStartup -> pending_reconcile with usage_unknown=true
	a2 := prefix + ":2"
	if err := pg.RecordIntent(ctx, core.AttemptIntent{
		AttemptID: a2, RequestID: prefix + "-crash", AttemptIndex: 1, TenantID: tenantID,
		APIKeyID: "k1", LogicalModel: "gpt-4o-mini", Model: "gpt-4o-mini", Channel: "ch1", Provider: "openai",
	}); err != nil {
		t.Fatalf("RecordIntent a2: %v", err)
	}
	nRec, err := pg.RecoverOnStartup(ctx)
	if err != nil || nRec < 1 {
		t.Fatalf("expected RecoverOnStartup >= 1, got %d err=%v", nRec, err)
	}
	pending, err := pg.ListRecords(ctx, tenantID, string(core.AttemptStatusPendingReconcile))
	if err != nil || len(pending) != 1 || !pending[0].Settlement.Usage.Unknown || !pending[0].Settlement.Uncertain {
		t.Fatalf("expected pending_reconcile with Usage.Unknown=true, got %+v err=%v", pending, err)
	}

	// Reconcile a2 cleanly
	if err := pg.Reconcile(ctx, a2, core.Usage{PromptTokens: 15, CompletionTokens: 5, TotalTokens: 20, Estimated: true}, "reconciled_from_provider_bill"); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	settledAfter, _ := pg.ListRecords(ctx, tenantID, string(core.AttemptStatusSettled))
	if len(settledAfter) != 2 {
		t.Fatalf("expected 2 settled records after reconcile, got %d", len(settledAfter))
	}

	// 3. Engine integration: PG outage/error blocks outbound dispatch (0 upstream calls!)
	srv, beh := provider.NewMockUpstreamServer(nil)
	defer srv.Close()
	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit}
	cfg := kernel.GatewayConfig{
		Version:             "pg-test",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants: []kernel.TenantConfig{{
			ID: tenantID, DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"gpt-4o-mini"}, AllowedChannels: []string{"ch1"},
		}},
		APIKeys: []kernel.APIKeyConfig{{
			ID: "k1", TenantID: tenantID, SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("pg-key"),
		}},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p1",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{
					"model": "gpt-4o-mini", "channel": "ch1", "provider": "openai", "endpoint_url": srv.URL, "credential_ref": "mock-key", "allow_private": true,
				}},
				{ID: "rl-1", Type: components.ModelRateLimitType},
			},
		}},
	}
	mgr, _ := kernel.NewSnapshotManager(cfg, reg, deps)
	creds := core.NewInMemoryCredentialStore(map[string]string{"mock-key": "sk-mock"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	eng := kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, metrics, audit)
	eng.SetLedger(pg, true)

	pg.InjectIntentError(errors.New("pg connection lost"))
	sinkFail := &memSink{}
	eng.HandleChatCompletion(ctx, http.Header{"Authorization": []string{"Bearer pg-key"}},
		strings.NewReader(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"blocked by pg outage"}]}`), sinkFail)
	if sinkFail.status != http.StatusInternalServerError || beh.AttemptCount() != 0 {
		t.Fatalf("expected 500 and 0 upstream calls on PG failure, got status=%d attempts=%d", sinkFail.status, beh.AttemptCount())
	}

	pg.InjectIntentError(nil)
	sinkOK := &memSink{}
	eng.HandleChatCompletion(ctx, http.Header{"Authorization": []string{"Bearer pg-key"}},
		strings.NewReader(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"ok now"}]}`), sinkOK)
	if sinkOK.status != http.StatusOK || beh.AttemptCount() != 1 {
		t.Fatalf("expected 200 and 1 upstream attempt after PG recovery, got status=%d attempts=%d", sinkOK.status, beh.AttemptCount())
	}
}
