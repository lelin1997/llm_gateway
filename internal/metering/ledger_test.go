package metering_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/metering"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/transport"
)

func TestPreDispatchPersistenceGateBlocksOutboundOnFailure(t *testing.T) {
	srv, beh := provider.NewMockUpstreamServer(nil)
	defer srv.Close()

	ledgerPath := filepath.Join(t.TempDir(), "ledger.jsonl")
	ledger, err := metering.NewFileLedger(ledgerPath)
	if err != nil {
		t.Fatalf("NewFileLedger: %v", err)
	}
	ledger.InjectIntentError(errors.New("disk full simulated"))

	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit}

	cfg := kernel.GatewayConfig{
		Version:             "m1-test",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants: []kernel.TenantConfig{{
			ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"gpt-4o-mini"}, AllowedChannels: []string{"c1"},
		}},
		APIKeys: []kernel.APIKeyConfig{{
			ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("demo-key"),
		}},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p1",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{
					"model": "gpt-4o-mini", "channel": "c1", "provider": "openai", "endpoint_url": srv.URL + "/v1/chat/completions", "credential_ref": "mock-key", "allow_private": true,
				}},
				{ID: "rl-1", Type: components.ModelRateLimitType},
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
	eng.SetLedger(ledger, true)

	// 1. Injected persistence failure MUST block dispatch (0 upstream calls)!
	sink := &memSink{}
	eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer demo-key"}},
		strings.NewReader(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"hello"}]}`), sink)

	if sink.status != http.StatusInternalServerError {
		t.Fatalf("expected 500 when pre-dispatch ledger fails, got %d body=%s", sink.status, sink.body.String())
	}
	if beh.AttemptCount() != 0 {
		t.Fatalf("pre-dispatch ledger failure must NEVER dispatch to upstream! attempts=%d", beh.AttemptCount())
	}

	// 2. Clear fault -> request succeeds and settles idempotently.
	ledger.InjectIntentError(nil)
	sink2 := &memSink{}
	eng.HandleChatCompletion(context.Background(), http.Header{"Authorization": []string{"Bearer demo-key"}},
		strings.NewReader(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"hello"}]}`), sink2)
	if sink2.status != http.StatusOK || beh.AttemptCount() != 1 {
		t.Fatalf("expected 200 and 1 attempt, got status=%d attempts=%d body=%s", sink2.status, beh.AttemptCount(), sink2.body.String())
	}
	recs, err := ledger.ListRecords(context.Background(), "t1", string(core.AttemptStatusSettled))
	if err != nil || len(recs) != 1 || recs[0].Settlement == nil || recs[0].Settlement.Usage.TotalTokens != 16 {
		t.Fatalf("expected 1 settled ledger record with usage=16, got %+v err=%v", recs, err)
	}
}

func TestLedgerIdempotencyAndCrashRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "crash.jsonl")
	l1, err := metering.NewFileLedger(path)
	if err != nil {
		t.Fatalf("NewFileLedger: %v", err)
	}

	// Record intent #1 and settle twice -> idempotent!
	err = l1.RecordIntent(context.Background(), core.AttemptIntent{
		AttemptID: "req-1:1", RequestID: "req-1", AttemptIndex: 1, TenantID: "t1", Model: "gpt-4o-mini", Channel: "c1", Provider: "openai",
	})
	if err != nil {
		t.Fatalf("RecordIntent 1: %v", err)
	}
	_ = l1.SettleAttempt(context.Background(), core.AttemptSettlement{
		AttemptID: "req-1:1", Outcome: core.AttemptSuccess, Usage: core.Usage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15},
	})
	// Second settle with different tokens MUST be ignored!
	_ = l1.SettleAttempt(context.Background(), core.AttemptSettlement{
		AttemptID: "req-1:1", Outcome: core.AttemptSuccess, Usage: core.Usage{PromptTokens: 99, CompletionTokens: 99, TotalTokens: 198},
	})

	// Record intent #2 WITHOUT settling -> simulates crash mid-flight!
	err = l1.RecordIntent(context.Background(), core.AttemptIntent{
		AttemptID: "req-2:1", RequestID: "req-2", AttemptIndex: 1, TenantID: "t1", Model: "gpt-4o-mini", Channel: "c1", Provider: "openai",
	})
	if err != nil {
		t.Fatalf("RecordIntent 2: %v", err)
	}

	// Reopen ledger after restart & recover
	l2, err := metering.NewFileLedger(path)
	if err != nil {
		t.Fatalf("reopen FileLedger: %v", err)
	}
	n, err := l2.RecoverOnStartup(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("expected RecoverOnStartup=1, got %d err=%v", n, err)
	}

	settled, _ := l2.ListRecords(context.Background(), "t1", string(core.AttemptStatusSettled))
	if len(settled) != 1 || settled[0].Settlement.Usage.TotalTokens != 15 {
		t.Fatalf("idempotent settlement broken: %+v", settled)
	}
	pending, _ := l2.ListRecords(context.Background(), "t1", string(core.AttemptStatusPendingReconcile))
	if len(pending) != 1 || !pending[0].Settlement.Usage.Unknown || !pending[0].Settlement.Uncertain {
		t.Fatalf("expected crash-recovered pending_reconcile with Usage.Unknown=true, got %+v", pending)
	}
}

type memSink struct {
	status int
	body   bytes.Buffer
}

func (s *memSink) WriteHeaders(status int, _ http.Header) { s.status = status }
func (s *memSink) WriteChunk(b []byte) error            { s.body.Write(b); return nil }
func (s *memSink) Flush()                               {}
