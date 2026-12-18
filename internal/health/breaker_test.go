package health_test

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/health"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/transport"
)

func TestCircuitBreakerTransitionsAndActiveProbe(t *testing.T) {
	now := time.Unix(1700000000, 0)
	cb := health.NewCircuitBreaker(2, 10*time.Second, 1)
	cb.SetNowFunc(func() time.Time { return now })

	if !cb.Allow("ch-1") || cb.State("ch-1") != health.StateClosed {
		t.Fatalf("expected initial Closed state")
	}

	cb.RecordFailure("ch-1")
	if cb.State("ch-1") != health.StateClosed {
		t.Fatalf("1 failure below threshold 2 should stay Closed")
	}
	cb.RecordFailure("ch-1")
	if cb.State("ch-1") != health.StateOpen || cb.Allow("ch-1") {
		t.Fatalf("2 failures must open circuit and reject requests")
	}

	// Advance past cooldown -> HalfOpen admits 1 probe, blocks 2nd concurrent probe
	now = now.Add(11 * time.Second)
	if !cb.Allow("ch-1") || cb.State("ch-1") != health.StateHalfOpen {
		t.Fatalf("expected HalfOpen to admit 1 probe after cooldown")
	}
	if cb.Allow("ch-1") {
		t.Fatalf("HalfOpen must block concurrent probe beyond HalfOpenMaxProbes=1")
	}

	// Probe fails -> immediately re-opens!
	cb.RecordFailure("ch-1")
	if cb.State("ch-1") != health.StateOpen || cb.Allow("ch-1") {
		t.Fatalf("HalfOpen failure must re-open circuit")
	}

	// Advance past cooldown again -> probe succeeds -> Closed!
	now = now.Add(11 * time.Second)
	if !cb.Allow("ch-1") {
		t.Fatalf("expected HalfOpen probe after 2nd cooldown")
	}
	cb.RecordSuccess("ch-1")
	if cb.State("ch-1") != health.StateClosed || !cb.Allow("ch-1") {
		t.Fatalf("HalfOpen success must close circuit")
	}

	// ActiveProbe via SafeTransport
	var healthy atomic.Bool
	srv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, _ []byte, w http.ResponseWriter) {
		if healthy.Load() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	defer srv.Close()

	tr := transport.NewSafeTransport(core.NewInMemoryCredentialStore(nil), transport.Config{})
	defer tr.CloseIdleConnections()
	target := core.Target{EndpointURL: srv.URL, AllowPrivateAuthorized: true}

	if err := health.ActiveProbe(context.Background(), tr, target, srv.URL+"/healthz"); err == nil {
		t.Fatalf("expected ActiveProbe error on 503")
	}
	healthy.Store(true)
	if err := health.ActiveProbe(context.Background(), tr, target, srv.URL+"/healthz"); err != nil {
		t.Fatalf("expected ActiveProbe success on 200, got %v", err)
	}
}
