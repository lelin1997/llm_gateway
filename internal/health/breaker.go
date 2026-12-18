package health

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/transport"
)

// State represents the three circuit breaker states.
type State string

const (
	StateClosed   State = "closed"
	StateOpen     State = "open"
	StateHalfOpen State = "half_open"
)

type channelBreaker struct {
	state           State
	failures        int
	openedAt        time.Time
	halfOpenInFlight int
}

// CircuitBreaker tracks per-channel failure thresholds and half-open probe admission.
type CircuitBreaker struct {
	mu                sync.Mutex
	failureThreshold  int
	cooldown          time.Duration
	halfOpenMaxProbes int
	nowFn             func() time.Time
	channels          map[string]*channelBreaker
}

func NewCircuitBreaker(failureThreshold int, cooldown time.Duration, halfOpenMaxProbes int) *CircuitBreaker {
	if failureThreshold <= 0 {
		failureThreshold = 3
	}
	if cooldown <= 0 {
		cooldown = 15 * time.Second
	}
	if halfOpenMaxProbes <= 0 {
		halfOpenMaxProbes = 1
	}
	return &CircuitBreaker{
		failureThreshold:  failureThreshold,
		cooldown:          cooldown,
		halfOpenMaxProbes: halfOpenMaxProbes,
		nowFn:             time.Now,
		channels:          make(map[string]*channelBreaker),
	}
}

// SetNowFunc overrides time source for deterministic testing.
func (b *CircuitBreaker) SetNowFunc(fn func() time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.nowFn = fn
}

func (b *CircuitBreaker) getOrCreateLocked(ch string) *channelBreaker {
	cb, ok := b.channels[ch]
	if !ok {
		cb = &channelBreaker{state: StateClosed}
		b.channels[ch] = cb
	}
	return cb
}

// Allow determines whether an attempt is permitted for the given channel.
func (b *CircuitBreaker) Allow(channel string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	cb := b.getOrCreateLocked(channel)
	now := b.nowFn()

	switch cb.state {
	case StateClosed:
		return true
	case StateOpen:
		if now.Sub(cb.openedAt) >= b.cooldown {
			cb.state = StateHalfOpen
			cb.halfOpenInFlight = 1
			return true
		}
		return false
	case StateHalfOpen:
		if cb.halfOpenInFlight < b.halfOpenMaxProbes {
			cb.halfOpenInFlight++
			return true
		}
		return false
	default:
		return true
	}
}

// RecordSuccess transitions HalfOpen->Closed and resets failure counters.
func (b *CircuitBreaker) RecordSuccess(channel string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	cb := b.getOrCreateLocked(channel)
	cb.state = StateClosed
	cb.failures = 0
	cb.halfOpenInFlight = 0
}

// RecordFailure increments failure count and opens the circuit on threshold or half-open failure.
func (b *CircuitBreaker) RecordFailure(channel string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	cb := b.getOrCreateLocked(channel)
	now := b.nowFn()

	if cb.state == StateHalfOpen {
		cb.state = StateOpen
		cb.openedAt = now
		cb.halfOpenInFlight = 0
		return
	}
	cb.failures++
	if cb.failures >= b.failureThreshold {
		cb.state = StateOpen
		cb.openedAt = now
		cb.halfOpenInFlight = 0
	}
}

// State returns the current breaker state (updating Open->HalfOpen if cooldown elapsed).
func (b *CircuitBreaker) State(channel string) State {
	b.mu.Lock()
	defer b.mu.Unlock()
	cb := b.getOrCreateLocked(channel)
	if cb.state == StateOpen && b.nowFn().Sub(cb.openedAt) >= b.cooldown {
		return StateHalfOpen
	}
	return cb.state
}

// ActiveProbe performs a bounded on-demand health check via SafeTransport (SSRF-safe).
func ActiveProbe(ctx context.Context, tr *transport.SafeTransport, target core.Target, probeURL string) error {
	if tr == nil {
		return nil
	}
	pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	req := &core.UpstreamRequest{
		Method:  http.MethodGet,
		URL:     probeURL,
		Headers: make(http.Header),
		Target:  target,
	}
	sealed, err := tr.Seal(req)
	if err != nil {
		return err
	}
	resp, err := tr.Dispatch(pctx, sealed, req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode >= 500 {
		return core.NewError(core.CodeUpstreamError, core.SourceUpstream, "active probe returned 5xx", true)
	}
	return nil
}
