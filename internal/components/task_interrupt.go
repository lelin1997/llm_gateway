package components

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"llm-gateway/internal/core"
	"llm-gateway/internal/kernel"
)

const TaskInterruptType = "task_interrupt"

// TaskInterrupt monitors long-running tasks across H03/H05/H06/H10 for wall-clock, idle silence, and token budget limits.
type TaskInterrupt struct {
	id               string
	maxDuration      time.Duration
	idleTimeout      time.Duration
	maxAttemptTokens int
	deps             kernel.ComponentDeps
}

func TaskInterruptDescriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{
		Type:        TaskInterruptType,
		Version:     "1.0.0",
		Description: "Monitors long-running tasks for max duration, idle silence, and attempt token budget with clean shutdown",
		Schema: core.ConfigSchema{
			Fields: []core.FieldSchema{
				{Name: "max_duration_ms", Type: core.FieldInt, Default: 60000, Min: core.PtrFloat64(20), Max: core.PtrFloat64(3600000)},
				{Name: "idle_timeout_ms", Type: core.FieldInt, Default: 15000, Min: core.PtrFloat64(20), Max: core.PtrFloat64(600000)},
				{Name: "max_attempt_tokens", Type: core.FieldInt, Default: 0, Min: core.PtrFloat64(0), Max: core.PtrFloat64(10000000)},
			},
		},
		MountedHooks: []core.HookID{
			core.H03BeforeUpstreamAttempt,
			core.H05OnUpstreamData,
			core.H06OnUpstreamAttemptEnd,
			core.H10OnRequestComplete,
		},
	}
}

func NewTaskInterrupt(id string, cfg map[string]any, deps kernel.ComponentDeps) (kernel.Component, error) {
	maxDurMs, _ := cfg["max_duration_ms"].(int)
	idleMs, _ := cfg["idle_timeout_ms"].(int)
	maxTok, _ := cfg["max_attempt_tokens"].(int)

	return &TaskInterrupt{
		id:               id,
		maxDuration:      time.Duration(maxDurMs) * time.Millisecond,
		idleTimeout:      time.Duration(idleMs) * time.Millisecond,
		maxAttemptTokens: maxTok,
		deps:             deps,
	}, nil
}

func (t *TaskInterrupt) Descriptor() core.ComponentDescriptor {
	return TaskInterruptDescriptor()
}

func (t *TaskInterrupt) Register(r kernel.Registrar) {
	r.BeforeUpstreamAttempt(t.beforeAttempt)
	r.OnUpstreamData(t.onUpstreamData)
	r.OnUpstreamAttemptEnd(t.onAttemptEnd)
	r.OnRequestComplete(t.onRequestComplete)
}

type taskMonitor struct {
	startedAt    time.Time
	lastActivity atomic.Int64
	estTokens    atomic.Int64
	stopCh       chan struct{}
	doneCh       chan struct{}
	stopOnce     sync.Once
}

func (m *taskMonitor) stop() {
	m.stopOnce.Do(func() {
		close(m.stopCh)
	})
	<-m.doneCh
}

func (t *TaskInterrupt) beforeAttempt(actx *kernel.AttemptContext) kernel.Action {
	rctx := actx.Request()
	now := time.Now()
	mon := &taskMonitor{
		startedAt: now,
		stopCh:    make(chan struct{}),
		doneCh:    make(chan struct{}),
	}
	mon.lastActivity.Store(now.UnixNano())

	st := rctx.ComponentState(t.id)
	st[fmt.Sprintf("mon_%d", actx.AttemptIndex())] = mon

	tickInterval := 10 * time.Millisecond
	if t.idleTimeout/4 < tickInterval && t.idleTimeout/4 > 0 {
		tickInterval = t.idleTimeout / 4
	}
	if t.maxDuration/4 < tickInterval && t.maxDuration/4 > 0 {
		tickInterval = t.maxDuration / 4
	}

	go func() {
		defer close(mon.doneCh)
		ticker := time.NewTicker(tickInterval)
		defer ticker.Stop()
		for {
			select {
			case <-mon.stopCh:
				return
			case <-rctx.Context().Done():
				return
			case nowTick := <-ticker.C:
				if t.maxDuration > 0 && nowTick.Sub(mon.startedAt) >= t.maxDuration {
					if t.deps.Metrics != nil {
						t.deps.Metrics.IncCounter("task_interrupt_triggered_total", map[string]string{"reason": "max_duration"}, 1)
					}
					rctx.Cancel("task_interrupt: max duration exceeded")
					return
				}
				last := time.Unix(0, mon.lastActivity.Load())
				if t.idleTimeout > 0 && nowTick.Sub(last) >= t.idleTimeout {
					if t.deps.Metrics != nil {
						t.deps.Metrics.IncCounter("task_interrupt_triggered_total", map[string]string{"reason": "idle_timeout"}, 1)
					}
					rctx.Cancel("task_interrupt: stream idle timeout exceeded")
					return
				}
			}
		}
	}()

	return kernel.Continue()
}

func (t *TaskInterrupt) onUpstreamData(actx *kernel.AttemptContext, ev core.StreamEvent) kernel.Action {
	st := actx.Request().ComponentState(t.id)
	mon, ok := st[fmt.Sprintf("mon_%d", actx.AttemptIndex())].(*taskMonitor)
	if !ok || mon == nil {
		return kernel.Continue()
	}

	// Refresh last-activity timestamp so active long tasks are NEVER falsely interrupted.
	mon.lastActivity.Store(time.Now().UnixNano())

	if t.maxAttemptTokens > 0 {
		if ev.Usage != nil && ev.Usage.TotalTokens > 0 {
			if ev.Usage.TotalTokens > t.maxAttemptTokens {
				if t.deps.Metrics != nil {
					t.deps.Metrics.IncCounter("task_interrupt_triggered_total", map[string]string{"reason": "token_budget"}, 1)
				}
				return kernel.Cancel("task_interrupt: attempt token budget exceeded")
			}
		} else if ev.Content != "" || len(ev.ToolDeltas) > 0 {
			deltaChars := len(ev.Content)
			for _, td := range ev.ToolDeltas {
				deltaChars += len(td.Name) + len(td.ArgumentsDelta)
			}
			deltaTok := int64((deltaChars + 3) / 4)
			if deltaTok < 1 {
				deltaTok = 1
			}
			if mon.estTokens.Add(deltaTok) > int64(t.maxAttemptTokens) {
				if t.deps.Metrics != nil {
					t.deps.Metrics.IncCounter("task_interrupt_triggered_total", map[string]string{"reason": "token_budget"}, 1)
				}
				return kernel.Cancel("task_interrupt: streamed token budget exceeded")
			}
		}
	}
	return kernel.Continue()
}

func (t *TaskInterrupt) onAttemptEnd(actx *kernel.AttemptContext) kernel.Action {
	st := actx.Request().ComponentState(t.id)
	if mon, ok := st[fmt.Sprintf("mon_%d", actx.AttemptIndex())].(*taskMonitor); ok && mon != nil {
		mon.stop()
	}
	return kernel.Continue()
}

func (t *TaskInterrupt) onRequestComplete(rctx *kernel.RequestContext) kernel.Action {
	st := rctx.ComponentState(t.id)
	for _, v := range st {
		if mon, ok := v.(*taskMonitor); ok && mon != nil {
			mon.stop()
		}
	}
	return kernel.Continue()
}
