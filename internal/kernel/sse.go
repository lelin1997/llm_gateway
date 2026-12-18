package kernel

import (
	"fmt"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
)

// EventSink writes validated downstream events (committing headers on first emission).
type EventSink func(sctx *StreamContext, ev core.StreamEvent) error

// StreamProcessor executes H08 event pipelines and strictly cascading H09 EOF flushes.
type StreamProcessor struct {
	stages       []StreamStage
	h09Observers []*mountedInstance
	sink         EventSink
	bufferedCnt  int
	bufferedSize int
}

func NewStreamProcessor(pipeline *CompiledPipeline, sink EventSink) *StreamProcessor {
	return &StreamProcessor{
		stages:       pipeline.StreamChain,
		h09Observers: pipeline.H09Observers,
		sink:         sink,
	}
}

// PushEvent passes an event through H08 stages starting at startStage.
// Each stage may emit 0, 1, or N events downstream.
func (p *StreamProcessor) PushEvent(sctx *StreamContext, ev core.StreamEvent, startStage int) Action {
	rctx := sctx.Request()
	if err := rctx.Context().Err(); err != nil {
		return Cancel("request canceled during stream processing")
	}

	if startStage >= len(p.stages) {
		if p.sink != nil {
			if err := p.sink(sctx, ev); err != nil {
				if gwErr, ok := err.(*core.GatewayError); ok {
					return Reject(gwErr)
				}
				return Reject(core.NewError(core.CodeInternalError, core.SourceKernel, "failed writing stream event", false).WithCause(err))
			}
		}
		return Continue()
	}

	stage := p.stages[startStage]
	rctx.setCurrentHook(core.H08OnResponseData)

	// Sequentially run handlers belonging to this component stage.
	events := []core.StreamEvent{ev}
	for _, fn := range stage.OnData {
		nextEvents := make([]core.StreamEvent, 0, len(events))
		for _, item := range events {
			if err := rctx.Context().Err(); err != nil {
				return Cancel("request canceled during H08 stage")
			}
			hSt := time.Now()
			out, act, panicked := safeCallStreamData(fn, sctx, item.Clone(), rctx.RequestID())
			if panicked {
				return act
			}
			rctx.MarkFirstByte()
			rctx.recordHook(HookExecutionRecord{
				Hook:           core.H08OnResponseData,
				InstanceID:     stage.InstanceID,
				Action:         act.Kind,
				DurationMicros: time.Since(hSt).Microseconds(),
			})
			if verr := ValidateAction(core.H08OnResponseData, act, sctx.Committed()); verr != nil {
				return Reject(verr.WithRequestID(rctx.RequestID()))
			}
			if act.Kind == ActionReject || act.Kind == ActionCancel {
				return act
			}
			nextEvents = append(nextEvents, out...)
		}
		events = nextEvents
	}

	if err := p.checkBufferBounds(sctx, len(events), events); err != nil {
		return Reject(err)
	}

	for _, outEv := range events {
		act := p.PushEvent(sctx, outEv, startStage+1)
		if act.Kind != ActionContinue {
			return act
		}
	}
	return Continue()
}

// FlushEOF executes H09 in exact H08 relative order ONLY on normal upstream/source EOF.
// Data flushed by stage i flows strictly through stages i+1..N-1 (never re-entering 0..i).
func (p *StreamProcessor) FlushEOF(sctx *StreamContext) Action {
	rctx := sctx.Request()
	for i, stage := range p.stages {
		if err := rctx.Context().Err(); err != nil {
			return Cancel("request canceled before H09 flush")
		}
		if len(stage.OnEnd) == 0 {
			continue
		}
		rctx.setCurrentHook(core.H09OnResponseEnd)

		var flushedAll []core.StreamEvent
		for _, fn := range stage.OnEnd {
			hSt := time.Now()
			out, act, panicked := safeCallStreamEnd(fn, sctx, rctx.RequestID())
			if panicked {
				return act
			}
			rctx.recordHook(HookExecutionRecord{
				Hook:           core.H09OnResponseEnd,
				InstanceID:     stage.InstanceID,
				Action:         act.Kind,
				DurationMicros: time.Since(hSt).Microseconds(),
			})
			if verr := ValidateAction(core.H09OnResponseEnd, act, sctx.Committed()); verr != nil {
				return Reject(verr.WithRequestID(rctx.RequestID()))
			}
			if act.Kind == ActionReject || act.Kind == ActionCancel {
				return act
			}
			flushedAll = append(flushedAll, out...)
		}

		// Forward flushed events strictly to downstream stages (i+1 .. N-1).
		for _, ev := range flushedAll {
			act := p.PushEvent(sctx, ev, i+1)
			if act.Kind != ActionContinue {
				return act
			}
		}
	}

	// Run pure non-H08 H09 observers only after all stream stages finish cascading EOF.
	for _, obs := range p.h09Observers {
		if err := rctx.Context().Err(); err != nil {
			return Cancel("request canceled during H09 observer")
		}
		rctx.setCurrentHook(core.H09OnResponseEnd)
		for _, fn := range obs.h09 {
			hSt := time.Now()
			out, act, panicked := safeCallStreamEnd(fn, sctx, rctx.RequestID())
			if panicked {
				return act
			}
			rctx.recordHook(HookExecutionRecord{
				Hook:           core.H09OnResponseEnd,
				InstanceID:     obs.id,
				Action:         act.Kind,
				DurationMicros: time.Since(hSt).Microseconds(),
			})
			if verr := ValidateAction(core.H09OnResponseEnd, act, sctx.Committed()); verr != nil {
				return Reject(verr.WithRequestID(rctx.RequestID()))
			}
			if len(out) > 0 {
				return Reject(core.NewError(core.CodeIllegalAction, core.SourceKernel, fmt.Sprintf("H09-only observer %q cannot emit stream data", obs.id), false).WithRequestID(rctx.RequestID()))
			}
			if act.Kind != ActionContinue {
				return act
			}
		}
	}

	return Continue()
}

func (p *StreamProcessor) checkBufferBounds(sctx *StreamContext, count int, events []core.StreamEvent) *core.GatewayError {
	if count > sctx.MaxBufferEvents() {
		return core.NewError(core.CodeBodyTooLarge, core.SourceKernel, "H08 stream expansion exceeded max buffer events", false).WithRequestID(sctx.Request().RequestID())
	}
	bytesTotal := 0
	for _, ev := range events {
		bytesTotal += len(ev.Content) + len(ev.RawData)
	}
	if bytesTotal > sctx.MaxBufferBytes() {
		return core.NewError(core.CodeBodyTooLarge, core.SourceKernel, "H08 stream expansion exceeded max buffer bytes", false).WithRequestID(sctx.Request().RequestID())
	}
	return nil
}

func safeCallStreamData(fn OnResponseDataFunc, sctx *StreamContext, ev core.StreamEvent, reqID string) (out []core.StreamEvent, act Action, panicked bool) {
	defer func() {
		if rec := recover(); rec != nil {
			panicked = true
			act = Reject(core.NewError(core.CodeInternalError, core.SourceComponent, fmt.Sprintf("panic in H08 component: %v", rec), false).WithRequestID(reqID))
		}
	}()
	out, act = fn(sctx, ev)
	return out, act, false
}

func safeCallStreamEnd(fn OnResponseEndFunc, sctx *StreamContext, reqID string) (out []core.StreamEvent, act Action, panicked bool) {
	defer func() {
		if rec := recover(); rec != nil {
			panicked = true
			act = Reject(core.NewError(core.CodeInternalError, core.SourceComponent, fmt.Sprintf("panic in H09 component: %v", rec), false).WithRequestID(reqID))
		}
	}()
	out, act = fn(sctx)
	return out, act, false
}
