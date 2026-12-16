package components

import (
	"fmt"
	"strings"

	"llm-gateway/internal/core"
	"llm-gateway/internal/kernel"
)

const SSEBufferFilterType = "sse_buffer_filter"

// SSEBufferFilter buffers SSE events across H08 and flushes on batch or H09 EOF, supporting 0/1/N emission.
type SSEBufferFilter struct {
	id          string
	bufferSize  int
	splitFactor int
	tag         string
	blockWord   string
}

func SSEBufferFilterDescriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{
		Type:        SSEBufferFilterType,
		Version:     "1.0.0",
		Description: "Configurable SSE buffering & 0/1/N transform filter for H08/H09 validation",
		Schema: core.ConfigSchema{
			Fields: []core.FieldSchema{
				{Name: "buffer_size", Type: core.FieldInt, Default: 2, Min: core.PtrFloat64(1), Max: core.PtrFloat64(100), Description: "Number of events buffered before flushing"},
				{Name: "split_factor", Type: core.FieldInt, Default: 1, Min: core.PtrFloat64(1), Max: core.PtrFloat64(10), Description: "Number of output events emitted per input event"},
				{Name: "tag", Type: core.FieldString, Default: "", Description: "Optional tag appended to transformed event content"},
				{Name: "block_word", Type: core.FieldString, Default: "", Description: "Optional forbidden word rejected during H08/H09"},
			},
		},
		MountedHooks: []core.HookID{core.H08OnResponseData, core.H09OnResponseEnd},
	}
}

func NewSSEBufferFilter(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
	bs, _ := cfg["buffer_size"].(int)
	if bs <= 0 {
		bs = 2
	}
	sf, _ := cfg["split_factor"].(int)
	if sf <= 0 {
		sf = 1
	}
	tag, _ := cfg["tag"].(string)
	bw, _ := cfg["block_word"].(string)
	return &SSEBufferFilter{
		id:          id,
		bufferSize:  bs,
		splitFactor: sf,
		tag:         tag,
		blockWord:   bw,
	}, nil
}

func (f *SSEBufferFilter) Descriptor() core.ComponentDescriptor {
	return SSEBufferFilterDescriptor()
}

func (f *SSEBufferFilter) Register(r kernel.Registrar) {
	r.OnResponseData(f.onData)
	r.OnResponseEnd(f.onEnd)
}

func (f *SSEBufferFilter) onData(sctx *kernel.StreamContext, ev core.StreamEvent) ([]core.StreamEvent, kernel.Action) {
	if f.blockWord != "" && strings.Contains(strings.ToLower(ev.Content), strings.ToLower(f.blockWord)) {
		return nil, kernel.Reject(core.NewError(core.CodePolicyViolation, core.SourceComponent, fmt.Sprintf("sse filter %q blocked event content", f.id), false))
	}

	st := sctx.ComponentState(f.id)
	buf, _ := st["buf"].([]core.StreamEvent)
	buf = append(buf, ev)

	if len(buf) < f.bufferSize {
		st["buf"] = buf
		return nil, kernel.Continue() // 0 events emitted while buffering
	}

	out := f.transformBatch(buf)
	st["buf"] = []core.StreamEvent(nil)
	return out, kernel.Continue()
}

func (f *SSEBufferFilter) onEnd(sctx *kernel.StreamContext) ([]core.StreamEvent, kernel.Action) {
	st := sctx.ComponentState(f.id)
	buf, _ := st["buf"].([]core.StreamEvent)
	if len(buf) == 0 {
		return nil, kernel.Continue()
	}
	st["buf"] = []core.StreamEvent(nil)
	out := f.transformBatch(buf)
	for _, ev := range out {
		if f.blockWord != "" && strings.Contains(strings.ToLower(ev.Content), strings.ToLower(f.blockWord)) {
			return nil, kernel.Reject(core.NewError(core.CodePolicyViolation, core.SourceComponent, fmt.Sprintf("sse filter %q blocked event at EOF", f.id), false))
		}
	}
	return out, kernel.Continue()
}

func (f *SSEBufferFilter) transformBatch(buf []core.StreamEvent) []core.StreamEvent {
	out := make([]core.StreamEvent, 0, len(buf)*f.splitFactor)
	for _, ev := range buf {
		if f.splitFactor == 1 || ev.Content == "" {
			cp := ev.Clone()
			if f.tag != "" && cp.Content != "" {
				cp.Content = cp.Content + "[" + f.tag + "]"
			}
			out = append(out, cp)
			continue
		}
		for s := 0; s < f.splitFactor; s++ {
			cp := ev.Clone()
			if f.tag != "" {
				cp.Content = fmt.Sprintf("%s[%s#%d]", ev.Content, f.tag, s+1)
			} else {
				cp.Content = fmt.Sprintf("%s#%d", ev.Content, s+1)
			}
			if s < f.splitFactor-1 {
				cp.FinishReason = ""
			}
			out = append(out, cp)
		}
	}
	return out
}
