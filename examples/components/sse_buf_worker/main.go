package main

import (
	"strings"

	sdk "llm-gateway/pkg/componentsdk"
)

type sseBufWorker struct {
	instanceID  string
	bufferChars int
	replaceFrom string
	replaceTo   string
	suffixOnEOF string
	blockText   string
}

func (s *sseBufWorker) Register(r sdk.Registrar) {
	r.OnResponseDataWith(func(ctx *sdk.HookContext, ev sdk.StreamEvent) ([]sdk.StreamEvent, sdk.Action) {
		if ev.EventType == "done" {
			return []sdk.StreamEvent{ev}, sdk.Continue()
		}
		bufStr := ""
		if v, ok := ctx.GetStreamState("buf"); ok {
			bufStr, _ = v.(string)
		}
		bufStr += ev.Content
		if s.blockText != "" && strings.Contains(bufStr, s.blockText) {
			return nil, sdk.Reject("POLICY_VIOLATION", "stream blocked by sse_buf_worker: "+s.blockText, false)
		}
		if s.replaceFrom != "" {
			bufStr = strings.ReplaceAll(bufStr, s.replaceFrom, s.replaceTo)
		}
		if len(bufStr) < s.bufferChars {
			ctx.SetStreamState("buf", bufStr)
			return nil, sdk.Continue()
		}
		ctx.SetStreamState("buf", "")
		outEv := ev
		outEv.Content = bufStr
		return []sdk.StreamEvent{outEv}, sdk.Continue()
	}, sdk.WithFields(sdk.FieldResponseEventMeta, sdk.FieldResponseEventRaw))

	r.OnResponseEndWith(func(ctx *sdk.HookContext) ([]sdk.StreamEvent, sdk.Action) {
		bufStr := ""
		if v, ok := ctx.GetStreamState("buf"); ok {
			bufStr, _ = v.(string)
		}
		ctx.SetStreamState("buf", "")
		if s.blockText != "" && strings.Contains(bufStr, s.blockText) {
			return nil, sdk.Reject("POLICY_VIOLATION", "EOF flush blocked by sse_buf_worker", false)
		}
		finalContent := bufStr + s.suffixOnEOF
		if finalContent == "" {
			return nil, sdk.Continue()
		}
		return []sdk.StreamEvent{{
			EventType: "delta",
			Content:   finalContent,
		}}, sdk.Continue()
	})
}

func main() {
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"buffer_chars":  map[string]any{"type": "integer", "title": "缓冲字符阈值", "minimum": 1, "default": 6},
			"replace_from":  map[string]any{"type": "string", "title": "替换源文本", "default": ""},
			"replace_to":    map[string]any{"type": "string", "title": "替换目标文本", "default": ""},
			"suffix_on_eof": map[string]any{"type": "string", "title": "EOF 追加后缀", "default": ""},
			"block_text":    map[string]any{"type": "string", "title": "阻断文本", "default": ""},
		},
		"additionalProperties": false,
	}

	sdk.Serve(sdk.ComponentSpec{
		ID:          "sse_buf_worker",
		Version:     "1.0.0",
		Description: "Streaming SSE buffering and cascading H08/H09 EOF filter Worker",
		Schema:      schema,
		Factory: func(instanceID string, cfg map[string]any) (sdk.Component, error) {
			bufChars := 6
			switch v := cfg["buffer_chars"].(type) {
			case int:
				bufChars = v
			case float64:
				bufChars = int(v)
			}
			rf, _ := cfg["replace_from"].(string)
			rt, _ := cfg["replace_to"].(string)
			suf, _ := cfg["suffix_on_eof"].(string)
			bt, _ := cfg["block_text"].(string)
			return &sseBufWorker{
				instanceID:  instanceID,
				bufferChars: bufChars,
				replaceFrom: rf,
				replaceTo:   rt,
				suffixOnEOF: suf,
				blockText:   bt,
			}, nil
		},
	})
}
