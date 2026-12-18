package provider

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/lelin1997/llm_gateway/internal/core"
)

// AnthropicProvider implements the non-OpenAI-compatible Anthropic Messages API (/v1/messages).
type AnthropicProvider struct {
	name string
	caps core.CapabilitySet
}

func NewAnthropicProvider(name string, caps *core.CapabilitySet) *AnthropicProvider {
	c := core.CapabilitySet{
		ToolCalls:         true,
		ParallelToolCalls: true,
		ToolCallDeltas:    true,
		StructuredOutput:  false, // Anthropic Messages API does not natively use OpenAI response_format json_schema
		Reasoning:         true,
		Multimodal:        true,
		UsageInStream:     true,
	}
	if caps != nil {
		c = *caps
	}
	if name == "" {
		name = "anthropic"
	}
	return &AnthropicProvider{name: name, caps: c}
}

func (p *AnthropicProvider) Name() string {
	return p.name
}

func (p *AnthropicProvider) Capabilities() core.CapabilitySet {
	return p.caps
}

func (p *AnthropicProvider) Prepare(_ context.Context, req *core.LogicalRequest, target core.Target) (*core.UpstreamRequest, error) {
	if req == nil {
		return nil, core.NewError(core.CodeInvalidRequest, core.SourceProvider, "logical request is nil", false)
	}
	if target.EndpointURL == "" {
		return nil, core.NewError(core.CodeTargetMissing, core.SourceProvider, "target endpoint url is empty", false)
	}

	if len(req.Tools) > 0 && !p.caps.ToolCalls {
		return nil, core.NewError(core.CodeUnsupportedCap, core.SourceProvider, "anthropic provider does not support tool_calls", false)
	}
	if req.ResponseFormat != nil && (req.ResponseFormat.Type == "json_schema" || req.ResponseFormat.Type == "json_object") && !p.caps.StructuredOutput {
		return nil, core.NewError(core.CodeUnsupportedCap, core.SourceProvider, "anthropic provider does not support OpenAI response_format", false)
	}

	var systemParts []string
	var antMessages []map[string]any

	for _, m := range req.Messages {
		switch m.Role {
		case "system":
			systemParts = append(systemParts, fmt.Sprintf("%v", m.Content))
		case "tool":
			antMessages = append(antMessages, map[string]any{
				"role": "user",
				"content": []map[string]any{
					{
						"type":        "tool_result",
						"tool_use_id": m.ToolCallID,
						"content":     fmt.Sprintf("%v", m.Content),
					},
				},
			})
		case "assistant":
			if len(m.ToolCalls) > 0 {
				var blocks []map[string]any
				if s, ok := m.Content.(string); ok && s != "" {
					blocks = append(blocks, map[string]any{"type": "text", "text": s})
				}
				for _, tc := range m.ToolCalls {
					var inputObj any = map[string]any{}
					if tc.Function.Arguments != "" {
						_ = json.Unmarshal([]byte(tc.Function.Arguments), &inputObj)
					}
					blocks = append(blocks, map[string]any{
						"type":  "tool_use",
						"id":    tc.ID,
						"name":  tc.Function.Name,
						"input": inputObj,
					})
				}
				antMessages = append(antMessages, map[string]any{"role": "assistant", "content": blocks})
			} else {
				antMessages = append(antMessages, map[string]any{"role": "assistant", "content": m.Content})
			}
		default:
			if _, isParts := m.Content.([]any); isParts && !p.caps.Multimodal {
				return nil, core.NewError(core.CodeUnsupportedCap, core.SourceProvider, "provider does not support multimodal parts", false)
			}
			antMessages = append(antMessages, map[string]any{"role": "user", "content": m.Content})
		}
	}

	maxTokens := req.MaxTokens
	if maxTokens <= 0 {
		maxTokens = 1024
	}
	payload := map[string]any{
		"model":      target.Model,
		"messages":   antMessages,
		"max_tokens": maxTokens,
		"stream":     req.Stream,
	}
	if len(systemParts) > 0 {
		payload["system"] = strings.Join(systemParts, "\n")
	}
	if req.Temperature != nil {
		payload["temperature"] = *req.Temperature
	}
	if len(req.Tools) > 0 {
		tools := make([]map[string]any, 0, len(req.Tools))
		for _, t := range req.Tools {
			tools = append(tools, map[string]any{
				"name":         t.Function["name"],
				"description":  t.Function["description"],
				"input_schema": t.Function["parameters"],
			})
		}
		payload["tools"] = tools
	}
	if thinking, ok := req.VendorExtensions["thinking"]; ok {
		if !p.caps.Reasoning {
			return nil, core.NewError(core.CodeUnsupportedCap, core.SourceProvider, "anthropic reasoning disabled", false)
		}
		payload["thinking"] = thinking
	}

	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, core.NewError(core.CodeInvalidRequest, core.SourceProvider, "failed to marshal Anthropic request", false).WithCause(err)
	}

	headers := make(http.Header)
	headers.Set("Content-Type", "application/json")
	headers.Set("anthropic-version", "2023-06-01")
	if req.Stream {
		headers.Set("Accept", "text/event-stream")
	}

	// Default Anthropic auth header is x-api-key (no Bearer prefix).
	if target.AuthHeader == "" {
		target.AuthHeader = "x-api-key"
		target.AuthPrefix = ""
	}

	return &core.UpstreamRequest{
		Method:  http.MethodPost,
		URL:     target.EndpointURL,
		Headers: headers,
		Body:    bodyBytes,
		Target:  target,
	}, nil
}

type anthropicMessageResp struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Content []struct {
		Type     string          `json:"type"`
		Text     string          `json:"text,omitempty"`
		Thinking string          `json:"thinking,omitempty"`
		ID       string          `json:"id,omitempty"`
		Name     string          `json:"name,omitempty"`
		Input    json.RawMessage `json:"input,omitempty"`
	} `json:"content"`
	StopReason string `json:"stop_reason"`
	Usage      struct {
		InputTokens              int `json:"input_tokens"`
		OutputTokens             int `json:"output_tokens"`
		CacheReadInputTokens     int `json:"cache_read_input_tokens"`
		CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
	} `json:"usage"`
}

func (p *AnthropicProvider) ParseResponse(statusCode int, headers http.Header, body []byte) (*core.LogicalResponse, error) {
	if statusCode < 200 || statusCode >= 300 {
		return nil, p.MapError(statusCode, body, "")
	}
	var parsed anthropicMessageResp
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, core.NewError(core.CodeUpstreamError, core.SourceProvider, "invalid Anthropic JSON response", false).WithCause(err)
	}
	res := &core.LogicalResponse{
		StatusCode:   statusCode,
		Headers:      headers.Clone(),
		Model:        parsed.Model,
		FinishReason: mapAnthropicStopReason(parsed.StopReason),
		Usage: core.Usage{
			PromptTokens:     parsed.Usage.InputTokens,
			CompletionTokens: parsed.Usage.OutputTokens,
			TotalTokens:      parsed.Usage.InputTokens + parsed.Usage.OutputTokens,
			CachedTokens:     parsed.Usage.CacheReadInputTokens,
		},
		RawBody: append([]byte(nil), body...),
	}
	var textParts []string
	var thinkingParts []string
	toolIdx := 0
	for _, blk := range parsed.Content {
		switch blk.Type {
		case "text":
			textParts = append(textParts, blk.Text)
		case "thinking":
			thinkingParts = append(thinkingParts, blk.Thinking)
		case "tool_use":
			res.ToolCalls = append(res.ToolCalls, core.ToolCallDelta{
				Index:          toolIdx,
				ID:             blk.ID,
				Type:           "function",
				Name:           blk.Name,
				ArgumentsDelta: string(blk.Input),
			})
			toolIdx++
		}
	}
	res.Content = strings.Join(textParts, "")
	res.Reasoning = strings.Join(thinkingParts, "")
	return res, nil
}

func (p *AnthropicProvider) ParseStream(ctx context.Context, r io.Reader, onEvent func(core.StreamEvent) error) error {
	br := bufio.NewReaderSize(r, 32*1024)
	var dataLines []string
	var eventName string
	totalBuffered := 0

	var curModel, curID string
	var promptTokens, cachedTokens int
	blockToolIdx := make(map[int]int)
	nextToolIdx := 0

	flushEvent := func() error {
		if len(dataLines) == 0 {
			eventName = ""
			return nil
		}
		joined := strings.Join(dataLines, "\n")
		evType := eventName
		dataLines = dataLines[:0]
		eventName = ""
		totalBuffered = 0

		switch evType {
		case "ping":
			return nil
		case "message_start":
			var msg struct {
				Message struct {
					ID    string `json:"id"`
					Model string `json:"model"`
					Usage struct {
						InputTokens          int `json:"input_tokens"`
						CacheReadInputTokens int `json:"cache_read_input_tokens"`
					} `json:"usage"`
				} `json:"message"`
			}
			if err := json.Unmarshal([]byte(joined), &msg); err != nil {
				return core.NewError(core.CodeUpstreamError, core.SourceProvider, "malformed Anthropic message_start", false).WithCause(err)
			}
			curModel = msg.Message.Model
			curID = msg.Message.ID
			promptTokens = msg.Message.Usage.InputTokens
			cachedTokens = msg.Message.Usage.CacheReadInputTokens
			return nil

		case "content_block_start":
			var blk struct {
				Index        int `json:"index"`
				ContentBlock struct {
					Type string `json:"type"`
					ID   string `json:"id"`
					Name string `json:"name"`
				} `json:"content_block"`
			}
			if err := json.Unmarshal([]byte(joined), &blk); err != nil {
				return core.NewError(core.CodeUpstreamError, core.SourceProvider, "malformed Anthropic content_block_start", false).WithCause(err)
			}
			if blk.ContentBlock.Type == "tool_use" {
				tIdx := nextToolIdx
				nextToolIdx++
				blockToolIdx[blk.Index] = tIdx
				return onEvent(core.StreamEvent{
					EventType: "tool_delta",
					ID:        curID,
					Model:     curModel,
					ToolDeltas: []core.ToolCallDelta{{
						Index: tIdx,
						ID:    blk.ContentBlock.ID,
						Type:  "function",
						Name:  blk.ContentBlock.Name,
					}},
					RawData: []byte(joined),
				})
			}
			return nil

		case "content_block_delta":
			var d struct {
				Index int `json:"index"`
				Delta struct {
					Type        string `json:"type"`
					Text        string `json:"text,omitempty"`
					Thinking    string `json:"thinking,omitempty"`
					PartialJSON string `json:"partial_json,omitempty"`
				} `json:"delta"`
			}
			if err := json.Unmarshal([]byte(joined), &d); err != nil {
				return core.NewError(core.CodeUpstreamError, core.SourceProvider, "malformed Anthropic content_block_delta", false).WithCause(err)
			}
			ev := core.StreamEvent{
				EventType: "delta",
				ID:        curID,
				Model:     curModel,
				RawData:   []byte(joined),
			}
			switch d.Delta.Type {
			case "text_delta":
				ev.Content = d.Delta.Text
			case "thinking_delta":
				ev.Reasoning = d.Delta.Thinking
			case "input_json_delta":
				ev.EventType = "tool_delta"
				ev.ToolDeltas = []core.ToolCallDelta{{
					Index:          blockToolIdx[d.Index],
					ArgumentsDelta: d.Delta.PartialJSON,
				}}
			}
			return onEvent(ev)

		case "message_delta":
			var md struct {
				Delta struct {
					StopReason string `json:"stop_reason"`
				} `json:"delta"`
				Usage struct {
					OutputTokens int `json:"output_tokens"`
				} `json:"usage"`
			}
			if err := json.Unmarshal([]byte(joined), &md); err != nil {
				return core.NewError(core.CodeUpstreamError, core.SourceProvider, "malformed Anthropic message_delta", false).WithCause(err)
			}
			u := &core.Usage{
				PromptTokens:     promptTokens,
				CompletionTokens: md.Usage.OutputTokens,
				TotalTokens:      promptTokens + md.Usage.OutputTokens,
				CachedTokens:     cachedTokens,
			}
			return onEvent(core.StreamEvent{
				EventType:    "usage",
				ID:           curID,
				Model:        curModel,
				FinishReason: mapAnthropicStopReason(md.Delta.StopReason),
				Usage:        u,
				RawData:      []byte(joined),
			})

		case "message_stop":
			return onEvent(core.StreamEvent{
				EventType: "done",
				ID:        curID,
				Model:     curModel,
				RawData:   []byte("[DONE]"),
			})

		case "error":
			return core.NewError(core.CodeUpstreamError, core.SourceUpstream, core.RedactSecrets(joined), true)
		}
		return nil
	}

	for {
		if err := ctx.Err(); err != nil {
			return core.NewError(core.CodeRequestCanceled, core.SourceClient, "stream canceled", false).WithCause(err)
		}
		lineBytes, err := readBoundedLine(br, MaxSSEEventBytes)
		if err != nil {
			if errors.Is(err, errLineTooLong) {
				return core.NewError(core.CodeUpstreamError, core.SourceProvider, "Anthropic SSE event exceeded size bound", false)
			}
			if errors.Is(err, io.EOF) {
				if len(dataLines) > 0 {
					if ferr := flushEvent(); ferr != nil {
						return ferr
					}
				}
				return nil
			}
			if ctx.Err() != nil {
				return core.NewError(core.CodeRequestCanceled, core.SourceClient, "stream canceled", false).WithCause(ctx.Err())
			}
			return core.NewError(core.CodeUpstreamError, core.SourceUpstream, "error reading Anthropic SSE stream", true).WithCause(err)
		}

		line := strings.TrimRight(string(lineBytes), "\r\n")
		if line == "" {
			if ferr := flushEvent(); ferr != nil {
				return ferr
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		totalBuffered += len(line)
		if totalBuffered > MaxSSEEventBytes {
			return core.NewError(core.CodeUpstreamError, core.SourceProvider, "Anthropic SSE multi-line event exceeded size bound", false)
		}
		if strings.HasPrefix(line, "event:") {
			eventName = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		} else if strings.HasPrefix(line, "data:") {
			dataLines = append(dataLines, strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
		}
	}
}

func (p *AnthropicProvider) MapError(statusCode int, body []byte, reqID string) *core.GatewayError {
	msg := fmt.Sprintf("Anthropic upstream returned HTTP %d", statusCode)
	var parsed struct {
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if len(body) > 0 && json.Unmarshal(body, &parsed) == nil && parsed.Error.Message != "" {
		msg = core.RedactSecrets(parsed.Error.Message)
	}
	code := core.CodeUpstreamError
	retryable := false
	switch statusCode {
	case http.StatusTooManyRequests:
		code = core.CodeRateLimited
		retryable = true
	case 529, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout, http.StatusInternalServerError:
		code = core.CodeUpstreamError
		retryable = true
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		code = core.CodeInvalidRequest
	}
	return core.NewError(code, core.SourceUpstream, msg, retryable).WithRequestID(reqID)
}

func mapAnthropicStopReason(reason string) string {
	switch reason {
	case "end_turn", "stop_sequence":
		return "stop"
	case "tool_use":
		return "tool_calls"
	case "max_tokens":
		return "length"
	default:
		return reason
	}
}
