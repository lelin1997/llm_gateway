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

// OpenAIProvider implements the OpenAI-compatible Chat Completions protocol (/v1/chat/completions).
type OpenAIProvider struct {
	name string
	caps core.CapabilitySet
}

func NewOpenAIProvider(name string, caps *core.CapabilitySet) *OpenAIProvider {
	c := core.CapabilitySet{
		ToolCalls:         true,
		ParallelToolCalls: true,
		ToolCallDeltas:    true,
		StructuredOutput:  true,
		Reasoning:         true,
		Multimodal:        true,
		UsageInStream:     true,
	}
	if caps != nil {
		c = *caps
	}
	if name == "" {
		name = "openai"
	}
	return &OpenAIProvider{name: name, caps: c}
}

func (p *OpenAIProvider) Name() string {
	return p.name
}

func (p *OpenAIProvider) Capabilities() core.CapabilitySet {
	return p.caps
}

func (p *OpenAIProvider) Prepare(_ context.Context, req *core.LogicalRequest, target core.Target) (*core.UpstreamRequest, error) {
	if req == nil {
		return nil, core.NewError(core.CodeInvalidRequest, core.SourceProvider, "logical request is nil", false)
	}
	if target.EndpointURL == "" {
		return nil, core.NewError(core.CodeTargetMissing, core.SourceProvider, "target endpoint url is empty", false)
	}

	// Explicit capability checks: reject unsupported capabilities rather than silently dropping.
	if len(req.Tools) > 0 && !p.caps.ToolCalls {
		return nil, core.NewError(core.CodeUnsupportedCap, core.SourceProvider, "provider does not support tool_calls", false)
	}
	if req.ParallelToolCalls != nil && *req.ParallelToolCalls && !p.caps.ParallelToolCalls {
		return nil, core.NewError(core.CodeUnsupportedCap, core.SourceProvider, "provider does not support parallel_tool_calls", false)
	}
	if req.ResponseFormat != nil && (req.ResponseFormat.Type == "json_schema" || req.ResponseFormat.Type == "json_object") && !p.caps.StructuredOutput {
		return nil, core.NewError(core.CodeUnsupportedCap, core.SourceProvider, "provider does not support structured_output", false)
	}
	for _, msg := range req.Messages {
		if _, isParts := msg.Content.([]any); isParts && !p.caps.Multimodal {
			return nil, core.NewError(core.CodeUnsupportedCap, core.SourceProvider, "provider does not support multimodal content", false)
		}
	}

	bodyPayload := map[string]any{
		"model":    target.Model,
		"messages": req.Messages,
		"stream":   req.Stream,
	}
	if req.Stream && p.caps.UsageInStream {
		bodyPayload["stream_options"] = map[string]any{"include_usage": true}
	}
	if req.MaxTokens > 0 {
		bodyPayload["max_tokens"] = req.MaxTokens
	}
	if req.Temperature != nil {
		bodyPayload["temperature"] = *req.Temperature
	}
	if len(req.Tools) > 0 {
		bodyPayload["tools"] = req.Tools
	}
	if req.ParallelToolCalls != nil {
		bodyPayload["parallel_tool_calls"] = *req.ParallelToolCalls
	}
	if req.ResponseFormat != nil {
		bodyPayload["response_format"] = req.ResponseFormat
	}
	// Controlled vendor extensions allowlist
	for k, v := range req.VendorExtensions {
		switch k {
		case "top_p", "seed", "stop", "presence_penalty", "frequency_penalty", "reasoning_effort":
			bodyPayload[k] = v
		}
	}

	bodyBytes, err := json.Marshal(bodyPayload)
	if err != nil {
		return nil, core.NewError(core.CodeInvalidRequest, core.SourceProvider, "failed to marshal OpenAI request", false).WithCause(err)
	}

	headers := make(http.Header)
	headers.Set("Content-Type", "application/json")
	if req.Stream {
		headers.Set("Accept", "text/event-stream")
	}

	return &core.UpstreamRequest{
		Method:  http.MethodPost,
		URL:     target.EndpointURL,
		Headers: headers,
		Body:    bodyBytes,
		Target:  target,
	}, nil
}

type openAICompletionPayload struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Choices []struct {
		Index   int `json:"index"`
		Message struct {
			Role      string `json:"role"`
			Content   string `json:"content"`
			Reasoning string `json:"reasoning_content,omitempty"`
			ToolCalls []struct {
				ID       string `json:"id"`
				Type     string `json:"type"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls,omitempty"`
		} `json:"message"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage openAIUsagePayload `json:"usage"`
}

type openAIUsagePayload struct {
	PromptTokens        int `json:"prompt_tokens"`
	CompletionTokens    int `json:"completion_tokens"`
	TotalTokens         int `json:"total_tokens"`
	PromptTokensDetails *struct {
		CachedTokens int `json:"cached_tokens"`
	} `json:"prompt_tokens_details,omitempty"`
	CachedTokens int `json:"cached_tokens,omitempty"`
}

func (u openAIUsagePayload) toCoreUsage() core.Usage {
	cached := u.CachedTokens
	if u.PromptTokensDetails != nil && u.PromptTokensDetails.CachedTokens > 0 {
		cached = u.PromptTokensDetails.CachedTokens
	}
	return core.Usage{
		PromptTokens:     u.PromptTokens,
		CompletionTokens: u.CompletionTokens,
		TotalTokens:      u.TotalTokens,
		CachedTokens:     cached,
	}
}

func (p *OpenAIProvider) ParseResponse(statusCode int, headers http.Header, body []byte) (*core.LogicalResponse, error) {
	if statusCode < 200 || statusCode >= 300 {
		return nil, p.MapError(statusCode, body, "")
	}
	var parsed openAICompletionPayload
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, core.NewError(core.CodeUpstreamError, core.SourceProvider, "invalid OpenAI JSON response", false).WithCause(err)
	}
	res := &core.LogicalResponse{
		StatusCode: statusCode,
		Headers:    headers.Clone(),
		Model:      parsed.Model,
		Usage:      parsed.Usage.toCoreUsage(),
		RawBody:    append([]byte(nil), body...),
	}
	if len(parsed.Choices) > 0 {
		ch := parsed.Choices[0]
		res.Content = ch.Message.Content
		res.Reasoning = ch.Message.Reasoning
		res.FinishReason = ch.FinishReason
		for idx, tc := range ch.Message.ToolCalls {
			res.ToolCalls = append(res.ToolCalls, core.ToolCallDelta{
				Index:          idx,
				ID:             tc.ID,
				Type:           tc.Type,
				Name:           tc.Function.Name,
				ArgumentsDelta: tc.Function.Arguments,
			})
		}
	}
	return res, nil
}

type openAIStreamPayload struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Choices []struct {
		Index int `json:"index"`
		Delta struct {
			Content   string `json:"content,omitempty"`
			Reasoning string `json:"reasoning_content,omitempty"`
			ToolCalls []struct {
				Index    int    `json:"index"`
				ID       string `json:"id,omitempty"`
				Type     string `json:"type,omitempty"`
				Function struct {
					Name      string `json:"name,omitempty"`
					Arguments string `json:"arguments,omitempty"`
				} `json:"function,omitempty"`
			} `json:"tool_calls,omitempty"`
		} `json:"delta"`
		FinishReason *string `json:"finish_reason"`
	} `json:"choices"`
	Usage *openAIUsagePayload `json:"usage,omitempty"`
}

func (p *OpenAIProvider) ParseStream(ctx context.Context, r io.Reader, onEvent func(core.StreamEvent) error) error {
	br := bufio.NewReaderSize(r, 32*1024)
	var dataLines []string
	var eventName string
	var eventID string
	totalBuffered := 0

	flushEvent := func() error {
		if len(dataLines) == 0 {
			eventName = ""
			eventID = ""
			return nil
		}
		joined := strings.Join(dataLines, "\n")
		dataLines = dataLines[:0]
		defer func() {
			eventName = ""
			eventID = ""
			totalBuffered = 0
		}()

		if strings.TrimSpace(joined) == "[DONE]" {
			return onEvent(core.StreamEvent{
				EventType: "done",
				ID:        eventID,
				RawData:   []byte("[DONE]"),
			})
		}

		var chunk openAIStreamPayload
		if err := json.Unmarshal([]byte(joined), &chunk); err != nil {
			return core.NewError(core.CodeUpstreamError, core.SourceProvider, "malformed OpenAI SSE JSON payload", false).WithCause(err)
		}

		ev := core.StreamEvent{
			EventType: "delta",
			ID:        chunk.ID,
			Model:     chunk.Model,
			RawData:   []byte(joined),
		}
		if eventID != "" {
			ev.ID = eventID
		}
		if eventName == "error" {
			ev.EventType = "error"
		}
		if chunk.Usage != nil {
			u := chunk.Usage.toCoreUsage()
			ev.Usage = &u
			if len(chunk.Choices) == 0 {
				ev.EventType = "usage"
			}
		}
		if len(chunk.Choices) > 0 {
			ch := chunk.Choices[0]
			ev.Content = ch.Delta.Content
			ev.Reasoning = ch.Delta.Reasoning
			if ch.FinishReason != nil {
				ev.FinishReason = *ch.FinishReason
			}
			for _, tc := range ch.Delta.ToolCalls {
				ev.ToolDeltas = append(ev.ToolDeltas, core.ToolCallDelta{
					Index:          tc.Index,
					ID:             tc.ID,
					Type:           tc.Type,
					Name:           tc.Function.Name,
					ArgumentsDelta: tc.Function.Arguments,
				})
			}
			if len(ev.ToolDeltas) > 0 && ev.Content == "" {
				ev.EventType = "tool_delta"
			}
		}
		return onEvent(ev)
	}

	for {
		if err := ctx.Err(); err != nil {
			return core.NewError(core.CodeRequestCanceled, core.SourceClient, "stream canceled", false).WithCause(err)
		}

		lineBytes, err := readBoundedLine(br, MaxSSEEventBytes)
		if err != nil {
			if errors.Is(err, errLineTooLong) {
				return core.NewError(core.CodeUpstreamError, core.SourceProvider, "SSE event exceeded bounded size limit", false)
			}
			if errors.Is(err, io.EOF) {
				if len(lineBytes) > 0 {
					line := strings.TrimRight(string(lineBytes), "\r\n")
					if strings.HasPrefix(line, "data:") {
						dataLines = append(dataLines, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
					}
				}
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
			return core.NewError(core.CodeUpstreamError, core.SourceUpstream, "error reading OpenAI SSE stream", true).WithCause(err)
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
			return core.NewError(core.CodeUpstreamError, core.SourceProvider, "SSE multi-line event exceeded bounded size limit", false)
		}
		if strings.HasPrefix(line, "data:") {
			dataLines = append(dataLines, strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
		} else if strings.HasPrefix(line, "event:") {
			eventName = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		} else if strings.HasPrefix(line, "id:") {
			eventID = strings.TrimSpace(strings.TrimPrefix(line, "id:"))
		}
	}
}

func (p *OpenAIProvider) MapError(statusCode int, body []byte, reqID string) *core.GatewayError {
	msg := fmt.Sprintf("OpenAI upstream returned HTTP %d", statusCode)
	var parsed struct {
		Error struct {
			Message string `json:"message"`
			Code    string `json:"code"`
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
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout, http.StatusInternalServerError:
		code = core.CodeUpstreamError
		retryable = true
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		code = core.CodeInvalidRequest
	case http.StatusUnauthorized, http.StatusForbidden:
		code = core.CodeUpstreamError
	}
	return core.NewError(code, core.SourceUpstream, msg, retryable).WithRequestID(reqID)
}
