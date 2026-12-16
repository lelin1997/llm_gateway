package core

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"sort"
	"strings"
)

// HookID identifies each of the 11 frozen Kernel Hooks.
type HookID string

const (
	H01OnRequestHeaders      HookID = "H01"
	H02OnRequestReady        HookID = "H02"
	H03BeforeUpstreamAttempt HookID = "H03"
	H11OnUpstreamRequestReady HookID = "H11"
	H04OnUpstreamHeaders     HookID = "H04"
	H05OnUpstreamData        HookID = "H05"
	H06OnUpstreamAttemptEnd  HookID = "H06"
	H07OnResponseHeaders     HookID = "H07"
	H08OnResponseData        HookID = "H08"
	H09OnResponseEnd         HookID = "H09"
	H10OnRequestComplete     HookID = "H10"
)

// AllHooks lists all 11 Hooks in canonical documentation order.
var AllHooks = []HookID{
	H01OnRequestHeaders,
	H02OnRequestReady,
	H03BeforeUpstreamAttempt,
	H11OnUpstreamRequestReady,
	H04OnUpstreamHeaders,
	H05OnUpstreamData,
	H06OnUpstreamAttemptEnd,
	H07OnResponseHeaders,
	H08OnResponseData,
	H09OnResponseEnd,
	H10OnRequestComplete,
}

// Role represents RBAC roles.
type Role string

const (
	RolePlatformAdmin Role = "platform_admin"
	RoleTenantAdmin   Role = "tenant_admin"
	RoleCaller        Role = "caller"
)

// Identity is the trusted, immutable identity bound by Kernel before tenant hooks run.
type Identity struct {
	TenantID          string
	SubjectID         string
	APIKeyID          string
	Role              Role
	GroupIDs          []string
	DefaultPipelineID string
	AllowedPipelines  []string
	AllowedModels     []string
	AllowedChannels   []string
}

// Clone returns a deep copy of Identity so components cannot mutate Kernel state via slices.
func (id Identity) Clone() Identity {
	id.GroupIDs = append([]string(nil), id.GroupIDs...)
	id.AllowedPipelines = append([]string(nil), id.AllowedPipelines...)
	id.AllowedModels = append([]string(nil), id.AllowedModels...)
	id.AllowedChannels = append([]string(nil), id.AllowedChannels...)
	return id
}

// AllowsPipeline reports whether the identity is authorized to use the given pipeline.
func (id Identity) AllowsPipeline(pipelineID string) bool {
	return containsString(id.AllowedPipelines, pipelineID)
}

// AllowsModel reports whether the identity is authorized to access the given model.
func (id Identity) AllowsModel(model string) bool {
	return containsString(id.AllowedModels, model)
}

// AllowsChannel reports whether the identity is authorized to access the given channel.
func (id Identity) AllowsChannel(channel string) bool {
	return containsString(id.AllowedChannels, channel)
}

func containsString(list []string, target string) bool {
	for _, item := range list {
		if item == "*" || item == target {
			return true
		}
	}
	return false
}

// CapabilitySet declares supported provider capabilities.
type CapabilitySet struct {
	ToolCalls         bool `json:"tool_calls"`
	ParallelToolCalls bool `json:"parallel_tool_calls"`
	ToolCallDeltas    bool `json:"tool_call_deltas"`
	StructuredOutput  bool `json:"structured_output"`
	Reasoning         bool `json:"reasoning"`
	Multimodal        bool `json:"multimodal"`
	UsageInStream     bool `json:"usage_in_stream"`
}

// Message represents a chat message in the logical request.
type Message struct {
	Role       string         `json:"role"`
	Content    any            `json:"content"`
	Name       string         `json:"name,omitempty"`
	ToolCallID string         `json:"tool_call_id,omitempty"`
	ToolCalls  []MessageTool  `json:"tool_calls,omitempty"`
}

// MessageTool represents an assistant tool call inside message history.
type MessageTool struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

// ToolDef represents a tool schema definition.
type ToolDef struct {
	Type     string         `json:"type"`
	Function map[string]any `json:"function"`
}

// ResponseFormat represents structured output constraints.
type ResponseFormat struct {
	Type       string         `json:"type"`
	JSONSchema map[string]any `json:"json_schema,omitempty"`
}

// LogicalRequest is the parsed, bounded client request.
type LogicalRequest struct {
	Model            string          `json:"model"`
	Messages         []Message       `json:"messages"`
	Stream           bool            `json:"stream,omitempty"`
	MaxTokens        int             `json:"max_tokens,omitempty"`
	Temperature      *float64        `json:"temperature,omitempty"`
	Tools            []ToolDef       `json:"tools,omitempty"`
	ParallelToolCalls *bool          `json:"parallel_tool_calls,omitempty"`
	ResponseFormat   *ResponseFormat `json:"response_format,omitempty"`
	VendorExtensions map[string]any  `json:"vendor_extensions,omitempty"`
	Extra            map[string]any  `json:"extra,omitempty"`
	RawSizeBytes     int             `json:"-"`
}

// Clone returns a deep copy of LogicalRequest.
func (r *LogicalRequest) Clone() *LogicalRequest {
	if r == nil {
		return nil
	}
	b, err := json.Marshal(r)
	if err != nil {
		cp := *r
		return &cp
	}
	var cp LogicalRequest
	if err := json.Unmarshal(b, &cp); err != nil {
		shallow := *r
		return &shallow
	}
	cp.RawSizeBytes = r.RawSizeBytes
	return &cp
}

// ContentHash computes a stable SHA-256 hash of the logical request content.
func (r *LogicalRequest) ContentHash() string {
	if r == nil {
		return ""
	}
	b, _ := json.Marshal(r)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// Target represents the selected upstream routing target (with opaque CredentialRef only).
type Target struct {
	LogicalModel           string `json:"logical_model"`
	Model                  string `json:"model"`
	Channel                string `json:"channel"`
	Provider               string `json:"provider"`
	EndpointURL            string `json:"endpoint_url"`
	AllowPrivateAuthorized bool   `json:"allow_private_authorized,omitempty"`
	CredentialRef          string `json:"credential_ref"`
	AuthHeader             string `json:"auth_header,omitempty"`
	AuthPrefix             string `json:"auth_prefix,omitempty"`
}

// UpstreamRequest is the provider-prepared native outbound request before signing.
type UpstreamRequest struct {
	Method  string      `json:"method"`
	URL     string      `json:"url"`
	Headers http.Header `json:"headers"`
	Body    []byte      `json:"body"`
	Target  Target      `json:"target"`
}

// Clone returns a deep copy of UpstreamRequest.
func (u *UpstreamRequest) Clone() *UpstreamRequest {
	if u == nil {
		return nil
	}
	cp := *u
	cp.Headers = u.Headers.Clone()
	cp.Body = append([]byte(nil), u.Body...)
	return &cp
}

// Digest computes a SHA-256 digest over method, URL, canonical headers, and body.
func (u *UpstreamRequest) Digest() string {
	if u == nil {
		return ""
	}
	h := sha256.New()
	h.Write([]byte(u.Method))
	h.Write([]byte{0})
	h.Write([]byte(u.URL))
	h.Write([]byte{0})
	h.Write([]byte(u.Target.Channel))
	h.Write([]byte{0})
	h.Write([]byte(u.Target.Model))
	h.Write([]byte{0})
	keys := make([]string, 0, len(u.Headers))
	for k := range u.Headers {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		h.Write([]byte(strings.ToLower(k)))
		h.Write([]byte{':'})
		vals := append([]string(nil), u.Headers[k]...)
		sort.Strings(vals)
		for _, v := range vals {
			h.Write([]byte(v))
			h.Write([]byte{';'})
		}
		h.Write([]byte{0})
	}
	h.Write(u.Body)
	return hex.EncodeToString(h.Sum(nil))
}

// Usage tracks token accounting.
type Usage struct {
	PromptTokens     int  `json:"prompt_tokens"`
	CompletionTokens int  `json:"completion_tokens"`
	TotalTokens      int  `json:"total_tokens"`
	CachedTokens     int  `json:"cached_tokens,omitempty"`
	Estimated        bool `json:"estimated,omitempty"`
	Unknown          bool `json:"unknown,omitempty"`
}

// ToolCallDelta represents an incremental or complete tool call payload.
type ToolCallDelta struct {
	Index          int    `json:"index"`
	ID             string `json:"id,omitempty"`
	Type           string `json:"type,omitempty"`
	Name           string `json:"name,omitempty"`
	ArgumentsDelta string `json:"arguments_delta,omitempty"`
}

// StreamEvent represents one parsed logical SSE event.
type StreamEvent struct {
	EventType    string          `json:"event_type"` // delta, tool_delta, usage, done, error
	ID           string          `json:"id,omitempty"`
	Model        string          `json:"model,omitempty"`
	Content      string          `json:"content,omitempty"`
	Reasoning    string          `json:"reasoning,omitempty"`
	ToolDeltas   []ToolCallDelta `json:"tool_deltas,omitempty"`
	FinishReason string          `json:"finish_reason,omitempty"`
	Usage        *Usage          `json:"usage,omitempty"`
	RawData      []byte          `json:"raw_data,omitempty"`
	Meta         map[string]any  `json:"meta,omitempty"`
}

// Clone returns a deep copy of StreamEvent.
func (e StreamEvent) Clone() StreamEvent {
	cp := e
	cp.ToolDeltas = append([]ToolCallDelta(nil), e.ToolDeltas...)
	cp.RawData = append([]byte(nil), e.RawData...)
	if e.Usage != nil {
		u := *e.Usage
		cp.Usage = &u
	}
	if e.Meta != nil {
		cp.Meta = make(map[string]any, len(e.Meta))
		for k, v := range e.Meta {
			cp.Meta[k] = v
		}
	}
	return cp
}

// LogicalResponse represents a complete non-streaming response (or local RespondLocal payload).
type LogicalResponse struct {
	StatusCode   int             `json:"status_code"`
	Headers      http.Header     `json:"headers,omitempty"`
	Model        string          `json:"model"`
	Content      string          `json:"content"`
	Reasoning    string          `json:"reasoning,omitempty"`
	ToolCalls    []ToolCallDelta `json:"tool_calls,omitempty"`
	FinishReason string          `json:"finish_reason"`
	Usage        Usage           `json:"usage"`
	RawBody      []byte          `json:"-"`
}

// Clone returns a deep copy of LogicalResponse.
func (r *LogicalResponse) Clone() *LogicalResponse {
	if r == nil {
		return nil
	}
	cp := *r
	if r.Headers != nil {
		cp.Headers = r.Headers.Clone()
	}
	cp.ToolCalls = append([]ToolCallDelta(nil), r.ToolCalls...)
	cp.RawBody = append([]byte(nil), r.RawBody...)
	return &cp
}

// AttemptOutcome records the exact termination state of an upstream attempt.
type AttemptOutcome string

const (
	AttemptSuccess  AttemptOutcome = "success"
	AttemptFailed   AttemptOutcome = "failed"
	AttemptCanceled AttemptOutcome = "canceled"
	AttemptNotSent  AttemptOutcome = "not_sent"
)

// ModelCatalogEntry defines a reusable global model->channel->endpoint route shared across Pipelines
// (or optionally restricted to specific Pipeline IDs).
type ModelCatalogEntry struct {
	ID              string   `json:"id,omitempty"`
	LogicalModel    string   `json:"logical_model"`
	Model           string   `json:"model"`
	Channel         string   `json:"channel"`
	Provider        string   `json:"provider"`
	EndpointURL     string   `json:"endpoint_url"`
	CredentialRef   string   `json:"credential_ref"`
	AuthHeader      string   `json:"auth_header,omitempty"`
	AuthPrefix      string   `json:"auth_prefix,omitempty"`
	AllowPrivate    bool     `json:"allow_private"`
	Priority        int      `json:"priority"`
	Weight          int      `json:"weight"`
	CostPer1KTokens float64  `json:"cost_per_1k_tokens"`
	Pipelines       []string `json:"pipelines,omitempty"`
}
