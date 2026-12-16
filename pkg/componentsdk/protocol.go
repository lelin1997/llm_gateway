package componentsdk

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
)

const (
	// SDKProtocolVersion is the frozen wire protocol version negotiated during Handshake.
	SDKProtocolVersion = "1"

	// MaxFramePayloadBytes caps any single IPC frame at 4 MiB to prevent unbounded memory growth.
	MaxFramePayloadBytes = 4 << 20

	frameHeaderSize = 16
	frameMagic0     = 'L'
	frameMagic1     = 'G'
	wireVersion1    = 1
)

// FrameType identifies multiplexed binary frames on the UDS connection.
type FrameType uint8

const (
	FrameHandshakeReq  FrameType = 1
	FrameHandshakeResp FrameType = 2
	FrameHealthReq     FrameType = 3
	FrameHealthResp    FrameType = 4
	FrameConfigureReq  FrameType = 5
	FrameConfigureResp FrameType = 6
	FrameReleaseReq    FrameType = 7
	FrameReleaseResp   FrameType = 8
	FrameHookReq       FrameType = 9
	FrameHookResp      FrameType = 10
	FrameCancel        FrameType = 11
	FrameServiceReq    FrameType = 12
	FrameServiceResp   FrameType = 13
	FrameShutdownReq   FrameType = 14
	FrameShutdownResp  FrameType = 15
)

// HookID identifies one of the 11 Gateway Kernel Hooks.
type HookID string

const (
	H01OnRequestHeaders       HookID = "H01"
	H02OnRequestReady         HookID = "H02"
	H03BeforeUpstreamAttempt  HookID = "H03"
	H11OnUpstreamRequestReady HookID = "H11"
	H04OnUpstreamHeaders      HookID = "H04"
	H05OnUpstreamData         HookID = "H05"
	H06OnUpstreamAttemptEnd   HookID = "H06"
	H07OnResponseHeaders      HookID = "H07"
	H08OnResponseData         HookID = "H08"
	H09OnResponseEnd          HookID = "H09"
	H10OnRequestComplete      HookID = "H10"
)

// NormalizeHook maps canonical hook names (e.g. "OnRequestReady") or IDs ("H02") to HookID.
func NormalizeHook(raw string) (HookID, bool) {
	switch raw {
	case "H01", "OnRequestHeaders":
		return H01OnRequestHeaders, true
	case "H02", "OnRequestReady":
		return H02OnRequestReady, true
	case "H03", "BeforeUpstreamAttempt":
		return H03BeforeUpstreamAttempt, true
	case "H11", "OnUpstreamRequestReady":
		return H11OnUpstreamRequestReady, true
	case "H04", "OnUpstreamHeaders":
		return H04OnUpstreamHeaders, true
	case "H05", "OnUpstreamData":
		return H05OnUpstreamData, true
	case "H06", "OnUpstreamAttemptEnd":
		return H06OnUpstreamAttemptEnd, true
	case "H07", "OnResponseHeaders":
		return H07OnResponseHeaders, true
	case "H08", "OnResponseData":
		return H08OnResponseData, true
	case "H09", "OnResponseEnd":
		return H09OnResponseEnd, true
	case "H10", "OnRequestComplete":
		return H10OnRequestComplete, true
	default:
		return "", false
	}
}

// Frame is a single multiplexed wire message.
type Frame struct {
	Type    FrameType
	CallID  uint64
	Payload []byte
}

func WriteFrame(w io.Writer, f Frame) error {
	if len(f.Payload) > MaxFramePayloadBytes {
		return fmt.Errorf("frame payload %d exceeds max %d", len(f.Payload), MaxFramePayloadBytes)
	}
	buf := make([]byte, frameHeaderSize+len(f.Payload))
	buf[0] = frameMagic0
	buf[1] = frameMagic1
	buf[2] = wireVersion1
	buf[3] = byte(f.Type)
	binary.BigEndian.PutUint64(buf[4:12], f.CallID)
	binary.BigEndian.PutUint32(buf[12:16], uint32(len(f.Payload)))
	if len(f.Payload) > 0 {
		copy(buf[frameHeaderSize:], f.Payload)
	}
	return writeAll(w, buf)
}

func ReadFrame(r io.Reader) (Frame, error) {
	var hdr [frameHeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return Frame{}, err
	}
	if hdr[0] != frameMagic0 || hdr[1] != frameMagic1 || hdr[2] != wireVersion1 {
		return Frame{}, errors.New("invalid IPC frame magic or wire version")
	}
	plen := binary.BigEndian.Uint32(hdr[12:16])
	if int(plen) > MaxFramePayloadBytes {
		return Frame{}, fmt.Errorf("incoming IPC frame %d exceeds max %d", plen, MaxFramePayloadBytes)
	}
	var payload []byte
	if plen > 0 {
		payload = make([]byte, plen)
		if _, err := io.ReadFull(r, payload); err != nil {
			return Frame{}, err
		}
	}
	return Frame{
		Type:    FrameType(hdr[3]),
		CallID:  binary.BigEndian.Uint64(hdr[4:12]),
		Payload: payload,
	}, nil
}

func writeAll(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

func MarshalPayload(v any) ([]byte, error) {
	return json.Marshal(v)
}

func UnmarshalPayload(data []byte, dst any) error {
	if len(data) == 0 {
		return nil
	}
	return json.Unmarshal(data, dst)
}

// HandshakeReq initiates Worker verification right after process startup.
type HandshakeReq struct {
	ProtocolVersion string `json:"protocol_version"`
	Generation      uint64 `json:"generation"`
}

// HandshakeResp returns the Worker's true compile-time metadata and mounted Hooks.
type HandshakeResp struct {
	ComponentID     string         `json:"component_id"`
	Version         string         `json:"version"`
	ProtocolVersion string         `json:"protocol_version"`
	Description     string         `json:"description"`
	Hooks           []HookID       `json:"hooks"`
	Services        []string       `json:"services,omitempty"`
	RequiresBefore  []string       `json:"requires_before,omitempty"`
	Schema          map[string]any `json:"schema,omitempty"`
	PID             int            `json:"pid"`
}

type HealthReq struct{}

type HealthResp struct {
	OK              bool   `json:"ok"`
	PID             int    `json:"pid"`
	ActiveInstances int    `json:"active_instances"`
	InflightCalls   int    `json:"inflight_calls"`
	Message         string `json:"message,omitempty"`
}

type ConfigureInstanceReq struct {
	InstanceID string         `json:"instance_id"`
	Generation uint64         `json:"generation"`
	Config     map[string]any `json:"config,omitempty"`
}

type ConfigureInstanceResp struct {
	OK    bool   `json:"ok"`
	Error string `json:"error,omitempty"`
}

type ReleaseInstanceReq struct {
	InstanceID string `json:"instance_id"`
	Generation uint64 `json:"generation"`
}

type ReleaseInstanceResp struct {
	OK bool `json:"ok"`
}

type ShutdownReq struct {
	Graceful bool `json:"graceful"`
}

type ShutdownResp struct {
	OK bool `json:"ok"`
}

// ActionKind matches Kernel Hook actions.
type ActionKind string

const (
	ActionContinue     ActionKind = "Continue"
	ActionReject       ActionKind = "Reject"
	ActionRespondLocal ActionKind = "RespondLocal"
	ActionSuggestRetry ActionKind = "SuggestRetry"
	ActionCancel       ActionKind = "Cancel"
)

type Action struct {
	Kind          ActionKind       `json:"kind"`
	Error         *SDKError        `json:"error,omitempty"`
	LocalResponse *LogicalResponse `json:"local_response,omitempty"`
	Reason        string           `json:"reason,omitempty"`
}

type SDKError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable,omitempty"`
}

type Identity struct {
	TenantID          string   `json:"tenant_id"`
	SubjectID         string   `json:"subject_id"`
	APIKeyID          string   `json:"api_key_id"`
	Role              string   `json:"role"`
	DefaultPipelineID string   `json:"default_pipeline_id,omitempty"`
	AllowedModels     []string `json:"allowed_models,omitempty"`
	AllowedChannels   []string `json:"allowed_channels,omitempty"`
}

type Message struct {
	Role       string `json:"role"`
	Content    any    `json:"content"`
	Name       string `json:"name,omitempty"`
	ToolCallID string `json:"tool_call_id,omitempty"`
}

type LogicalRequest struct {
	Model            string         `json:"model"`
	Messages         []Message      `json:"messages"`
	Stream           bool           `json:"stream,omitempty"`
	MaxTokens        int            `json:"max_tokens,omitempty"`
	Temperature      *float64       `json:"temperature,omitempty"`
	VendorExtensions map[string]any `json:"vendor_extensions,omitempty"`
	Extra            map[string]any `json:"extra,omitempty"`
}

type Target struct {
	LogicalModel string `json:"logical_model"`
	Model        string `json:"model"`
	Channel      string `json:"channel"`
	Provider     string `json:"provider"`
}

type NativeRequestView struct {
	Method  string      `json:"method"`
	URL     string      `json:"url"`
	Headers http.Header `json:"headers,omitempty"`
	Body    []byte      `json:"body,omitempty"`
}

type Usage struct {
	PromptTokens     int  `json:"prompt_tokens"`
	CompletionTokens int  `json:"completion_tokens"`
	TotalTokens      int  `json:"total_tokens"`
	CachedTokens     int  `json:"cached_tokens,omitempty"`
	Estimated        bool `json:"estimated,omitempty"`
	Unknown          bool `json:"unknown,omitempty"`
}

type StreamEvent struct {
	EventType    string         `json:"event_type"`
	ID           string         `json:"id,omitempty"`
	Model        string         `json:"model,omitempty"`
	Content      string         `json:"content,omitempty"`
	Reasoning    string         `json:"reasoning,omitempty"`
	FinishReason string         `json:"finish_reason,omitempty"`
	Usage        *Usage         `json:"usage,omitempty"`
	RawData      []byte         `json:"raw_data,omitempty"`
	Meta         map[string]any `json:"meta,omitempty"`
}

type LogicalResponse struct {
	StatusCode   int         `json:"status_code"`
	Headers      http.Header `json:"headers,omitempty"`
	Model        string      `json:"model"`
	Content      string      `json:"content"`
	Reasoning    string      `json:"reasoning,omitempty"`
	FinishReason string      `json:"finish_reason"`
	Usage        Usage       `json:"usage"`
}

// InvokeHookReq sends ONLY the minimal Hook-scoped projection across IPC.
type InvokeHookReq struct {
	CallID            uint64             `json:"call_id"`
	Hook              HookID             `json:"hook"`
	InstanceID        string             `json:"instance_id"`
	Generation        uint64             `json:"generation"`
	RequestID         string             `json:"request_id"`
	AttemptIndex      int                `json:"attempt_index,omitempty"`
	StreamID          string             `json:"stream_id,omitempty"`
	DeadlineUnixMilli int64              `json:"deadline_unix_ms,omitempty"`
	Identity          Identity           `json:"identity"`
	RequestHeaders    http.Header        `json:"request_headers,omitempty"`
	LogicalRequest    *LogicalRequest    `json:"logical_request,omitempty"`
	Target            *Target            `json:"target,omitempty"`
	NativeRequest     *NativeRequestView `json:"native_request,omitempty"`
	UpstreamHeaders   http.Header        `json:"upstream_headers,omitempty"`
	UpstreamEvent     *StreamEvent       `json:"upstream_event,omitempty"`
	AttemptOutcome    string             `json:"attempt_outcome,omitempty"`
	AttemptErrorCode  string             `json:"attempt_error_code,omitempty"`
	AttemptUsage      *Usage             `json:"attempt_usage,omitempty"`
	ResponseStatus    int                `json:"response_status,omitempty"`
	ResponseHeaders   http.Header        `json:"response_headers,omitempty"`
	Committed         bool               `json:"committed,omitempty"`
	StreamEvent       *StreamEvent       `json:"stream_event,omitempty"`
	MaxBufferEvents   int                `json:"max_buffer_events,omitempty"`
	MaxBufferBytes    int                `json:"max_buffer_bytes,omitempty"`
	ContentRevision   int64              `json:"content_revision,omitempty"`
	NativeRevision    int64              `json:"native_revision,omitempty"`
	PolicyVersion     string             `json:"policy_version,omitempty"`
}

// ApprovalStamp records that a safety component verified the current content revisions.
type ApprovalStamp struct {
	PolicyVersion string `json:"policy_version"`
	Digest        string `json:"digest,omitempty"`
}

// HookPatch contains ONLY typed mutations returned to Master Kernel for strict Hook enforcement.
type HookPatch struct {
	SetReqHeaders    map[string]string `json:"set_req_headers,omitempty"`
	DelReqHeaders    []string          `json:"del_req_headers,omitempty"`
	LogicalRequest   *LogicalRequest   `json:"logical_request,omitempty"`
	ApproveContent   *ApprovalStamp    `json:"approve_content,omitempty"`
	Target           *Target           `json:"target,omitempty"`
	NativeBody       []byte            `json:"native_body,omitempty"`
	SetNativeHeaders map[string]string `json:"set_native_headers,omitempty"`
	SetRespStatus    *int              `json:"set_resp_status,omitempty"`
	SetRespHeaders   map[string]string `json:"set_resp_headers,omitempty"`
	OutputEvents     []StreamEvent     `json:"output_events,omitempty"`
	EmitEventsSet    bool              `json:"emit_events_set,omitempty"`
}

type InvokeHookResp struct {
	Action Action     `json:"action"`
	Patch  *HookPatch `json:"patch,omitempty"`
}

type CancelCallMsg struct {
	TargetCallID uint64 `json:"target_call_id"`
	Reason       string `json:"reason,omitempty"`
}

// ServiceCallReq executes a bounded Core Service reverse RPC from Worker -> Master.
type ServiceCallReq struct {
	Service           string            `json:"service"` // approved_detector_call, inc_metric, record_audit
	InstanceID        string            `json:"instance_id"`
	RequestID         string            `json:"request_id,omitempty"`
	DeadlineUnixMilli int64             `json:"deadline_unix_ms,omitempty"`
	RecursionDepth    int               `json:"recursion_depth,omitempty"`
	ResourceID        string            `json:"resource_id,omitempty"`
	Path              string            `json:"path,omitempty"`
	Body              []byte            `json:"body,omitempty"`
	MetricName        string            `json:"metric_name,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
	Value             float64           `json:"value,omitempty"`
	EventType         string            `json:"event_type,omitempty"`
	Outcome           string            `json:"outcome,omitempty"`
	Metadata          map[string]string `json:"metadata,omitempty"`
}

type ServiceCallResp struct {
	OK         bool   `json:"ok"`
	StatusCode int    `json:"status_code,omitempty"`
	Body       []byte `json:"body,omitempty"`
	ErrorCode  string `json:"error_code,omitempty"`
	Error      string `json:"error,omitempty"`
}
