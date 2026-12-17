package componentsdk

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
)

const (
	// SDKProtocolVersion is the legacy v1 wire protocol version negotiated during Handshake.
	SDKProtocolVersion = "1"
	// SDKProtocolV2 enables hybrid JSON metadata + raw binary segment framing (D71).
	SDKProtocolV2 = "2"

	// MaxFramePayloadBytes caps any single IPC frame at 4 MiB to prevent unbounded memory growth.
	MaxFramePayloadBytes = 4 << 20
	// MaxTelemetryFrameBytes caps background Worker->Master telemetry batch frames so they never monopolize UDS writes.
	MaxTelemetryFrameBytes = 128 << 10

	frameHeaderSize       = 16
	frameMagic0           = 'L'
	frameMagic1           = 'G'
	WireVersion1    uint8 = 1
	WireVersion2    uint8 = 2
	maxPoolFrameBuf       = 256 << 10
)

var writeFrameBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 4096)
		return &b
	},
}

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
	FrameShutdownReq    FrameType = 14
	FrameShutdownResp   FrameType = 15
	FrameTelemetryBatch FrameType = 16 // Worker -> Master async low-priority telemetry batch (D78)
	FrameStateReq       FrameType = 17 // Worker -> Master scoped business state read / CAS (D81, D83)
	FrameStateResp      FrameType = 18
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
	Version uint8 // 0 defaults to WireVersion1
	CallID  uint64
	Payload []byte
}

func WireVersionForProtocol(proto string) uint8 {
	if proto == SDKProtocolV2 {
		return WireVersion2
	}
	return WireVersion1
}

func ProtocolForWireVersion(ver uint8) string {
	if ver == WireVersion2 {
		return SDKProtocolV2
	}
	return SDKProtocolVersion
}

func WriteFrame(w io.Writer, f Frame) error {
	if len(f.Payload) > MaxFramePayloadBytes {
		return fmt.Errorf("frame payload %d exceeds max %d", len(f.Payload), MaxFramePayloadBytes)
	}
	ver := f.Version
	if ver == 0 {
		ver = WireVersion1
	}
	if ver != WireVersion1 && ver != WireVersion2 {
		return fmt.Errorf("unsupported outgoing wire version %d", ver)
	}
	need := frameHeaderSize + len(f.Payload)
	var buf []byte
	var pooled *[]byte
	if need <= maxPoolFrameBuf {
		pooled = writeFrameBufPool.Get().(*[]byte)
		if cap(*pooled) < need {
			*pooled = make([]byte, need)
		} else {
			*pooled = (*pooled)[:need]
		}
		buf = *pooled
		defer func() {
			*pooled = (*pooled)[:0]
			writeFrameBufPool.Put(pooled)
		}()
	} else {
		buf = make([]byte, need)
	}
	buf[0] = frameMagic0
	buf[1] = frameMagic1
	buf[2] = ver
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
	if hdr[0] != frameMagic0 || hdr[1] != frameMagic1 || (hdr[2] != WireVersion1 && hdr[2] != WireVersion2) {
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
		Version: hdr[2],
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
	ProtocolVersion    string   `json:"protocol_version"`
	SupportedProtocols []string `json:"supported_protocols,omitempty"`
	HostCapabilities   []string `json:"host_capabilities,omitempty"`
	Generation         uint64   `json:"generation"`
}

// HandshakeResp returns the Worker's true compile-time metadata, mounted Hooks, capabilities, and Handler field declarations.
type HandshakeResp struct {
	ComponentID          string             `json:"component_id"`
	Version              string             `json:"version"`
	ProtocolVersion      string             `json:"protocol_version"`
	Description          string             `json:"description"`
	Hooks                []HookID           `json:"hooks"`
	HandlerSpecs         []HandlerFieldDecl `json:"handler_specs,omitempty"`
	Services             []string           `json:"services,omitempty"`
	RequiredCapabilities []string           `json:"required_capabilities,omitempty"`
	RequiresBefore       []string           `json:"requires_before,omitempty"`
	Schema               map[string]any     `json:"schema,omitempty"`
	PID                  int                `json:"pid"`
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
	GroupIDs          []string `json:"group_ids,omitempty"`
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

// Binary segment kinds attached as raw byte slices after JSON metadata in wire v2 frames (D71).
const (
	SegLogicalBody      = "logical_body"
	SegNativeBody       = "native_body"
	SegStreamRaw        = "stream_raw"
	SegServiceBody      = "service_body"
	SegPatchLogicalBody = "patch_logical_body"
	SegPatchNativeBody  = "patch_native_body"
)

type BinarySegmentDesc struct {
	Kind   string `json:"kind"`
	Length uint32 `json:"length"`
}

func isValidSegmentKind(k string) bool {
	switch k {
	case SegLogicalBody, SegNativeBody, SegStreamRaw, SegServiceBody, SegPatchLogicalBody, SegPatchNativeBody:
		return true
	default:
		return false
	}
}

// EncodeV2Payload builds `[4B metadataLen][JSON metadata][raw binary segments...]` cleanly with frame limit guards.
func EncodeV2Payload(metaJSON []byte, segs [][]byte) ([]byte, error) {
	if len(metaJSON) == 0 {
		return nil, errors.New("v2 frame requires non-empty metadata JSON")
	}
	total := uint64(4) + uint64(len(metaJSON))
	for _, s := range segs {
		if total > uint64(MaxFramePayloadBytes) || uint64(len(s)) > uint64(MaxFramePayloadBytes)-total {
			return nil, fmt.Errorf("v2 frame payload exceeds max %d", MaxFramePayloadBytes)
		}
		total += uint64(len(s))
	}
	if total > uint64(MaxFramePayloadBytes) {
		return nil, fmt.Errorf("v2 frame payload %d exceeds max %d", total, MaxFramePayloadBytes)
	}
	out := make([]byte, total)
	binary.BigEndian.PutUint32(out[:4], uint32(len(metaJSON)))
	copy(out[4:4+len(metaJSON)], metaJSON)
	off := 4 + len(metaJSON)
	for _, s := range segs {
		if len(s) > 0 {
			copy(out[off:], s)
			off += len(s)
		}
	}
	return out, nil
}

// DecodeV2Payload splits `[4B metadataLen][JSON metadata][raw tail]` with strict bounds checking.
func DecodeV2Payload(payload []byte) ([]byte, []byte, error) {
	if len(payload) > MaxFramePayloadBytes {
		return nil, nil, fmt.Errorf("v2 payload %d exceeds max %d", len(payload), MaxFramePayloadBytes)
	}
	if len(payload) < 4 {
		return nil, nil, errors.New("truncated v2 payload: missing metadata length")
	}
	metaLen := uint64(binary.BigEndian.Uint32(payload[:4]))
	if metaLen == 0 || 4+metaLen > uint64(len(payload)) {
		return nil, nil, fmt.Errorf("invalid v2 metadata length %d for payload size %d", metaLen, len(payload))
	}
	end := 4 + int(metaLen)
	return payload[4:end], payload[end:], nil
}

// SliceV2Segments extracts zero-Base64 raw segments from rawTail with overflow, trailing-byte, duplicate, and kind validation.
func SliceV2Segments(rawTail []byte, descs []BinarySegmentDesc) (map[string][]byte, error) {
	if len(descs) == 0 {
		if len(rawTail) != 0 {
			return nil, fmt.Errorf("unexpected %d trailing bytes with empty segment table", len(rawTail))
		}
		return nil, nil
	}
	out := make(map[string][]byte, len(descs))
	var sum uint64
	for _, d := range descs {
		if !isValidSegmentKind(d.Kind) {
			return nil, fmt.Errorf("unknown v2 binary segment kind %q", d.Kind)
		}
		if _, dup := out[d.Kind]; dup {
			return nil, fmt.Errorf("duplicate v2 binary segment kind %q", d.Kind)
		}
		if uint64(d.Length) > uint64(len(rawTail))-sum {
			return nil, fmt.Errorf("v2 segment %q overflows raw tail (offset=%d len=%d tail=%d)", d.Kind, sum, d.Length, len(rawTail))
		}
		start := int(sum)
		end := start + int(d.Length)
		out[d.Kind] = rawTail[start:end]
		sum += uint64(d.Length)
	}
	if sum != uint64(len(rawTail)) {
		return nil, fmt.Errorf("v2 segment sum %d != raw tail length %d (trailing garbage or mismatch)", sum, len(rawTail))
	}
	return out, nil
}

// InvokeHookReq sends ONLY the minimal Hook-scoped projection across IPC.
type InvokeHookReq struct {
	CallID            uint64              `json:"call_id"`
	Hook              HookID              `json:"hook"`
	InstanceID        string              `json:"instance_id"`
	Generation        uint64              `json:"generation"`
	RequestID         string              `json:"request_id"`
	TraceID           string              `json:"trace_id,omitempty"`
	InvocationID      string              `json:"invocation_id,omitempty"`
	AttemptID         string              `json:"attempt_id,omitempty"`
	ParentSpanID      string              `json:"parent_span_id,omitempty"`
	Candidate         bool                `json:"candidate,omitempty"`
	AttemptIndex      int                 `json:"attempt_index,omitempty"`
	StreamID          string              `json:"stream_id,omitempty"`
	DeadlineUnixMilli int64               `json:"deadline_unix_ms,omitempty"`
	Identity          Identity            `json:"identity"`
	RequestHeaders    http.Header         `json:"request_headers,omitempty"`
	LogicalModel      string              `json:"logical_model,omitempty"`
	LogicalRequest    *LogicalRequest     `json:"logical_request,omitempty"`
	Target            *Target             `json:"target,omitempty"`
	NativeRequest     *NativeRequestView  `json:"native_request,omitempty"`
	UpstreamHeaders   http.Header         `json:"upstream_headers,omitempty"`
	UpstreamEvent     *StreamEvent        `json:"upstream_event,omitempty"`
	AttemptOutcome    string              `json:"attempt_outcome,omitempty"`
	AttemptErrorCode  string              `json:"attempt_error_code,omitempty"`
	AttemptUsage      *Usage              `json:"attempt_usage,omitempty"`
	ResponseStatus    int                 `json:"response_status,omitempty"`
	ResponseHeaders   http.Header         `json:"response_headers,omitempty"`
	Committed         bool                `json:"committed,omitempty"`
	StreamEvent       *StreamEvent        `json:"stream_event,omitempty"`
	MaxBufferEvents   int                 `json:"max_buffer_events,omitempty"`
	MaxBufferBytes    int                 `json:"max_buffer_bytes,omitempty"`
	ContentRevision   int64               `json:"content_revision,omitempty"`
	NativeRevision    int64               `json:"native_revision,omitempty"`
	PolicyVersion     string              `json:"policy_version,omitempty"`
	ElapsedMillis     int64               `json:"elapsed_ms,omitempty"`
	Segments          []BinarySegmentDesc `json:"segments,omitempty"`

	// PreEncodedLogical allows Master's per-request EncodeCache to supply pre-marshaled LogicalRequest JSON
	// directly as a v2 raw segment without re-marshaling on every Worker hop.
	PreEncodedLogical []byte `json:"-"`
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
	SetLogicalModel  string            `json:"set_logical_model,omitempty"`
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
	Action   Action              `json:"action"`
	Patch    *HookPatch          `json:"patch,omitempty"`
	Segments []BinarySegmentDesc `json:"segments,omitempty"`
}

type CancelCallMsg struct {
	TargetCallID uint64 `json:"target_call_id"`
	Reason       string `json:"reason,omitempty"`
}

// TelemetryLogItem represents one SDK-emitted structured component log over FrameTelemetryBatch.
type TelemetryLogItem struct {
	ID           string            `json:"id"`
	Level        string            `json:"level"`
	Message      string            `json:"message"`
	Attrs        map[string]string `json:"attrs,omitempty"`
	RequestID    string            `json:"request_id,omitempty"`
	TraceID      string            `json:"trace_id,omitempty"`
	InvocationID string            `json:"invocation_id,omitempty"`
	AttemptID    string            `json:"attempt_id,omitempty"`
	InstanceID   string            `json:"instance_id,omitempty"`
	Candidate    bool              `json:"candidate,omitempty"`
	TimestampMS  int64             `json:"ts_ms"`
}

// TelemetrySpanItem represents one SDK-emitted internal trace span linked by InvocationID/TraceID.
type TelemetrySpanItem struct {
	SpanID         string            `json:"span_id"`
	ParentSpanID   string            `json:"parent_span_id,omitempty"`
	Name           string            `json:"name"`
	RequestID      string            `json:"request_id,omitempty"`
	TraceID        string            `json:"trace_id,omitempty"`
	InvocationID   string            `json:"invocation_id,omitempty"`
	AttemptID      string            `json:"attempt_id,omitempty"`
	InstanceID     string            `json:"instance_id,omitempty"`
	StartUnixNano  int64             `json:"start_ns"`
	DurationMicros int64             `json:"duration_us"`
	Status         string            `json:"status"` // ok | error
	StatusMessage  string            `json:"status_message,omitempty"`
	Attrs          map[string]string `json:"attrs,omitempty"`
}

// TelemetryMetricItem represents one locally aggregated Counter/Gauge/Histogram point emitted over FrameTelemetryBatch.
type TelemetryMetricItem struct {
	MetricName    string            `json:"metric_name"`
	MetricType    string            `json:"metric_type"` // counter | gauge | histogram
	InstanceID    string            `json:"instance_id"`
	TenantScope   string            `json:"tenant_scope,omitempty"`
	Dimensions    map[string]string `json:"dimensions,omitempty"`
	BucketUnixSec int64             `json:"bucket_sec"`
	Count         int64             `json:"count"`
	Value         float64           `json:"value"`
	Min           float64           `json:"min"`
	Max           float64           `json:"max"`
	HistBounds    []float64         `json:"hist_bounds,omitempty"`
	HistCounts    []int64           `json:"hist_counts,omitempty"`
	Candidate     bool              `json:"candidate,omitempty"`
}

// TelemetryBatchMsg is the asynchronous low-priority Worker -> Master telemetry payload (max 128 KiB).
type TelemetryBatchMsg struct {
	BatchID    string                `json:"batch_id"`
	InstanceID string                `json:"instance_id,omitempty"`
	Logs       []TelemetryLogItem    `json:"logs,omitempty"`
	Spans      []TelemetrySpanItem   `json:"spans,omitempty"`
	Metrics    []TelemetryMetricItem `json:"metrics,omitempty"`
}

// StateOpReq executes a scoped business state read or CompareAndSet via Core Services State (D81, D83).
type StateOpReq struct {
	Op            string         `json:"op"` // get | cas
	InstanceID    string         `json:"instance_id"`
	RequestID     string         `json:"request_id,omitempty"`
	TenantScope   string         `json:"tenant_scope,omitempty"`
	StateKey      string         `json:"state_key"`
	ReleaseID     string         `json:"release_id,omitempty"`
	SchemaVersion string         `json:"schema_version,omitempty"`
	ExpectedRev   int64          `json:"expected_rev,omitempty"`
	Payload       map[string]any `json:"payload,omitempty"`
}

// StateOpResp returns the scoped state payload, monotonic revision, or conflict/error details.
type StateOpResp struct {
	OK        bool           `json:"ok"`
	Found     bool           `json:"found,omitempty"`
	Revision  int64          `json:"revision,omitempty"`
	Payload   map[string]any `json:"payload,omitempty"`
	Conflict  bool           `json:"conflict,omitempty"`
	ErrorCode string         `json:"error_code,omitempty"`
	Error     string         `json:"error,omitempty"`
}

// ServiceCallReq executes a bounded Core Service reverse RPC from Worker -> Master.
type ServiceCallReq struct {
	Service           string              `json:"service"` // approved_detector_call, inc_metric, record_audit
	InstanceID        string              `json:"instance_id"`
	RequestID         string              `json:"request_id,omitempty"`
	DeadlineUnixMilli int64               `json:"deadline_unix_ms,omitempty"`
	RecursionDepth    int                 `json:"recursion_depth,omitempty"`
	ResourceID        string              `json:"resource_id,omitempty"`
	Path              string              `json:"path,omitempty"`
	Body              []byte              `json:"body,omitempty"`
	MetricName        string              `json:"metric_name,omitempty"`
	Labels            map[string]string   `json:"labels,omitempty"`
	Value             float64             `json:"value,omitempty"`
	EventType         string              `json:"event_type,omitempty"`
	Outcome           string              `json:"outcome,omitempty"`
	Metadata          map[string]string   `json:"metadata,omitempty"`
	Segments          []BinarySegmentDesc `json:"segments,omitempty"`
}

type ServiceCallResp struct {
	OK         bool                `json:"ok"`
	StatusCode int                 `json:"status_code,omitempty"`
	Body       []byte              `json:"body,omitempty"`
	ErrorCode  string              `json:"error_code,omitempty"`
	Error      string              `json:"error,omitempty"`
	Segments   []BinarySegmentDesc `json:"segments,omitempty"`
}

func EncodeInvokeHookReq(ver uint8, req InvokeHookReq) ([]byte, error) {
	if ver == 0 || ver == WireVersion1 {
		if req.LogicalRequest == nil && len(req.PreEncodedLogical) > 0 {
			var lr LogicalRequest
			if err := json.Unmarshal(req.PreEncodedLogical, &lr); err != nil {
				return nil, err
			}
			req.LogicalRequest = &lr
		}
		return MarshalPayload(req)
	}
	if ver != WireVersion2 {
		return nil, fmt.Errorf("unsupported wire version %d", ver)
	}

	meta := req
	meta.Segments = nil
	var segs [][]byte

	if len(req.PreEncodedLogical) > 0 {
		meta.LogicalRequest = nil
		meta.Segments = append(meta.Segments, BinarySegmentDesc{Kind: SegLogicalBody, Length: uint32(len(req.PreEncodedLogical))})
		segs = append(segs, req.PreEncodedLogical)
	} else if req.LogicalRequest != nil {
		b, err := json.Marshal(req.LogicalRequest)
		if err != nil {
			return nil, err
		}
		meta.LogicalRequest = nil
		meta.Segments = append(meta.Segments, BinarySegmentDesc{Kind: SegLogicalBody, Length: uint32(len(b))})
		segs = append(segs, b)
	}

	if req.NativeRequest != nil && len(req.NativeRequest.Body) > 0 {
		nrCopy := *req.NativeRequest
		rawBody := nrCopy.Body
		nrCopy.Body = nil
		meta.NativeRequest = &nrCopy
		meta.Segments = append(meta.Segments, BinarySegmentDesc{Kind: SegNativeBody, Length: uint32(len(rawBody))})
		segs = append(segs, rawBody)
	}

	if req.UpstreamEvent != nil && len(req.UpstreamEvent.RawData) > 0 {
		evCopy := *req.UpstreamEvent
		rawData := evCopy.RawData
		evCopy.RawData = nil
		meta.UpstreamEvent = &evCopy
		meta.Segments = append(meta.Segments, BinarySegmentDesc{Kind: SegStreamRaw, Length: uint32(len(rawData))})
		segs = append(segs, rawData)
	} else if req.StreamEvent != nil && len(req.StreamEvent.RawData) > 0 {
		evCopy := *req.StreamEvent
		rawData := evCopy.RawData
		evCopy.RawData = nil
		meta.StreamEvent = &evCopy
		meta.Segments = append(meta.Segments, BinarySegmentDesc{Kind: SegStreamRaw, Length: uint32(len(rawData))})
		segs = append(segs, rawData)
	}

	metaJSON, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	return EncodeV2Payload(metaJSON, segs)
}

func DecodeInvokeHookReq(ver uint8, payload []byte) (InvokeHookReq, error) {
	var req InvokeHookReq
	if ver == 0 || ver == WireVersion1 {
		err := UnmarshalPayload(payload, &req)
		return req, err
	}
	if ver != WireVersion2 {
		return req, fmt.Errorf("unsupported wire version %d", ver)
	}
	metaJSON, tail, err := DecodeV2Payload(payload)
	if err != nil {
		return req, err
	}
	if err := json.Unmarshal(metaJSON, &req); err != nil {
		return req, err
	}
	segs, err := SliceV2Segments(tail, req.Segments)
	if err != nil {
		return req, err
	}
	if lb, ok := segs[SegLogicalBody]; ok {
		var lr LogicalRequest
		if err := json.Unmarshal(lb, &lr); err != nil {
			return req, fmt.Errorf("decode %s segment: %w", SegLogicalBody, err)
		}
		req.LogicalRequest = &lr
	}
	if nb, ok := segs[SegNativeBody]; ok {
		if req.NativeRequest == nil {
			return req, fmt.Errorf("%s segment present without native_request metadata", SegNativeBody)
		}
		req.NativeRequest.Body = append([]byte(nil), nb...)
	}
	if sr, ok := segs[SegStreamRaw]; ok {
		switch {
		case req.UpstreamEvent != nil:
			req.UpstreamEvent.RawData = append([]byte(nil), sr...)
		case req.StreamEvent != nil:
			req.StreamEvent.RawData = append([]byte(nil), sr...)
		default:
			return req, fmt.Errorf("%s segment present without stream event metadata", SegStreamRaw)
		}
	}
	req.Segments = nil
	return req, nil
}

func EncodeInvokeHookResp(ver uint8, resp InvokeHookResp) ([]byte, error) {
	if ver == 0 || ver == WireVersion1 {
		return MarshalPayload(resp)
	}
	if ver != WireVersion2 {
		return nil, fmt.Errorf("unsupported wire version %d", ver)
	}
	meta := resp
	meta.Segments = nil
	var segs [][]byte
	if resp.Patch != nil {
		pCopy := *resp.Patch
		if pCopy.LogicalRequest != nil {
			lb, err := json.Marshal(pCopy.LogicalRequest)
			if err != nil {
				return nil, err
			}
			pCopy.LogicalRequest = nil
			meta.Segments = append(meta.Segments, BinarySegmentDesc{Kind: SegPatchLogicalBody, Length: uint32(len(lb))})
			segs = append(segs, lb)
		}
		if len(pCopy.NativeBody) > 0 {
			nb := pCopy.NativeBody
			pCopy.NativeBody = nil
			meta.Segments = append(meta.Segments, BinarySegmentDesc{Kind: SegPatchNativeBody, Length: uint32(len(nb))})
			segs = append(segs, nb)
		}
		meta.Patch = &pCopy
	}
	metaJSON, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	return EncodeV2Payload(metaJSON, segs)
}

func DecodeInvokeHookResp(ver uint8, payload []byte) (InvokeHookResp, error) {
	var resp InvokeHookResp
	if ver == 0 || ver == WireVersion1 {
		err := UnmarshalPayload(payload, &resp)
		return resp, err
	}
	if ver != WireVersion2 {
		return resp, fmt.Errorf("unsupported wire version %d", ver)
	}
	metaJSON, tail, err := DecodeV2Payload(payload)
	if err != nil {
		return resp, err
	}
	if err := json.Unmarshal(metaJSON, &resp); err != nil {
		return resp, err
	}
	segs, err := SliceV2Segments(tail, resp.Segments)
	if err != nil {
		return resp, err
	}
	if lb, ok := segs[SegPatchLogicalBody]; ok {
		if resp.Patch == nil {
			resp.Patch = &HookPatch{}
		}
		var lr LogicalRequest
		if err := json.Unmarshal(lb, &lr); err != nil {
			return resp, fmt.Errorf("decode %s segment: %w", SegPatchLogicalBody, err)
		}
		resp.Patch.LogicalRequest = &lr
	}
	if nb, ok := segs[SegPatchNativeBody]; ok {
		if resp.Patch == nil {
			resp.Patch = &HookPatch{}
		}
		resp.Patch.NativeBody = append([]byte(nil), nb...)
	}
	resp.Segments = nil
	return resp, nil
}

func EncodeServiceCallReq(ver uint8, req ServiceCallReq) ([]byte, error) {
	if ver == 0 || ver == WireVersion1 {
		return MarshalPayload(req)
	}
	if ver != WireVersion2 {
		return nil, fmt.Errorf("unsupported wire version %d", ver)
	}
	meta := req
	meta.Segments = nil
	var segs [][]byte
	if len(req.Body) > 0 {
		raw := req.Body
		meta.Body = nil
		meta.Segments = []BinarySegmentDesc{{Kind: SegServiceBody, Length: uint32(len(raw))}}
		segs = [][]byte{raw}
	}
	metaJSON, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	return EncodeV2Payload(metaJSON, segs)
}

func DecodeServiceCallReq(ver uint8, payload []byte) (ServiceCallReq, error) {
	var req ServiceCallReq
	if ver == 0 || ver == WireVersion1 {
		err := UnmarshalPayload(payload, &req)
		return req, err
	}
	if ver != WireVersion2 {
		return req, fmt.Errorf("unsupported wire version %d", ver)
	}
	metaJSON, tail, err := DecodeV2Payload(payload)
	if err != nil {
		return req, err
	}
	if err := json.Unmarshal(metaJSON, &req); err != nil {
		return req, err
	}
	segs, err := SliceV2Segments(tail, req.Segments)
	if err != nil {
		return req, err
	}
	if b, ok := segs[SegServiceBody]; ok {
		req.Body = append([]byte(nil), b...)
	}
	req.Segments = nil
	return req, nil
}

func EncodeServiceCallResp(ver uint8, resp ServiceCallResp) ([]byte, error) {
	if ver == 0 || ver == WireVersion1 {
		return MarshalPayload(resp)
	}
	if ver != WireVersion2 {
		return nil, fmt.Errorf("unsupported wire version %d", ver)
	}
	meta := resp
	meta.Segments = nil
	var segs [][]byte
	if len(resp.Body) > 0 {
		raw := resp.Body
		meta.Body = nil
		meta.Segments = []BinarySegmentDesc{{Kind: SegServiceBody, Length: uint32(len(raw))}}
		segs = [][]byte{raw}
	}
	metaJSON, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	return EncodeV2Payload(metaJSON, segs)
}

func DecodeServiceCallResp(ver uint8, payload []byte) (ServiceCallResp, error) {
	var resp ServiceCallResp
	if ver == 0 || ver == WireVersion1 {
		err := UnmarshalPayload(payload, &resp)
		return resp, err
	}
	if ver != WireVersion2 {
		return resp, fmt.Errorf("unsupported wire version %d", ver)
	}
	metaJSON, tail, err := DecodeV2Payload(payload)
	if err != nil {
		return resp, err
	}
	if err := json.Unmarshal(metaJSON, &resp); err != nil {
		return resp, err
	}
	segs, err := SliceV2Segments(tail, resp.Segments)
	if err != nil {
		return resp, err
	}
	if b, ok := segs[SegServiceBody]; ok {
		resp.Body = append([]byte(nil), b...)
	}
	resp.Segments = nil
	return resp, nil
}
