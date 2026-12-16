package core

import (
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strings"
)

// ErrorSource identifies which layer originated a GatewayError.
type ErrorSource string

const (
	SourceKernel    ErrorSource = "kernel"
	SourceComponent ErrorSource = "component"
	SourceProvider  ErrorSource = "provider"
	SourceUpstream  ErrorSource = "upstream"
	SourceClient    ErrorSource = "client"
)

// ErrorCode represents stable internal error codes mapped to protocol responses.
type ErrorCode string

const (
	CodeAuthFailed          ErrorCode = "AUTH_FAILED"
	CodePipelineUnauthorized ErrorCode = "PIPELINE_UNAUTHORIZED"
	CodePipelineConflict    ErrorCode = "PIPELINE_CONFLICT"
	CodePipelineNotFound    ErrorCode = "PIPELINE_NOT_FOUND"
	CodeModelUnauthorized   ErrorCode = "MODEL_UNAUTHORIZED"
	CodeTargetMissing       ErrorCode = "TARGET_MISSING"
	CodeRateLimited         ErrorCode = "RATE_LIMITED"
	CodeQuotaExceeded       ErrorCode = "QUOTA_EXCEEDED"
	CodePolicyViolation     ErrorCode = "POLICY_VIOLATION"
	CodeTamperDetected      ErrorCode = "TAMPER_DETECTED"
	CodeIllegalAction       ErrorCode = "ILLEGAL_ACTION"
	CodeImmutableField      ErrorCode = "IMMUTABLE_FIELD"
	CodePostCommitMutation  ErrorCode = "POST_COMMIT_MUTATION"
	CodeUnsupportedCap      ErrorCode = "UNSUPPORTED_CAPABILITY"
	CodeBodyTooLarge        ErrorCode = "BODY_TOO_LARGE"
	CodeInvalidRequest      ErrorCode = "INVALID_REQUEST"
	CodeUpstreamError       ErrorCode = "UPSTREAM_ERROR"
	CodeUpstreamTimeout     ErrorCode = "UPSTREAM_TIMEOUT"
	CodeServiceUnavailable  ErrorCode = "SERVICE_UNAVAILABLE"
	CodeSSRFBlocked         ErrorCode = "SSRF_BLOCKED"
	CodeRequestCanceled     ErrorCode = "REQUEST_CANCELED"
	CodeInternalError       ErrorCode = "INTERNAL_ERROR"
)

// GatewayError is the unified internal error model across Kernel, Components, and Providers.
type GatewayError struct {
	Code       ErrorCode   `json:"code"`
	Source     ErrorSource `json:"source"`
	Retryable  bool        `json:"retryable"`
	Message    string      `json:"message"`
	RequestID  string      `json:"request_id,omitempty"`
	HTTPStatus int         `json:"-"`
	Cause      error       `json:"-"`
}

func (e *GatewayError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("[%s/%s] %s (request_id=%s)", e.Source, e.Code, e.Message, e.RequestID)
}

func (e *GatewayError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// NewError creates a sanitized GatewayError with a default HTTP status if not provided.
func NewError(code ErrorCode, source ErrorSource, msg string, retryable bool) *GatewayError {
	return &GatewayError{
		Code:       code,
		Source:     source,
		Retryable:  retryable,
		Message:    RedactSecrets(msg),
		HTTPStatus: DefaultHTTPStatus(code),
	}
}

// WithRequestID attaches the request ID to a copy or existing GatewayError.
func (e *GatewayError) WithRequestID(reqID string) *GatewayError {
	if e == nil {
		return nil
	}
	cp := *e
	cp.RequestID = reqID
	return &cp
}

// WithCause attaches an internal cause while keeping external Message sanitized.
func (e *GatewayError) WithCause(cause error) *GatewayError {
	if e == nil {
		return nil
	}
	cp := *e
	cp.Cause = cause
	return &cp
}

// DefaultHTTPStatus maps stable ErrorCode values to safe HTTP status codes.
func DefaultHTTPStatus(code ErrorCode) int {
	switch code {
	case CodeAuthFailed:
		return http.StatusUnauthorized
	case CodePipelineUnauthorized, CodeModelUnauthorized, CodePolicyViolation, CodeSSRFBlocked:
		return http.StatusForbidden
	case CodePipelineNotFound:
		return http.StatusNotFound
	case CodePipelineConflict:
		return http.StatusConflict
	case CodeBodyTooLarge:
		return http.StatusRequestEntityTooLarge
	case CodeRateLimited, CodeQuotaExceeded:
		return http.StatusTooManyRequests
	case CodeInvalidRequest, CodeUnsupportedCap, CodeTargetMissing:
		return http.StatusBadRequest
	case CodeUpstreamTimeout:
		return http.StatusGatewayTimeout
	case CodeServiceUnavailable:
		return http.StatusServiceUnavailable
	case CodeUpstreamError:
		return http.StatusBadGateway
	case CodeRequestCanceled:
		return 499
	default:
		return http.StatusInternalServerError
	}
}

var (
	reBearerSecret = regexp.MustCompile(`(?i)(Bearer\s+)[A-Za-z0-9._\-+/=]{6,}`)
	reSkSecret     = regexp.MustCompile(`\bsk-[A-Za-z0-9_\-]{6,}`)
	reKeyParam     = regexp.MustCompile(`(?i)((?:api_?key|token|secret|password)\s*[:=]\s*["']?)[^\s"',;]{4,}`)
)

// RedactSecrets masks known secret tokens and common credential patterns from strings.
func RedactSecrets(s string, extraSecrets ...string) string {
	out := s
	for _, sec := range extraSecrets {
		if sec != "" {
			out = strings.ReplaceAll(out, sec, "[REDACTED]")
		}
	}
	out = reBearerSecret.ReplaceAllString(out, "${1}[REDACTED]")
	out = reSkSecret.ReplaceAllString(out, "sk-[REDACTED]")
	out = reKeyParam.ReplaceAllString(out, "${1}[REDACTED]")
	return out
}

// RedactHeaders returns a cloned header map with sensitive headers masked.
func RedactHeaders(h http.Header) http.Header {
	out := make(http.Header, len(h))
	for k, vals := range h {
		lk := strings.ToLower(k)
		if lk == "authorization" || lk == "x-api-key" || lk == "proxy-authorization" || strings.Contains(lk, "secret") || strings.Contains(lk, "token") {
			out[k] = []string{"[REDACTED]"}
			continue
		}
		cp := make([]string, len(vals))
		for i, v := range vals {
			cp[i] = RedactSecrets(v)
		}
		out[k] = cp
	}
	return out
}

// ToOpenAIErrorJSON converts a GatewayError into a safe OpenAI-compatible JSON error body.
func ToOpenAIErrorJSON(err *GatewayError) []byte {
	if err == nil {
		err = NewError(CodeInternalError, SourceKernel, "internal error", false)
	}
	errType := "gateway_error"
	switch err.Source {
	case SourceClient:
		errType = "invalid_request_error"
	case SourceUpstream, SourceProvider:
		errType = "upstream_error"
	}
	payload := struct {
		Error struct {
			Message   string    `json:"message"`
			Type      string    `json:"type"`
			Code      ErrorCode `json:"code"`
			RequestID string    `json:"request_id,omitempty"`
		} `json:"error"`
	}{}
	payload.Error.Message = RedactSecrets(err.Message)
	payload.Error.Type = errType
	payload.Error.Code = err.Code
	payload.Error.RequestID = err.RequestID
	b, _ := json.Marshal(payload)
	return b
}
