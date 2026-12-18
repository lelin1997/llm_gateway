package provider

import (
	"context"
	"io"
	"net/http"

	"github.com/lelin1997/llm_gateway/internal/core"
)

// Provider adapts a model vendor's native protocol, errors, usage, and SSE stream events.
type Provider interface {
	Name() string
	Capabilities() core.CapabilitySet
	Prepare(ctx context.Context, req *core.LogicalRequest, target core.Target) (*core.UpstreamRequest, error)
	ParseResponse(statusCode int, headers http.Header, body []byte) (*core.LogicalResponse, error)
	ParseStream(ctx context.Context, r io.Reader, onEvent func(core.StreamEvent) error) error
	MapError(statusCode int, body []byte, reqID string) *core.GatewayError
}
