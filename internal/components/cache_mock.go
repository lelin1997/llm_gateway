package components

import (
	"fmt"
	"net/http"
	"strings"

	"llm-gateway/internal/core"
	"llm-gateway/internal/kernel"
)

const CacheMockType = "cache_mock"

// CacheMock simulates a local cache short-circuit (RespondLocal) in H02.
type CacheMock struct {
	id        string
	hitPrefix string
	reply     string
}

func CacheMockDescriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{
		Type:           CacheMockType,
		Version:        "1.0.0",
		Description:    "Mock cache component returning RespondLocal on configured prompt prefix",
		RequiresBefore: []string{MandatoryGuardType},
		Schema: core.ConfigSchema{
			Fields: []core.FieldSchema{
				{Name: "hit_prefix", Type: core.FieldString, Default: "CACHE_HIT:", Description: "Prompt prefix triggering local cached response"},
				{Name: "cached_content", Type: core.FieldString, Default: "cached-response-ok", Description: "Response content returned on cache hit"},
			},
		},
		MountedHooks: []core.HookID{core.H02OnRequestReady},
	}
}

func NewCacheMock(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
	prefix, _ := cfg["hit_prefix"].(string)
	reply, _ := cfg["cached_content"].(string)
	return &CacheMock{
		id:        id,
		hitPrefix: prefix,
		reply:     reply,
	}, nil
}

func (c *CacheMock) Descriptor() core.ComponentDescriptor {
	return CacheMockDescriptor()
}

func (c *CacheMock) Register(r kernel.Registrar) {
	r.OnRequestReady(c.onRequestReady)
}

func (c *CacheMock) onRequestReady(rctx *kernel.RequestContext) kernel.Action {
	req := rctx.LogicalRequest()
	if req == nil || c.hitPrefix == "" || len(req.Messages) == 0 {
		return kernel.Continue()
	}
	last := fmt.Sprintf("%v", req.Messages[len(req.Messages)-1].Content)
	if strings.HasPrefix(last, c.hitPrefix) {
		return kernel.RespondLocal(&core.LogicalResponse{
			StatusCode:   http.StatusOK,
			Model:        req.Model,
			Content:      c.reply,
			FinishReason: "stop",
			Usage: core.Usage{
				PromptTokens:     5,
				CompletionTokens: 3,
				TotalTokens:      8,
				CachedTokens:     5,
			},
		})
	}
	return kernel.Continue()
}
