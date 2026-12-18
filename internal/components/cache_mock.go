package components

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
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
		Description:    "本地模拟缓存，匹配指定提示词前缀时直接短路返回预设响应（常用于联调测试）",
		RequiresBefore: []string{MandatoryGuardType},
		Schema: core.ConfigSchema{
			Fields: []core.FieldSchema{
				{Name: "hit_prefix", Type: core.FieldString, Default: "CACHE_HIT:", Description: "触发本地缓存命中的提示词前缀"},
				{Name: "cached_content", Type: core.FieldString, Default: "cached-response-ok", Description: "命中缓存时直接返回的响应内容"},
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
