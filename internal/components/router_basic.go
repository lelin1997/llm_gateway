package components

import (
	"fmt"

	"llm-gateway/internal/core"
	"llm-gateway/internal/kernel"
)

const RouterBasicType = "router_basic"

// RouterBasic selects primary and fallback upstream targets in H03 and suggests retries in H06.
type RouterBasic struct {
	id         string
	candidates []core.Target
}

func RouterBasicDescriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{
		Type:        RouterBasicType,
		Version:     "1.0.0",
		Description: "Basic ordered candidate router with fallback selection",
		Schema: core.ConfigSchema{
			Fields: []core.FieldSchema{
				{Name: "model", Type: core.FieldString, Required: true, Description: "Primary target model"},
				{Name: "channel", Type: core.FieldString, Default: "default", Description: "Primary channel name"},
				{Name: "provider", Type: core.FieldString, Default: "mock-openai", Description: "Provider adapter name"},
				{Name: "endpoint_url", Type: core.FieldString, Required: true, Description: "Primary upstream endpoint URL"},
				{Name: "credential_ref", Type: core.FieldString, Default: "mock-key", Description: "Opaque credential reference"},
				{Name: "allow_private", Type: core.FieldBool, Default: false, Description: "Allow explicitly authorized private/loopback endpoints"},
				{Name: "fallback_endpoint_url", Type: core.FieldString, Default: "", Description: "Optional fallback endpoint URL"},
				{Name: "fallback_channel", Type: core.FieldString, Default: "fallback", Description: "Optional fallback channel name"},
				{Name: "fallback_model", Type: core.FieldString, Default: "", Description: "Optional fallback model"},
			},
		},
		MountedHooks: []core.HookID{core.H03BeforeUpstreamAttempt, core.H06OnUpstreamAttemptEnd},
	}
}

func NewRouterBasic(id string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
	model, _ := cfg["model"].(string)
	channel, _ := cfg["channel"].(string)
	provider, _ := cfg["provider"].(string)
	endpoint, _ := cfg["endpoint_url"].(string)
	credRef, _ := cfg["credential_ref"].(string)
	allowPrivate, _ := cfg["allow_private"].(bool)

	candidates := []core.Target{
		{
			LogicalModel:           model,
			Model:                  model,
			Channel:                channel,
			Provider:               provider,
			EndpointURL:            endpoint,
			AllowPrivateAuthorized: allowPrivate,
			CredentialRef:          credRef,
		},
	}

	fbEndpoint, _ := cfg["fallback_endpoint_url"].(string)
	if fbEndpoint != "" {
		fbModel, _ := cfg["fallback_model"].(string)
		if fbModel == "" {
			fbModel = model
		}
		fbChannel, _ := cfg["fallback_channel"].(string)
		if fbChannel == "" {
			fbChannel = "fallback"
		}
		candidates = append(candidates, core.Target{
			LogicalModel:           model,
			Model:                  fbModel,
			Channel:                fbChannel,
			Provider:               provider,
			EndpointURL:            fbEndpoint,
			AllowPrivateAuthorized: allowPrivate,
			CredentialRef:          credRef,
		})
	}

	return &RouterBasic{
		id:         id,
		candidates: candidates,
	}, nil
}

func (rb *RouterBasic) Descriptor() core.ComponentDescriptor {
	return RouterBasicDescriptor()
}

func (rb *RouterBasic) Register(r kernel.Registrar) {
	r.BeforeUpstreamAttempt(rb.beforeAttempt)
	r.OnUpstreamAttemptEnd(rb.onAttemptEnd)
}

func (rb *RouterBasic) beforeAttempt(actx *kernel.AttemptContext) kernel.Action {
	idx := actx.AttemptIndex() - 1
	if idx < 0 || idx >= len(rb.candidates) {
		idx = len(rb.candidates) - 1
	}
	target := rb.candidates[idx]
	req := actx.Request().LogicalRequest()
	if req != nil && req.Model != "" {
		target.LogicalModel = req.Model
	}
	if err := actx.SetTarget(target); err != nil {
		return kernel.Reject(err)
	}
	// Verify identity authorization for target model/channel at routing step too.
	id := actx.Request().Identity()
	if !id.AllowsModel(target.Model) || !id.AllowsChannel(target.Channel) {
		return kernel.Reject(core.NewError(core.CodeModelUnauthorized, core.SourceComponent, fmt.Sprintf("tenant %q not authorized for model %q on channel %q", id.TenantID, target.Model, target.Channel), false))
	}
	actx.MarkTargetAuthorized()
	return kernel.Continue()
}

func (rb *RouterBasic) onAttemptEnd(actx *kernel.AttemptContext) kernel.Action {
	if actx.Outcome() != core.AttemptFailed {
		return kernel.Continue()
	}
	err := actx.Error()
	if err != nil && err.Retryable && actx.AttemptIndex() < len(rb.candidates) {
		return kernel.SuggestRetry("retryable upstream failure; fallback candidate available")
	}
	if err != nil && err.Retryable {
		return kernel.SuggestRetry("retryable upstream failure")
	}
	return kernel.Continue()
}
