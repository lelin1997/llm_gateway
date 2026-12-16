package components

import (
	"fmt"

	"llm-gateway/internal/core"
	"llm-gateway/internal/kernel"
)

const RequestCostPredictorType = "request_cost_predictor"

// RequestCostPredictor is an acceptance-required multi-hook component built without modifying Kernel.
// It uses isolated ComponentState, typed ConfigSchema, MetricsSink, and executes across H02/H03/H06/H10.
type RequestCostPredictor struct {
	id                  string
	pricePer1KInputUSD  float64
	pricePer1KOutputUSD float64
	maxEstimatedCostUSD float64
	defaultOutputTokens int
	deps                kernel.ComponentDeps
}

func RequestCostPredictorDescriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{
		Type:        RequestCostPredictorType,
		Version:     "1.0.0",
		Description: "Predicts request cost before upstream dispatch, enforces budget cap, and reports prediction metrics",
		Schema: core.ConfigSchema{
			Fields: []core.FieldSchema{
				{Name: "price_per_1k_input_tokens", Type: core.FieldFloat, Default: 0.002, Min: core.PtrFloat64(0), Max: core.PtrFloat64(1000), Description: "USD per 1K prompt tokens"},
				{Name: "price_per_1k_output_tokens", Type: core.FieldFloat, Default: 0.006, Min: core.PtrFloat64(0), Max: core.PtrFloat64(1000), Description: "USD per 1K completion tokens"},
				{Name: "max_estimated_cost_usd", Type: core.FieldFloat, Default: 1.0, Min: core.PtrFloat64(0.0001), Max: core.PtrFloat64(10000), Description: "Maximum permitted estimated cost per request in USD"},
				{Name: "default_output_tokens", Type: core.FieldInt, Default: 256, Min: core.PtrFloat64(1), Max: core.PtrFloat64(128000), Description: "Fallback expected output tokens when max_tokens is omitted"},
			},
		},
		MountedHooks: []core.HookID{
			core.H02OnRequestReady,
			core.H03BeforeUpstreamAttempt,
			core.H06OnUpstreamAttemptEnd,
			core.H10OnRequestComplete,
		},
	}
}

func NewRequestCostPredictor(id string, cfg map[string]any, deps kernel.ComponentDeps) (kernel.Component, error) {
	inPrice, _ := cfg["price_per_1k_input_tokens"].(float64)
	outPrice, _ := cfg["price_per_1k_output_tokens"].(float64)
	maxCost, _ := cfg["max_estimated_cost_usd"].(float64)
	defOut, _ := cfg["default_output_tokens"].(int)

	return &RequestCostPredictor{
		id:                  id,
		pricePer1KInputUSD:  inPrice,
		pricePer1KOutputUSD: outPrice,
		maxEstimatedCostUSD: maxCost,
		defaultOutputTokens: defOut,
		deps:                deps,
	}, nil
}

func (p *RequestCostPredictor) Descriptor() core.ComponentDescriptor {
	return RequestCostPredictorDescriptor()
}

func (p *RequestCostPredictor) Register(r kernel.Registrar) {
	r.OnRequestReady(p.onRequestReady)
	r.BeforeUpstreamAttempt(p.beforeAttempt)
	r.OnUpstreamAttemptEnd(p.onAttemptEnd)
	r.OnRequestComplete(p.onRequestComplete)
}

func (p *RequestCostPredictor) onRequestReady(rctx *kernel.RequestContext) kernel.Action {
	req := rctx.LogicalRequest()
	if req == nil {
		return kernel.Continue()
	}

	charCount := 0
	for _, m := range req.Messages {
		charCount += len(fmt.Sprintf("%v", m.Content))
	}
	estIn := (charCount + 3) / 4
	if estIn < 1 {
		estIn = 1
	}
	estOut := req.MaxTokens
	if estOut <= 0 {
		estOut = p.defaultOutputTokens
	}
	estUSD := (float64(estIn)/1000.0)*p.pricePer1KInputUSD + (float64(estOut)/1000.0)*p.pricePer1KOutputUSD

	st := rctx.ComponentState(p.id)
	st["estimated_input_tokens"] = estIn
	st["estimated_output_tokens"] = estOut
	st["estimated_cost_usd"] = estUSD

	if estUSD > p.maxEstimatedCostUSD {
		return kernel.Reject(core.NewError(
			core.CodeQuotaExceeded,
			core.SourceComponent,
			fmt.Sprintf("estimated request cost %.6f USD exceeds limit %.6f USD", estUSD, p.maxEstimatedCostUSD),
			false,
		))
	}
	return kernel.Continue()
}

func (p *RequestCostPredictor) beforeAttempt(actx *kernel.AttemptContext) kernel.Action {
	st := actx.Request().ComponentState(p.id)
	estUSD, _ := st["estimated_cost_usd"].(float64)
	if p.deps.Metrics != nil {
		p.deps.Metrics.ObserveHistogram("cost_predictor_estimated_usd", map[string]string{
			"component": p.id,
			"tenant":    actx.Request().Identity().TenantID,
		}, estUSD)
	}
	return kernel.Continue()
}

func (p *RequestCostPredictor) onAttemptEnd(actx *kernel.AttemptContext) kernel.Action {
	u := actx.AttemptUsage()
	actualUSD := (float64(u.PromptTokens)/1000.0)*p.pricePer1KInputUSD + (float64(u.CompletionTokens)/1000.0)*p.pricePer1KOutputUSD
	st := actx.Request().ComponentState(p.id)
	prev, _ := st["accumulated_actual_usd"].(float64)
	st["accumulated_actual_usd"] = prev + actualUSD
	return kernel.Continue()
}

func (p *RequestCostPredictor) onRequestComplete(rctx *kernel.RequestContext) kernel.Action {
	st := rctx.ComponentState(p.id)
	actualUSD, _ := st["accumulated_actual_usd"].(float64)
	if p.deps.Metrics != nil {
		p.deps.Metrics.ObserveHistogram("cost_predictor_actual_usd", map[string]string{
			"component": p.id,
			"tenant":    rctx.Identity().TenantID,
		}, actualUSD)
	}
	return kernel.Continue()
}
