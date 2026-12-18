package components

import (
	"hash/fnv"
	"slices"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
)

const TrafficCanaryType = "traffic_canary"

// TrafficCanary deterministically routes a configured traffic percentage or tenant list to a canary model.
type TrafficCanary struct {
	id            string
	sourceModel   string
	canaryModel   string
	canaryPercent int
	canaryTenants []string
	deps          kernel.ComponentDeps
}

func TrafficCanaryDescriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{
		Type:        TrafficCanaryType,
		Version:     "1.0.0",
		Description: "内置轻量灰度分流器，按固定比例或租户白名单将指定模型流量切分到灰度目标",
		Schema: core.ConfigSchema{
			Fields: []core.FieldSchema{
				{Name: "source_model", Type: core.FieldString, Required: true, Description: "参与灰度分流的入口基础模型名"},
				{Name: "canary_model", Type: core.FieldString, Required: true, Description: "命中灰度后切换到的新目标模型名"},
				{Name: "canary_percent", Type: core.FieldInt, Default: 10, Min: core.PtrFloat64(0), Max: core.PtrFloat64(100)},
				{Name: "canary_tenants", Type: core.FieldStringSlice, Default: []string{}},
			},
		},
		MountedHooks: []core.HookID{core.H02OnRequestReady},
	}
}

func NewTrafficCanary(id string, cfg map[string]any, deps kernel.ComponentDeps) (kernel.Component, error) {
	src, _ := cfg["source_model"].(string)
	dst, _ := cfg["canary_model"].(string)
	pct, _ := cfg["canary_percent"].(int)
	tenants, _ := cfg["canary_tenants"].([]string)

	return &TrafficCanary{
		id:            id,
		sourceModel:   src,
		canaryModel:   dst,
		canaryPercent: pct,
		canaryTenants: tenants,
		deps:          deps,
	}, nil
}

func (t *TrafficCanary) Descriptor() core.ComponentDescriptor {
	return TrafficCanaryDescriptor()
}

func (t *TrafficCanary) Register(r kernel.Registrar) {
	r.OnRequestReady(t.onRequestReady)
}

func (t *TrafficCanary) onRequestReady(rctx *kernel.RequestContext) kernel.Action {
	req := rctx.LogicalRequest()
	if req == nil || req.Model != t.sourceModel {
		return kernel.Continue()
	}

	id := rctx.Identity()
	// Must respect tenant model authorization before switching to canary model.
	if !id.AllowsModel(t.canaryModel) {
		return kernel.Continue()
	}

	selectedCanary := false
	if len(t.canaryTenants) > 0 && slices.Contains(t.canaryTenants, id.TenantID) {
		selectedCanary = true
	} else if t.canaryPercent > 0 {
		h := fnv.New32a()
		_, _ = h.Write([]byte(id.TenantID + ":" + id.SubjectID + ":" + rctx.RequestID()))
		bucket := int(h.Sum32() % 100)
		if bucket < t.canaryPercent {
			selectedCanary = true
		}
	}

	if !selectedCanary {
		return kernel.Continue()
	}

	updated := req.Clone()
	updated.Model = t.canaryModel
	if err := rctx.SetLogicalRequest(updated); err != nil {
		return kernel.Reject(err)
	}
	rctx.ComponentState(t.id)["canary_routed"] = true
	if t.deps.Metrics != nil {
		t.deps.Metrics.IncCounter("gateway_canary_routed_total", map[string]string{
			"source": t.sourceModel,
			"canary": t.canaryModel,
			"tenant": id.TenantID,
		}, 1)
	}
	return kernel.Continue()
}
