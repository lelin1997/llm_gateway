package components

import (
	"fmt"
	"slices"
	"strings"

	"llm-gateway/internal/core"
	"llm-gateway/internal/kernel"
)

const AutoModelType = "auto_model"

// AutoModel classifies requests via rule-based heuristics (tool > structured > long_context > code > simple)
// and selects the first available AND tenant-authorized candidate model.
type AutoModel struct {
	id                string
	triggerModel      string
	longContextChars  int
	simpleModels      []string
	codeModels        []string
	longContextModels []string
	toolModels        []string
	structuredModels  []string
	unavailableModels []string
	deps              kernel.ComponentDeps
}

func AutoModelDescriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{
		Type:        AutoModelType,
		Version:     "1.0.0",
		Description: "Rule-based request classifier and capability/permission-aware Auto Model selector",
		Schema: core.ConfigSchema{
			Fields: []core.FieldSchema{
				{Name: "trigger_model", Type: core.FieldString, Default: "auto", Description: "Logical model alias triggering Auto Model selection"},
				{Name: "long_context_chars", Type: core.FieldInt, Default: 4000, Min: core.PtrFloat64(100), Max: core.PtrFloat64(1000000)},
				{Name: "simple_models", Type: core.FieldStringSlice, Default: []string{"gpt-4o-mini"}},
				{Name: "code_models", Type: core.FieldStringSlice, Default: []string{"claude-3-5-sonnet", "gpt-4o-mini"}},
				{Name: "long_context_models", Type: core.FieldStringSlice, Default: []string{"claude-3-5-sonnet", "gpt-4o"}},
				{Name: "tool_models", Type: core.FieldStringSlice, Default: []string{"gpt-4o", "gpt-4o-mini"}},
				{Name: "structured_models", Type: core.FieldStringSlice, Default: []string{"gpt-4o", "gpt-4o-mini"}},
				{Name: "unavailable_models", Type: core.FieldStringSlice, Default: []string{}},
			},
		},
		MountedHooks: []core.HookID{core.H02OnRequestReady},
	}
}

func NewAutoModel(id string, cfg map[string]any, deps kernel.ComponentDeps) (kernel.Component, error) {
	trig, _ := cfg["trigger_model"].(string)
	lc, _ := cfg["long_context_chars"].(int)
	simple, _ := cfg["simple_models"].([]string)
	code, _ := cfg["code_models"].([]string)
	longCtx, _ := cfg["long_context_models"].([]string)
	tools, _ := cfg["tool_models"].([]string)
	structured, _ := cfg["structured_models"].([]string)
	unavail, _ := cfg["unavailable_models"].([]string)

	return &AutoModel{
		id:                id,
		triggerModel:      trig,
		longContextChars:  lc,
		simpleModels:      simple,
		codeModels:        code,
		longContextModels: longCtx,
		toolModels:        tools,
		structuredModels:  structured,
		unavailableModels: unavail,
		deps:              deps,
	}, nil
}

func (a *AutoModel) Descriptor() core.ComponentDescriptor {
	return AutoModelDescriptor()
}

func (a *AutoModel) Register(r kernel.Registrar) {
	r.OnRequestReady(a.onRequestReady)
}

func (a *AutoModel) onRequestReady(rctx *kernel.RequestContext) kernel.Action {
	req := rctx.LogicalRequest()
	if req == nil || req.Model != a.triggerModel {
		return kernel.Continue()
	}

	taskClass, candidates := a.classify(req)
	id := rctx.Identity()

	var chosen string
	for _, candidate := range candidates {
		if slices.Contains(a.unavailableModels, candidate) {
			continue
		}
		if !id.AllowsModel(candidate) {
			continue
		}
		chosen = candidate
		break
	}
	if chosen == "" {
		return kernel.Reject(core.NewError(
			core.CodeModelUnauthorized,
			core.SourceComponent,
			fmt.Sprintf("auto_model found no available authorized model for task class %q", taskClass),
			false,
		))
	}

	updated := req.Clone()
	updated.Model = chosen
	if err := rctx.SetLogicalRequest(updated); err != nil {
		return kernel.Reject(err)
	}

	st := rctx.ComponentState(a.id)
	st["task_class"] = taskClass
	st["selected_model"] = chosen

	if a.deps.Metrics != nil {
		a.deps.Metrics.IncCounter("auto_model_selections_total", map[string]string{
			"task_class": taskClass,
			"model":      chosen,
		}, 1)
	}
	return kernel.Continue()
}

func (a *AutoModel) classify(req *core.LogicalRequest) (string, []string) {
	if len(req.Tools) > 0 {
		return "tool", a.toolModels
	}
	if req.ResponseFormat != nil && (req.ResponseFormat.Type == "json_schema" || req.ResponseFormat.Type == "json_object") {
		return "structured", a.structuredModels
	}
	totalChars := 0
	var fullText strings.Builder
	for _, m := range req.Messages {
		s := fmt.Sprintf("%v", m.Content)
		totalChars += len(s)
		fullText.WriteString(strings.ToLower(s))
		fullText.WriteByte(' ')
	}
	if totalChars >= a.longContextChars {
		return "long_context", a.longContextModels
	}
	txt := fullText.String()
	for _, kw := range []string{"```", "func ", "def ", "class ", "sql", "refactor", "debug", "compile", "golang", "python", "algorithm"} {
		if strings.Contains(txt, kw) {
			return "code", a.codeModels
		}
	}
	return "simple", a.simpleModels
}
