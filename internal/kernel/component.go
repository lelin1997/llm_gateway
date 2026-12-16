package kernel

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"llm-gateway/internal/core"
)

// Typed Hook handler signatures.
type (
	OnRequestHeadersFunc       func(ctx *RequestContext) Action
	OnRequestReadyFunc         func(ctx *RequestContext) Action
	BeforeUpstreamAttemptFunc  func(ctx *AttemptContext) Action
	OnUpstreamRequestReadyFunc func(ctx *AttemptContext) Action
	OnUpstreamHeadersFunc      func(ctx *AttemptContext) Action
	OnUpstreamDataFunc         func(ctx *AttemptContext, ev core.StreamEvent) Action
	OnUpstreamAttemptEndFunc   func(ctx *AttemptContext) Action
	OnResponseHeadersFunc      func(ctx *StreamContext) Action
	OnResponseDataFunc         func(ctx *StreamContext, ev core.StreamEvent) ([]core.StreamEvent, Action)
	OnResponseEndFunc          func(ctx *StreamContext) ([]core.StreamEvent, Action)
	OnRequestCompleteFunc      func(ctx *RequestContext) Action
)

// Registrar lets a Component declare its exact typed Hook handlers at build/load time.
type Registrar interface {
	OnRequestHeaders(fn OnRequestHeadersFunc)
	OnRequestReady(fn OnRequestReadyFunc)
	BeforeUpstreamAttempt(fn BeforeUpstreamAttemptFunc)
	OnUpstreamRequestReady(fn OnUpstreamRequestReadyFunc)
	OnUpstreamHeaders(fn OnUpstreamHeadersFunc)
	OnUpstreamData(fn OnUpstreamDataFunc)
	OnUpstreamAttemptEnd(fn OnUpstreamAttemptEndFunc)
	OnResponseHeaders(fn OnResponseHeadersFunc)
	OnResponseData(fn OnResponseDataFunc)
	OnResponseEnd(fn OnResponseEndFunc)
	OnRequestComplete(fn OnRequestCompleteFunc)
}

// ComponentDeps provides strictly bounded Core Services to Components (never CredentialStore or ResponseWriter).
type ComponentDeps struct {
	Metrics   core.MetricsSink
	Audit     core.AuditSink
	Quota     core.QuotaService
	AuxClient core.AuxiliaryClient
}

// Component is implemented by every governance module.
type Component interface {
	Descriptor() core.ComponentDescriptor
	Register(r Registrar)
}

// Lifecycle is optionally implemented by stateful components needing Start/Stop management.
type Lifecycle interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

// Factory constructs a typed Component instance from validated configuration.
type Factory func(instanceID string, cfg map[string]any, deps ComponentDeps) (Component, error)

type registeredType struct {
	factory Factory
	desc    core.ComponentDescriptor
}

// Registry stores compile-time registered Component factories and descriptors.
type Registry struct {
	mu    sync.RWMutex
	types map[string]registeredType
}

func NewRegistry() *Registry {
	return &Registry{
		types: make(map[string]registeredType),
	}
}

// Register registers a Component type and its static descriptor.
func (r *Registry) Register(compType string, factory Factory, desc core.ComponentDescriptor) error {
	if compType == "" || factory == nil {
		return fmt.Errorf("component type and factory are required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.types[compType]; exists {
		return fmt.Errorf("component type %q already registered", compType)
	}
	desc.Type = compType
	r.types[compType] = registeredType{
		factory: factory,
		desc:    desc,
	}
	return nil
}

// Descriptor returns the static descriptor for a component type.
func (r *Registry) Descriptor(compType string) (core.ComponentDescriptor, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	rt, ok := r.types[compType]
	if !ok {
		return core.ComponentDescriptor{}, false
	}
	return rt.desc, true
}

// ListDescriptors returns sorted descriptors for all registered component types.
func (r *Registry) ListDescriptors() []core.ComponentDescriptor {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]core.ComponentDescriptor, 0, len(r.types))
	for _, rt := range r.types {
		out = append(out, rt.desc)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Type < out[j].Type })
	return out
}

// NewInstance validates config against schema, applies defaults, and instantiates the Component.
func (r *Registry) NewInstance(instanceID, compType string, rawCfg map[string]any, deps ComponentDeps) (Component, map[string]any, error) {
	r.mu.RLock()
	rt, ok := r.types[compType]
	r.mu.RUnlock()
	if !ok {
		return nil, nil, fmt.Errorf("unknown component type %q", compType)
	}
	validatedCfg, err := core.ValidateAndApplyDefaults(rt.desc.Schema, rawCfg)
	if err != nil {
		return nil, nil, fmt.Errorf("component %q (%s) config invalid: %w", instanceID, compType, err)
	}
	comp, err := rt.factory(instanceID, validatedCfg, deps)
	if err != nil {
		return nil, nil, fmt.Errorf("component %q (%s) init failed: %w", instanceID, compType, err)
	}
	return comp, validatedCfg, nil
}
