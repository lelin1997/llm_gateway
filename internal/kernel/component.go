package kernel

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/lelin1997/llm_gateway/internal/core"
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
	Metrics      core.MetricsSink
	Audit        core.AuditSink
	Quota        core.QuotaService
	AuxClient    core.AuxiliaryClient
	ModelCatalog []core.ModelCatalogEntry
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

// Registry stores compile-time and dynamically installed Component factories and descriptors.
type Registry struct {
	mu        sync.RWMutex
	types     map[string]registeredType
	versioned map[string]registeredType // key: compType + "@" + version
}

func NewRegistry() *Registry {
	return &Registry{
		types:     make(map[string]registeredType),
		versioned: make(map[string]registeredType),
	}
}

func enrichDescriptor(compType string, desc core.ComponentDescriptor) core.ComponentDescriptor {
	desc.Type = compType
	if len(desc.JSONSchema) == 0 {
		desc.JSONSchema = core.ConfigSchemaToJSONSchema(desc.Schema)
	}
	if desc.Source == "" {
		desc.Source = "builtin"
	}
	return desc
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
	desc = enrichDescriptor(compType, desc)
	rt := registeredType{
		factory: factory,
		desc:    desc,
	}
	r.types[compType] = rt
	if desc.Version != "" {
		r.versioned[compType+"@"+desc.Version] = rt
	}
	return nil
}

// RegisterVersioned registers or updates a versioned Worker component factory (keeping prior versions intact for parallel reload/rollback).
func (r *Registry) RegisterVersioned(compType, version string, factory Factory, desc core.ComponentDescriptor) error {
	if compType == "" || version == "" || factory == nil {
		return fmt.Errorf("component type, version, and factory are required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, exists := r.types[compType]; exists && existing.desc.Source == "builtin" {
		return fmt.Errorf("cannot override builtin component %q", compType)
	}
	desc.Version = version
	if desc.Source == "" {
		desc.Source = "worker_zip"
	}
	desc = enrichDescriptor(compType, desc)
	rt := registeredType{
		factory: factory,
		desc:    desc,
	}
	r.versioned[compType+"@"+version] = rt
	r.types[compType] = rt
	return nil
}

// UnregisterVersion removes an installed versioned component package from future config compilations.
func (r *Registry) UnregisterVersion(compType, version string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.versioned, compType+"@"+version)
	if cur, ok := r.types[compType]; ok && cur.desc.Version == version && cur.desc.Source != "builtin" {
		delete(r.types, compType)
		// Fall back to another installed version of compType if present
		var bestVer string
		var bestRT registeredType
		prefix := compType + "@"
		for k, rt := range r.versioned {
			if len(k) > len(prefix) && k[:len(prefix)] == prefix && rt.desc.Version > bestVer {
				bestVer = rt.desc.Version
				bestRT = rt
			}
		}
		if bestVer != "" {
			r.types[compType] = bestRT
		}
	}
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

// DescriptorVersion returns the descriptor for a specific version of a component type.
func (r *Registry) DescriptorVersion(compType, version string) (core.ComponentDescriptor, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if version != "" {
		if rt, ok := r.versioned[compType+"@"+version]; ok {
			return rt.desc, true
		}
	}
	rt, ok := r.types[compType]
	if !ok {
		return core.ComponentDescriptor{}, false
	}
	if version != "" && rt.desc.Version != version {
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
	return r.NewInstanceVersioned(instanceID, compType, "", "", rawCfg, deps)
}

// NewInstanceVersioned instantiates a specific (optional) component version and verifies digest when pinned.
func (r *Registry) NewInstanceVersioned(instanceID, compType, version, digest string, rawCfg map[string]any, deps ComponentDeps) (Component, map[string]any, error) {
	r.mu.RLock()
	var rt registeredType
	var ok bool
	if version != "" {
		rt, ok = r.versioned[compType+"@"+version]
	} else {
		rt, ok = r.types[compType]
	}
	r.mu.RUnlock()
	if !ok {
		if version != "" {
			return nil, nil, fmt.Errorf("component %q version %q is not installed", compType, version)
		}
		return nil, nil, fmt.Errorf("unknown component type %q", compType)
	}
	if digest != "" && rt.desc.Digest != "" && digest != rt.desc.Digest {
		return nil, nil, fmt.Errorf("component %q (%s) digest mismatch: config=%s installed=%s", instanceID, compType, digest, rt.desc.Digest)
	}

	var validatedCfg map[string]any
	var err error
	if len(rt.desc.JSONSchema) > 0 && len(rt.desc.Schema.Fields) == 0 {
		validatedCfg, err = core.ValidateAndApplyJSONSchema(rt.desc.JSONSchema, rawCfg)
	} else if len(rt.desc.Schema.Fields) > 0 || !rt.desc.Schema.AllowUnknown {
		validatedCfg, err = core.ValidateAndApplyDefaults(rt.desc.Schema, rawCfg)
	} else {
		validatedCfg, err = core.ValidateAndApplyJSONSchema(rt.desc.JSONSchema, rawCfg)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("component %q (%s) config invalid: %w", instanceID, compType, err)
	}
	comp, err := rt.factory(instanceID, validatedCfg, deps)
	if err != nil {
		return nil, nil, fmt.Errorf("component %q (%s) init failed: %w", instanceID, compType, err)
	}
	return comp, validatedCfg, nil
}
