package kernel

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"llm-gateway/internal/core"
)

// GatewayConfig is the versioned immutable configuration compiled into a Snapshot.
type GatewayConfig struct {
	Version             string                             `json:"version"`
	PolicyVersion       string                             `json:"policy_version"`
	MaxBodyBytes        int64                              `json:"max_body_bytes"`
	MaxAttempts         int                                `json:"max_attempts"`
	MandatoryComponents []string                           `json:"mandatory_components"`
	DefaultPipelineID   string                             `json:"default_pipeline_id,omitempty"`
	ModelCatalog        []core.ModelCatalogEntry           `json:"model_catalog,omitempty"`
	UserGroups          []UserGroupConfig                  `json:"user_groups,omitempty"`
	Tenants             []TenantConfig                     `json:"tenants"`
	APIKeys             []APIKeyConfig                     `json:"api_keys"`
	ComponentInstances  map[string]ComponentInstanceConfig `json:"component_instances,omitempty"`
	Pipelines           []PipelineConfig                   `json:"pipelines"`
	EntrypointMappings  map[string]string                  `json:"entrypoint_mappings,omitempty"`
	ModelMappings       map[string]string                  `json:"model_mappings,omitempty"`
}

type TenantConfig struct {
	ID                string   `json:"id"`
	DefaultPipelineID string   `json:"default_pipeline_id"`
	AllowedPipelines  []string `json:"allowed_pipelines"`
	AllowedModels     []string `json:"allowed_models"`
	AllowedChannels   []string `json:"allowed_channels"`
}

type UserGroupConfig struct {
	ID                string   `json:"id"`
	Name              string   `json:"name,omitempty"`
	TenantID          string   `json:"tenant_id,omitempty"`
	Description       string   `json:"description,omitempty"`
	DefaultPipelineID string   `json:"default_pipeline_id,omitempty"`
	AllowedPipelines  []string `json:"allowed_pipelines,omitempty"`
	AllowedModels     []string `json:"allowed_models,omitempty"`
	AllowedChannels   []string `json:"allowed_channels,omitempty"`
}

type APIKeyConfig struct {
	ID                string    `json:"id"`
	TenantID          string    `json:"tenant_id"`
	SubjectID         string    `json:"subject_id"`
	Role              core.Role `json:"role"`
	KeySHA256         string    `json:"key_sha256"`
	Revoked           bool      `json:"revoked"`
	GroupIDs          []string  `json:"group_ids,omitempty"`
	DefaultPipelineID string    `json:"default_pipeline_id,omitempty"`
	AllowedPipelines  []string  `json:"allowed_pipelines,omitempty"`
	AllowedModels     []string  `json:"allowed_models,omitempty"`
	AllowedChannels   []string  `json:"allowed_channels,omitempty"`
}

type PipelineConfig struct {
	ID            string                    `json:"id"`
	ComponentRefs []string                  `json:"component_refs,omitempty"`
	Components    []ComponentInstanceConfig `json:"components"`
	HookOrder     map[core.HookID][]string  `json:"hook_order,omitempty"`
}

type ComponentInstanceConfig struct {
	ID      string         `json:"id"`
	Type    string         `json:"type"`
	Version string         `json:"version,omitempty"`
	Digest  string         `json:"digest,omitempty"`
	Enabled *bool          `json:"enabled,omitempty"` // default true
	Config  map[string]any `json:"config,omitempty"`
}

func (c ComponentInstanceConfig) IsEnabled() bool {
	if c.Enabled == nil {
		return true
	}
	return *c.Enabled
}

// mountedInstance binds a component instance and its exact registered handlers.
type mountedInstance struct {
	id           string
	compType     string
	comp         Component
	desc         core.ComponentDescriptor
	validatedCfg map[string]any

	h01 []OnRequestHeadersFunc
	h02 []OnRequestReadyFunc
	h03 []BeforeUpstreamAttemptFunc
	h11 []OnUpstreamRequestReadyFunc
	h04 []OnUpstreamHeadersFunc
	h05 []OnUpstreamDataFunc
	h06 []OnUpstreamAttemptEndFunc
	h07 []OnResponseHeadersFunc
	h08 []OnResponseDataFunc
	h09 []OnResponseEndFunc
	h10 []OnRequestCompleteFunc
}

func (m *mountedInstance) OnRequestHeaders(fn OnRequestHeadersFunc)       { m.h01 = append(m.h01, fn) }
func (m *mountedInstance) OnRequestReady(fn OnRequestReadyFunc)           { m.h02 = append(m.h02, fn) }
func (m *mountedInstance) BeforeUpstreamAttempt(fn BeforeUpstreamAttemptFunc) { m.h03 = append(m.h03, fn) }
func (m *mountedInstance) OnUpstreamRequestReady(fn OnUpstreamRequestReadyFunc) { m.h11 = append(m.h11, fn) }
func (m *mountedInstance) OnUpstreamHeaders(fn OnUpstreamHeadersFunc)     { m.h04 = append(m.h04, fn) }
func (m *mountedInstance) OnUpstreamData(fn OnUpstreamDataFunc)           { m.h05 = append(m.h05, fn) }
func (m *mountedInstance) OnUpstreamAttemptEnd(fn OnUpstreamAttemptEndFunc) { m.h06 = append(m.h06, fn) }
func (m *mountedInstance) OnResponseHeaders(fn OnResponseHeadersFunc)     { m.h07 = append(m.h07, fn) }
func (m *mountedInstance) OnResponseData(fn OnResponseDataFunc)           { m.h08 = append(m.h08, fn) }
func (m *mountedInstance) OnResponseEnd(fn OnResponseEndFunc)             { m.h09 = append(m.h09, fn) }
func (m *mountedInstance) OnRequestComplete(fn OnRequestCompleteFunc)     { m.h10 = append(m.h10, fn) }

func (m *mountedInstance) mountedHooks() []core.HookID {
	var hooks []core.HookID
	if len(m.h01) > 0 {
		hooks = append(hooks, core.H01OnRequestHeaders)
	}
	if len(m.h02) > 0 {
		hooks = append(hooks, core.H02OnRequestReady)
	}
	if len(m.h03) > 0 {
		hooks = append(hooks, core.H03BeforeUpstreamAttempt)
	}
	if len(m.h11) > 0 {
		hooks = append(hooks, core.H11OnUpstreamRequestReady)
	}
	if len(m.h04) > 0 {
		hooks = append(hooks, core.H04OnUpstreamHeaders)
	}
	if len(m.h05) > 0 {
		hooks = append(hooks, core.H05OnUpstreamData)
	}
	if len(m.h06) > 0 {
		hooks = append(hooks, core.H06OnUpstreamAttemptEnd)
	}
	if len(m.h07) > 0 {
		hooks = append(hooks, core.H07OnResponseHeaders)
	}
	if len(m.h08) > 0 {
		hooks = append(hooks, core.H08OnResponseData)
	}
	if len(m.h09) > 0 {
		hooks = append(hooks, core.H09OnResponseEnd)
	}
	if len(m.h10) > 0 {
		hooks = append(hooks, core.H10OnRequestComplete)
	}
	return hooks
}

func (m *mountedInstance) hasHook(h core.HookID) bool {
	return slices.Contains(m.mountedHooks(), h)
}

// StreamStage represents a component stage participating in H08 (and optionally H09).
type StreamStage struct {
	InstanceID string
	OnData     []OnResponseDataFunc
	OnEnd      []OnResponseEndFunc
}

// CompiledPipeline is an immutable pre-compiled hook execution plan built at config load time.
type CompiledPipeline struct {
	ID          string
	Instances   map[string]*mountedInstance
	HookChains  map[core.HookID][]*mountedInstance
	StreamChain []StreamStage
	H09Observers []*mountedInstance
}

// ChainDescription is the Web/API-ready representation of an effective compiled pipeline.
type ChainDescription struct {
	PipelineID string                       `json:"pipeline_id"`
	HookOrder  map[core.HookID][]string     `json:"hook_order"`
	Components []ComponentChainDescription  `json:"components"`
}

type ComponentChainDescription struct {
	ID           string            `json:"id"`
	Type         string            `json:"type"`
	Version      string            `json:"version"`
	Digest       string            `json:"digest,omitempty"`
	Source       string            `json:"source,omitempty"`
	Description  string            `json:"description"`
	MountedHooks []core.HookID     `json:"mounted_hooks"`
	Schema       core.ConfigSchema `json:"schema"`
	JSONSchema   map[string]any    `json:"json_schema,omitempty"`
	Config       map[string]any    `json:"config"`
}

// Snapshot is an atomic immutable runtime configuration bundle pinned per request.
type Snapshot struct {
	Version             string
	PolicyVersion       string
	CompiledAt          time.Time
	MaxBodyBytes        int64
	MaxAttempts         int
	MandatoryComponents []string
	DefaultPipelineID   string
	ModelCatalog        []core.ModelCatalogEntry
	UserGroups          map[string]UserGroupConfig
	Tenants             map[string]TenantConfig
	KeysBySHA256        map[string]APIKeyConfig
	Pipelines           map[string]*CompiledPipeline
	EntrypointMappings  map[string]string
	ModelMappings       map[string]string

	allInstances []*mountedInstance
	inflight     atomic.Int64
	drainedCh    chan struct{}
	drainOnce    sync.Once
}

func (s *Snapshot) acquire() {
	s.inflight.Add(1)
}

// DescribeChains returns a deterministic view of all pipelines, hook orders, and component descriptors.
func (s *Snapshot) DescribeChains() []ChainDescription {
	ids := make([]string, 0, len(s.Pipelines))
	for id := range s.Pipelines {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]ChainDescription, 0, len(ids))
	for _, id := range ids {
		p := s.Pipelines[id]
		ho := make(map[core.HookID][]string, len(core.AllHooks))
		for _, h := range core.AllHooks {
			chain := p.HookChains[h]
			names := make([]string, 0, len(chain))
			for _, inst := range chain {
				names = append(names, inst.id)
			}
			ho[h] = names
		}
		compIDs := make([]string, 0, len(p.Instances))
		for cid := range p.Instances {
			compIDs = append(compIDs, cid)
		}
		sort.Strings(compIDs)
		comps := make([]ComponentChainDescription, 0, len(compIDs))
		for _, cid := range compIDs {
			inst := p.Instances[cid]
			comps = append(comps, ComponentChainDescription{
				ID:           inst.id,
				Type:         inst.compType,
				Version:      inst.desc.Version,
				Digest:       inst.desc.Digest,
				Source:       inst.desc.Source,
				Description:  inst.desc.Description,
				MountedHooks: inst.mountedHooks(),
				Schema:       inst.desc.Schema,
				JSONSchema:   inst.desc.JSONSchema,
				Config:       inst.validatedCfg,
			})
		}
		out = append(out, ChainDescription{
			PipelineID: id,
			HookOrder:  ho,
			Components: comps,
		})
	}
	return out
}

// CompileSnapshot validates configuration, schemas, mandatory policies, hook orders, and builds immutable chains.
func CompileSnapshot(cfg GatewayConfig, reg *Registry, deps ComponentDeps) (*Snapshot, error) {
	if cfg.Version == "" {
		return nil, fmt.Errorf("config version is required")
	}
	if cfg.PolicyVersion == "" {
		cfg.PolicyVersion = "v1"
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 4 << 20
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 3
	}

	snap := &Snapshot{
		Version:             cfg.Version,
		PolicyVersion:       cfg.PolicyVersion,
		CompiledAt:          time.Now().UTC(),
		MaxBodyBytes:        cfg.MaxBodyBytes,
		MaxAttempts:         cfg.MaxAttempts,
		MandatoryComponents: append([]string(nil), cfg.MandatoryComponents...),
		DefaultPipelineID:   strings.TrimSpace(cfg.DefaultPipelineID),
		UserGroups:          make(map[string]UserGroupConfig, len(cfg.UserGroups)),
		Tenants:             make(map[string]TenantConfig, len(cfg.Tenants)),
		KeysBySHA256:        make(map[string]APIKeyConfig, len(cfg.APIKeys)),
		Pipelines:           make(map[string]*CompiledPipeline, len(cfg.Pipelines)),
		EntrypointMappings:  cloneStringMap(cfg.EntrypointMappings),
		ModelMappings:       cloneStringMap(cfg.ModelMappings),
		drainedCh:           make(chan struct{}),
	}

	for _, t := range cfg.Tenants {
		if t.ID == "" {
			return nil, fmt.Errorf("tenant id cannot be empty")
		}
		if _, dup := snap.Tenants[t.ID]; dup {
			return nil, fmt.Errorf("duplicate tenant id %q", t.ID)
		}
		snap.Tenants[t.ID] = t
	}
	for _, g := range cfg.UserGroups {
		if strings.TrimSpace(g.ID) == "" {
			return nil, fmt.Errorf("user group id cannot be empty")
		}
		if _, dup := snap.UserGroups[g.ID]; dup {
			return nil, fmt.Errorf("duplicate user group id %q", g.ID)
		}
		if g.TenantID != "" {
			if _, ok := snap.Tenants[g.TenantID]; !ok {
				return nil, fmt.Errorf("user group %q references unknown tenant %q", g.ID, g.TenantID)
			}
		}
		snap.UserGroups[g.ID] = g
	}
	for _, k := range cfg.APIKeys {
		if k.KeySHA256 == "" || k.TenantID == "" {
			return nil, fmt.Errorf("api key %q requires key_sha256 and tenant_id", k.ID)
		}
		if _, ok := snap.Tenants[k.TenantID]; !ok {
			return nil, fmt.Errorf("api key %q references unknown tenant %q", k.ID, k.TenantID)
		}
		for _, gid := range k.GroupIDs {
			grp, ok := snap.UserGroups[gid]
			if !ok {
				return nil, fmt.Errorf("api key %q references unknown group %q", k.ID, gid)
			}
			if grp.TenantID != "" && grp.TenantID != k.TenantID {
				return nil, fmt.Errorf("api key %q (tenant %q) cannot join group %q (tenant %q)", k.ID, k.TenantID, gid, grp.TenantID)
			}
		}
		if _, dup := snap.KeysBySHA256[k.KeySHA256]; dup {
			return nil, fmt.Errorf("duplicate api key digest for %q", k.ID)
		}
		snap.KeysBySHA256[k.KeySHA256] = k
	}

	pipelineIDSet := make(map[string]bool, len(cfg.Pipelines))
	for _, pCfg := range cfg.Pipelines {
		if pCfg.ID == "" {
			return nil, fmt.Errorf("pipeline id cannot be empty")
		}
		if pipelineIDSet[pCfg.ID] {
			return nil, fmt.Errorf("duplicate pipeline id %q", pCfg.ID)
		}
		pipelineIDSet[pCfg.ID] = true
	}

	catalogCopy := make([]core.ModelCatalogEntry, 0, len(cfg.ModelCatalog))
	for i, entry := range cfg.ModelCatalog {
		entry.LogicalModel = strings.TrimSpace(entry.LogicalModel)
		entry.Model = strings.TrimSpace(entry.Model)
		entry.Channel = strings.TrimSpace(entry.Channel)
		entry.Provider = strings.TrimSpace(entry.Provider)
		entry.EndpointURL = strings.TrimSpace(entry.EndpointURL)
		if entry.LogicalModel == "" || entry.Model == "" || entry.Channel == "" || entry.EndpointURL == "" {
			return nil, fmt.Errorf("model_catalog[%d] requires logical_model, model, channel, and endpoint_url", i)
		}
		if entry.Provider == "" {
			entry.Provider = "openai"
		}
		if entry.Weight <= 0 {
			entry.Weight = 1
		}
		for _, pid := range entry.Pipelines {
			if pid == "" || pid == "*" {
				continue
			}
			if !pipelineIDSet[pid] {
				return nil, fmt.Errorf("model_catalog[%d] references unknown pipeline %q", i, pid)
			}
		}
		entry.Pipelines = append([]string(nil), entry.Pipelines...)
		catalogCopy = append(catalogCopy, entry)
	}
	snap.ModelCatalog = catalogCopy

	for _, pCfg := range cfg.Pipelines {
		pDeps := deps
		pDeps.ModelCatalog = filterCatalogForPipeline(catalogCopy, pCfg.ID)
		compiled, instances, err := compilePipeline(pCfg, cfg.ComponentInstances, cfg.MandatoryComponents, reg, pDeps)
		if err != nil {
			// Stop any already-started or instantiated lifecycle components cleanly on failure.
			return nil, fmt.Errorf("pipeline %q: %w", pCfg.ID, err)
		}
		snap.Pipelines[pCfg.ID] = compiled
		snap.allInstances = append(snap.allInstances, instances...)
	}

	// Validate global, group, tenant & key default/allowed pipelines exist.
	if snap.DefaultPipelineID != "" {
		if _, ok := snap.Pipelines[snap.DefaultPipelineID]; !ok {
			return nil, fmt.Errorf("global default_pipeline_id %q does not exist", snap.DefaultPipelineID)
		}
	}
	for _, g := range snap.UserGroups {
		if g.DefaultPipelineID != "" {
			if _, ok := snap.Pipelines[g.DefaultPipelineID]; !ok {
				return nil, fmt.Errorf("user group %q default_pipeline_id %q does not exist", g.ID, g.DefaultPipelineID)
			}
		}
		for _, pid := range g.AllowedPipelines {
			if pid == "" || pid == "*" {
				continue
			}
			if _, ok := snap.Pipelines[pid]; !ok {
				return nil, fmt.Errorf("user group %q allowed_pipelines references unknown pipeline %q", g.ID, pid)
			}
		}
	}
	for _, k := range cfg.APIKeys {
		if k.DefaultPipelineID != "" {
			if _, ok := snap.Pipelines[k.DefaultPipelineID]; !ok {
				return nil, fmt.Errorf("api key %q default_pipeline_id %q does not exist", k.ID, k.DefaultPipelineID)
			}
		}
		for _, pid := range k.AllowedPipelines {
			if pid == "" || pid == "*" {
				continue
			}
			if _, ok := snap.Pipelines[pid]; !ok {
				return nil, fmt.Errorf("api key %q allowed_pipelines references unknown pipeline %q", k.ID, pid)
			}
		}
	}
	for _, t := range cfg.Tenants {
		if t.DefaultPipelineID != "" {
			if _, ok := snap.Pipelines[t.DefaultPipelineID]; !ok {
				return nil, fmt.Errorf("tenant %q default_pipeline_id %q does not exist", t.ID, t.DefaultPipelineID)
			}
		}
	}
	for _, mPid := range cfg.EntrypointMappings {
		if _, ok := snap.Pipelines[mPid]; !ok {
			return nil, fmt.Errorf("entrypoint mapping references unknown pipeline %q", mPid)
		}
	}
	for _, mPid := range cfg.ModelMappings {
		if _, ok := snap.Pipelines[mPid]; !ok {
			return nil, fmt.Errorf("model mapping references unknown pipeline %q", mPid)
		}
	}

	return snap, nil
}

func compilePipeline(pCfg PipelineConfig, globalInstances map[string]ComponentInstanceConfig, mandatoryTypes []string, reg *Registry, deps ComponentDeps) (*CompiledPipeline, []*mountedInstance, error) {
	cp := &CompiledPipeline{
		ID:         pCfg.ID,
		Instances:  make(map[string]*mountedInstance),
		HookChains: make(map[core.HookID][]*mountedInstance, len(core.AllHooks)),
	}

	resolved := make([]ComponentInstanceConfig, 0, len(pCfg.ComponentRefs)+len(pCfg.Components))
	for _, refID := range pCfg.ComponentRefs {
		instCfg, ok := globalInstances[refID]
		if !ok {
			return nil, nil, fmt.Errorf("component_ref %q not found in component_instances", refID)
		}
		if instCfg.ID == "" {
			instCfg.ID = refID
		}
		resolved = append(resolved, instCfg)
	}
	resolved = append(resolved, pCfg.Components...)

	orderedInstances := make([]*mountedInstance, 0, len(resolved))
	presentMandatoryTypes := make(map[string]bool)

	for _, instCfg := range resolved {
		if instCfg.ID == "" || instCfg.Type == "" {
			return nil, nil, fmt.Errorf("component instance requires id and type")
		}
		if _, dup := cp.Instances[instCfg.ID]; dup {
			return nil, nil, fmt.Errorf("duplicate component instance id %q", instCfg.ID)
		}
		if !instCfg.IsEnabled() {
			if slices.Contains(mandatoryTypes, instCfg.Type) {
				return nil, nil, fmt.Errorf("mandatory component %q (%s) cannot be disabled", instCfg.ID, instCfg.Type)
			}
			continue
		}

		comp, validCfg, err := reg.NewInstanceVersioned(instCfg.ID, instCfg.Type, instCfg.Version, instCfg.Digest, instCfg.Config, deps)
		if err != nil {
			return nil, nil, err
		}
		desc := comp.Descriptor()
		desc.Type = instCfg.Type
		mi := &mountedInstance{
			id:           instCfg.ID,
			compType:     instCfg.Type,
			comp:         comp,
			desc:         desc,
			validatedCfg: validCfg,
		}
		comp.Register(mi)
		desc.MountedHooks = mi.mountedHooks()
		mi.desc = desc

		cp.Instances[instCfg.ID] = mi
		orderedInstances = append(orderedInstances, mi)
		presentMandatoryTypes[instCfg.Type] = true
	}

	// Enforce platform mandatory components are present & enabled.
	for _, reqType := range mandatoryTypes {
		if !presentMandatoryTypes[reqType] {
			return nil, nil, fmt.Errorf("mandatory component type %q is missing", reqType)
		}
	}

	// Reject HookOrder entries for unknown hook IDs.
	for h := range pCfg.HookOrder {
		if !slices.Contains(core.AllHooks, h) {
			return nil, nil, fmt.Errorf("unknown hook id %q in hook_order", h)
		}
	}

	// Build each Hook chain (default pipeline order OR validated exact permutation HookOrder).
	for _, h := range core.AllHooks {
		defaultList := make([]*mountedInstance, 0)
		expectedIDs := make(map[string]*mountedInstance)
		for _, inst := range orderedInstances {
			if inst.hasHook(h) {
				defaultList = append(defaultList, inst)
				expectedIDs[inst.id] = inst
			}
		}

		customOrder, hasCustom := pCfg.HookOrder[h]
		if !hasCustom {
			cp.HookChains[h] = defaultList
			continue
		}

		if len(customOrder) != len(defaultList) {
			return nil, nil, fmt.Errorf("hook %s order length %d does not match registered count %d", h, len(customOrder), len(defaultList))
		}
		seen := make(map[string]bool, len(customOrder))
		ordered := make([]*mountedInstance, 0, len(customOrder))
		for _, id := range customOrder {
			if seen[id] {
				return nil, nil, fmt.Errorf("hook %s order has duplicate member %q", h, id)
			}
			inst, ok := expectedIDs[id]
			if !ok {
				return nil, nil, fmt.Errorf("hook %s order references unknown or unmounted member %q", h, id)
			}
			seen[id] = true
			ordered = append(ordered, inst)
		}
		cp.HookChains[h] = ordered
	}

	// Enforce H08 / H09 stream-chain relative order consistency.
	h08Chain := cp.HookChains[core.H08OnResponseData]
	h09Chain := cp.HookChains[core.H09OnResponseEnd]
	h08Pos := make(map[string]int, len(h08Chain))
	for i, inst := range h08Chain {
		h08Pos[inst.id] = i
	}
	lastPos := -1
	for _, inst := range h09Chain {
		if pos, ok := h08Pos[inst.id]; ok {
			if pos < lastPos {
				return nil, nil, fmt.Errorf("H08/H09 order conflict: %q appears out of H08 relative order in H09", inst.id)
			}
			lastPos = pos
		}
	}

	// Build StreamChain ordered by H08, attaching H09 flush handlers if mounted on that stage;
	// non-H08 H09 components become pure end-of-stream observers run after StreamChain EOF.
	h09Set := make(map[string]*mountedInstance, len(h09Chain))
	for _, inst := range h09Chain {
		h09Set[inst.id] = inst
	}
	for _, inst := range h08Chain {
		stage := StreamStage{
			InstanceID: inst.id,
			OnData:     inst.h08,
			OnEnd:      inst.h09,
		}
		cp.StreamChain = append(cp.StreamChain, stage)
	}
	for _, inst := range h09Chain {
		if _, inH08 := h08Pos[inst.id]; !inH08 {
			cp.H09Observers = append(cp.H09Observers, inst)
		}
	}

	// Enforce finite RequiresBefore dependencies (supports "typeA|typeB" alternatives).
	for _, inst := range orderedInstances {
		for _, reqExpr := range inst.desc.RequiresBefore {
			if !anyTypePresent(presentMandatoryTypes, reqExpr) {
				return nil, nil, fmt.Errorf("component %q requires %q to be enabled in pipeline", inst.id, reqExpr)
			}
		}
	}
	for _, h := range core.AllHooks {
		chain := cp.HookChains[h]
		hookHasType := make(map[string]bool, len(chain))
		for _, inst := range chain {
			hookHasType[inst.compType] = true
		}
		seenTypes := make(map[string]bool, len(chain))
		for _, inst := range chain {
			for _, reqExpr := range inst.desc.RequiresBefore {
				if anyTypePresent(hookHasType, reqExpr) && !anyTypePresent(seenTypes, reqExpr) {
					return nil, nil, fmt.Errorf("hook %s: component %q requires %q to execute before it", h, inst.id, reqExpr)
				}
			}
			seenTypes[inst.compType] = true
		}
	}

	return cp, orderedInstances, nil
}

// SnapshotManager manages atomic hot-reload and graceful draining of retired snapshots.
type SnapshotManager struct {
	reg     *Registry
	deps    ComponentDeps
	current atomic.Pointer[Snapshot]
	mu      sync.Mutex
	retired []*Snapshot
}

func NewSnapshotManager(initialCfg GatewayConfig, reg *Registry, deps ComponentDeps) (*SnapshotManager, error) {
	snap, err := CompileSnapshot(initialCfg, reg, deps)
	if err != nil {
		return nil, err
	}
	if err := startSnapshotComponents(context.Background(), snap); err != nil {
		return nil, err
	}
	mgr := &SnapshotManager{reg: reg, deps: deps}
	mgr.current.Store(snap)
	return mgr, nil
}

func (m *SnapshotManager) Current() *Snapshot {
	return m.current.Load()
}

func (m *SnapshotManager) Acquire() *Snapshot {
	snap := m.current.Load()
	snap.acquire()
	return snap
}

func (m *SnapshotManager) Release(snap *Snapshot) {
	if snap == nil {
		return
	}
	if snap.inflight.Add(-1) == 0 {
		// Check if snapshot is no longer current -> signal drained.
		if m.current.Load() != snap {
			snap.drainOnce.Do(func() { close(snap.drainedCh) })
		}
	}
}

// Reload compiles and validates cfg before atomically swapping; on error, active snapshot stays unchanged.
func (m *SnapshotManager) Reload(ctx context.Context, cfg GatewayConfig, drainTimeout time.Duration) error {
	newSnap, err := CompileSnapshot(cfg, m.reg, m.deps)
	if err != nil {
		return err
	}
	if err := startSnapshotComponents(ctx, newSnap); err != nil {
		_ = stopSnapshotComponents(context.Background(), newSnap)
		return err
	}

	m.mu.Lock()
	oldSnap := m.current.Swap(newSnap)
	if oldSnap != nil {
		m.retired = append(m.retired, oldSnap)
	}
	m.mu.Unlock()

	if oldSnap != nil {
		if oldSnap.inflight.Load() == 0 {
			oldSnap.drainOnce.Do(func() { close(oldSnap.drainedCh) })
		}
		go func(s *Snapshot) {
			timer := time.NewTimer(drainTimeout)
			defer timer.Stop()
			select {
			case <-s.drainedCh:
			case <-timer.C:
			}
			_ = stopSnapshotComponents(context.Background(), s)
		}(oldSnap)
	}
	return nil
}

// HasPackageReference reports whether this Snapshot pins any instance of (compType, version, digest).
func (s *Snapshot) HasPackageReference(compType, version, digest string) bool {
	if s == nil {
		return false
	}
	for _, inst := range s.allInstances {
		if inst.compType == compType && (version == "" || inst.desc.Version == version) {
			if digest == "" || inst.desc.Digest == "" || inst.desc.Digest == digest {
				return true
			}
		}
	}
	return false
}

// HasPackageReference reports whether the active snapshot or any non-drained retired snapshot still holds a package reference.
func (m *SnapshotManager) HasPackageReference(compType, version, digest string) bool {
	if m == nil {
		return false
	}
	if m.Current().HasPackageReference(compType, version, digest) {
		return true
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, r := range m.retired {
		select {
		case <-r.drainedCh:
			continue
		default:
			if r.HasPackageReference(compType, version, digest) {
				return true
			}
		}
	}
	return false
}

// Shutdown stops the active snapshot's lifecycle components after waiting up to drainTimeout.
func (m *SnapshotManager) Shutdown(ctx context.Context) error {
	snap := m.current.Load()
	if snap == nil {
		return nil
	}
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	for snap.inflight.Load() > 0 {
		select {
		case <-ctx.Done():
			return stopSnapshotComponents(context.Background(), snap)
		case <-deadline.C:
			return stopSnapshotComponents(context.Background(), snap)
		case <-time.After(10 * time.Millisecond):
		}
	}
	return stopSnapshotComponents(ctx, snap)
}

func startSnapshotComponents(ctx context.Context, snap *Snapshot) error {
	for i, inst := range snap.allInstances {
		if lc, ok := inst.comp.(Lifecycle); ok {
			if err := lc.Start(ctx); err != nil {
				for j := i - 1; j >= 0; j-- {
					if prev, ok := snap.allInstances[j].comp.(Lifecycle); ok {
						_ = prev.Stop(ctx)
					}
				}
				return fmt.Errorf("start component %q: %w", inst.id, err)
			}
		}
	}
	return nil
}

func stopSnapshotComponents(ctx context.Context, snap *Snapshot) error {
	var firstErr error
	for i := len(snap.allInstances) - 1; i >= 0; i-- {
		if lc, ok := snap.allInstances[i].comp.(Lifecycle); ok {
			if err := lc.Stop(ctx); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// HashAPIKey computes the SHA-256 hex digest used to store and verify API keys.
func HashAPIKey(rawKey string) string {
	sum := sha256.Sum256([]byte(rawKey))
	return hex.EncodeToString(sum[:])
}

func anyTypePresent(m map[string]bool, expr string) bool {
	for _, alt := range strings.Split(expr, "|") {
		if m[strings.TrimSpace(alt)] {
			return true
		}
	}
	return false
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func filterCatalogForPipeline(catalog []core.ModelCatalogEntry, pipelineID string) []core.ModelCatalogEntry {
	if len(catalog) == 0 {
		return nil
	}
	var out []core.ModelCatalogEntry
	for _, entry := range catalog {
		if len(entry.Pipelines) == 0 || slicesContains(entry.Pipelines, "*") || slicesContains(entry.Pipelines, pipelineID) {
			out = append(out, entry)
		}
	}
	return out
}
