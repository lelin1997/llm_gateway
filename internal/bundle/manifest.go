package bundle

import (
	"fmt"
	"path"
	"regexp"
	"runtime"
	"slices"
	"strings"

	"github.com/lelin1997/llm_gateway/internal/core"
	sdk "github.com/lelin1997/llm_gateway/pkg/componentsdk"
)

var validComponentIDRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{1,62}$`)

var allowedServices = []string{
	"approved_detector_call",
	"inc_metric",
	"record_audit",
	"telemetry_batch",
	"scoped_state",
}

// PlatformEntry declares one precompiled Worker entrypoint for a target OS/Arch pair.
type PlatformEntry struct {
	OS         string `yaml:"os" json:"os"`
	Arch       string `yaml:"arch" json:"arch"`
	Entrypoint string `yaml:"entrypoint" json:"entrypoint"`
}

func (p PlatformEntry) Key() string {
	return p.OS + "/" + p.Arch
}

// Manifest declares the packaging, compatibility, Hook, Field, Service, Observability, State & Dashboard contract inside a component ZIP.
type Manifest struct {
	ID                string                  `yaml:"id" json:"id"`
	Version           string                  `yaml:"version" json:"version"`
	SDKProtocol       string                  `yaml:"sdk_protocol" json:"sdk_protocol"`
	Platform          string                  `yaml:"platform,omitempty" json:"platform,omitempty"`
	Entrypoint        string                  `yaml:"entrypoint,omitempty" json:"entrypoint,omitempty"`
	Platforms         []PlatformEntry         `yaml:"platforms,omitempty" json:"platforms,omitempty"`
	Hooks             []string                `yaml:"hooks" json:"hooks"`
	Services          []string                `yaml:"services,omitempty" json:"services,omitempty"`
	Capabilities      []core.CapabilityDecl   `yaml:"capabilities,omitempty" json:"capabilities,omitempty"`
	RequiresBefore    []string                `yaml:"requires_before,omitempty" json:"requires_before,omitempty"`
	AllowedFields     map[string][]string     `yaml:"allowed_fields,omitempty" json:"allowed_fields,omitempty"`
	SchemaFile        string                  `yaml:"schema" json:"schema"`
	DefaultConfigFile string                  `yaml:"default_config,omitempty" json:"default_config,omitempty"`
	Observability     *core.ObservabilitySpec `yaml:"observability,omitempty" json:"observability,omitempty"`
	StateViews        []core.StateViewSpec    `yaml:"state_views,omitempty" json:"state_views,omitempty"`
	Dashboard         *core.DashboardSpec     `yaml:"dashboard,omitempty" json:"dashboard,omitempty"`
	Description       string                  `yaml:"description,omitempty" json:"description,omitempty"`
}

func (m *Manifest) NormalizedHooks() ([]core.HookID, error) {
	seen := make(map[core.HookID]bool)
	out := make([]core.HookID, 0, len(m.Hooks))
	for _, raw := range m.Hooks {
		hid, ok := sdk.NormalizeHook(strings.TrimSpace(raw))
		if !ok {
			return nil, fmt.Errorf("unknown hook %q in manifest", raw)
		}
		chid := core.HookID(hid)
		if seen[chid] {
			return nil, fmt.Errorf("duplicate hook %q in manifest", raw)
		}
		seen[chid] = true
		out = append(out, chid)
	}
	return out, nil
}

// NormalizedPlatforms returns the deduplicated list of platform->entrypoint pairs, normalizing legacy
// single-platform manifests into one entry and rejecting conflicts with multi-platform declarations.
func (m *Manifest) NormalizedPlatforms() ([]PlatformEntry, error) {
	hasLegacy := strings.TrimSpace(m.Platform) != "" || strings.TrimSpace(m.Entrypoint) != ""
	hasMulti := len(m.Platforms) > 0

	var entries []PlatformEntry
	if hasMulti {
		if hasLegacy {
			// Allow matching legacy fields only if single-entry identical; otherwise reject ambiguous manifest.
			if len(m.Platforms) != 1 || m.Platform != m.Platforms[0].Key() || m.Entrypoint != m.Platforms[0].Entrypoint {
				return nil, fmt.Errorf("manifest mixes conflicting legacy platform/entrypoint with platforms list")
			}
		}
		entries = append(entries, m.Platforms...)
	} else if hasLegacy {
		parts := strings.Split(strings.TrimSpace(m.Platform), "/")
		if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
			return nil, fmt.Errorf("invalid platform %q (expected os/arch)", m.Platform)
		}
		entries = append(entries, PlatformEntry{
			OS:         strings.TrimSpace(parts[0]),
			Arch:       strings.TrimSpace(parts[1]),
			Entrypoint: strings.TrimSpace(m.Entrypoint),
		})
	} else {
		return nil, fmt.Errorf("manifest must declare platform/entrypoint or platforms list")
	}

	seen := make(map[string]bool, len(entries))
	out := make([]PlatformEntry, 0, len(entries))
	for _, e := range entries {
		e.OS = strings.TrimSpace(e.OS)
		e.Arch = strings.TrimSpace(e.Arch)
		e.Entrypoint = strings.TrimSpace(e.Entrypoint)
		if e.OS == "" || e.Arch == "" {
			return nil, fmt.Errorf("platform entry requires os and arch")
		}
		k := e.Key()
		if seen[k] {
			return nil, fmt.Errorf("duplicate platform entry %q", k)
		}
		seen[k] = true
		if err := validateEntrypointPath(e.Entrypoint); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, nil
}

func validateEntrypointPath(ep string) error {
	if ep == "" || strings.HasPrefix(ep, "/") || strings.Contains(ep, "\\") {
		return fmt.Errorf("invalid entrypoint path %q", ep)
	}
	cleanEP := path.Clean(ep)
	if cleanEP != ep || !strings.HasPrefix(cleanEP, "bin/") || cleanEP == "bin/" || strings.Contains(cleanEP, "..") {
		return fmt.Errorf("entrypoint %q must live cleanly under bin/", ep)
	}
	return nil
}

// ResolveEntrypoint selects the unique executable entrypoint matching targetGOOS/targetGOARCH.
func (m *Manifest) ResolveEntrypoint(targetGOOS, targetGOARCH string) (string, error) {
	plats, err := m.NormalizedPlatforms()
	if err != nil {
		return "", err
	}
	want := targetGOOS + "/" + targetGOARCH
	for _, p := range plats {
		if p.Key() == want {
			return p.Entrypoint, nil
		}
	}
	available := make([]string, 0, len(plats))
	for _, p := range plats {
		available = append(available, p.Key())
	}
	return "", fmt.Errorf("platform mismatch: host=%q not in manifest platforms %v", want, available)
}

func (m *Manifest) AllEntrypoints() ([]string, error) {
	plats, err := m.NormalizedPlatforms()
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(plats))
	out := make([]string, 0, len(plats))
	for _, p := range plats {
		if !seen[p.Entrypoint] {
			seen[p.Entrypoint] = true
			out = append(out, p.Entrypoint)
		}
	}
	return out, nil
}

// ValidateSyntax checks manifest syntax, protocol support ("1" or "2"), platforms, hooks, services, and paths
// without requiring host platform membership (useful for cross-platform packaging).
func (m *Manifest) ValidateSyntax() error {
	m.ID = strings.TrimSpace(m.ID)
	m.Version = strings.TrimSpace(m.Version)
	m.SDKProtocol = strings.TrimSpace(m.SDKProtocol)
	m.Platform = strings.TrimSpace(m.Platform)
	m.Entrypoint = strings.TrimSpace(m.Entrypoint)
	m.SchemaFile = strings.TrimSpace(m.SchemaFile)
	m.DefaultConfigFile = strings.TrimSpace(m.DefaultConfigFile)

	if !validComponentIDRe.MatchString(m.ID) {
		return fmt.Errorf("invalid manifest id %q (must match ^[a-z0-9][a-z0-9_-]{1,62}$)", m.ID)
	}
	if m.Version == "" || strings.ContainsAny(m.Version, "/\\ \t\n\r") {
		return fmt.Errorf("invalid manifest version %q", m.Version)
	}
	if m.SDKProtocol != sdk.SDKProtocolVersion && m.SDKProtocol != "2" {
		return fmt.Errorf("unsupported sdk_protocol %q (gateway supports \"1\" or \"2\")", m.SDKProtocol)
	}
	plats, err := m.NormalizedPlatforms()
	if err != nil {
		return err
	}
	if m.Platform == "" && len(plats) == 1 {
		m.Platform = plats[0].Key()
		m.Entrypoint = plats[0].Entrypoint
	}
	if _, err := m.NormalizedHooks(); err != nil {
		return err
	}
	if len(m.Hooks) == 0 {
		return fmt.Errorf("manifest must declare at least one Hook")
	}
	for _, sv := range m.Services {
		if !slices.Contains(allowedServices, sv) {
			return fmt.Errorf("undeclared/unsupported service %q in manifest", sv)
		}
	}
	if m.SchemaFile == "" {
		m.SchemaFile = "config.schema.json"
	}
	if strings.HasPrefix(m.SchemaFile, "/") || strings.Contains(m.SchemaFile, "..") || strings.Contains(m.SchemaFile, "\\") {
		return fmt.Errorf("invalid schema path %q", m.SchemaFile)
	}
	if m.DefaultConfigFile != "" {
		if strings.HasPrefix(m.DefaultConfigFile, "/") || strings.Contains(m.DefaultConfigFile, "..") || strings.Contains(m.DefaultConfigFile, "\\") {
			return fmt.Errorf("invalid default_config path %q", m.DefaultConfigFile)
		}
	}
	return nil
}

// Validate validates manifest syntax AND verifies an entrypoint exists for the current runtime host platform.
func (m *Manifest) Validate() error {
	if err := m.ValidateSyntax(); err != nil {
		return err
	}
	_, err := m.ResolveEntrypoint(runtime.GOOS, runtime.GOARCH)
	return err
}
