package bundle

import (
	"fmt"
	"path"
	"regexp"
	"runtime"
	"slices"
	"strings"

	"llm-gateway/internal/core"
	sdk "llm-gateway/pkg/componentsdk"
)

var validComponentIDRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{1,62}$`)

var allowedServices = []string{
	"approved_detector_call",
	"inc_metric",
	"record_audit",
}

// Manifest declares the packaging, compatibility, Hook, and Service contract inside a component ZIP.
type Manifest struct {
	ID             string   `yaml:"id" json:"id"`
	Version        string   `yaml:"version" json:"version"`
	SDKProtocol    string   `yaml:"sdk_protocol" json:"sdk_protocol"`
	Platform       string   `yaml:"platform" json:"platform"`
	Entrypoint     string   `yaml:"entrypoint" json:"entrypoint"`
	Hooks          []string `yaml:"hooks" json:"hooks"`
	Services       []string `yaml:"services,omitempty" json:"services,omitempty"`
	RequiresBefore []string `yaml:"requires_before,omitempty" json:"requires_before,omitempty"`
	SchemaFile     string   `yaml:"schema" json:"schema"`
	Description    string   `yaml:"description,omitempty" json:"description,omitempty"`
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

func (m *Manifest) Validate() error {
	m.ID = strings.TrimSpace(m.ID)
	m.Version = strings.TrimSpace(m.Version)
	m.SDKProtocol = strings.TrimSpace(m.SDKProtocol)
	m.Platform = strings.TrimSpace(m.Platform)
	m.Entrypoint = strings.TrimSpace(m.Entrypoint)
	m.SchemaFile = strings.TrimSpace(m.SchemaFile)

	if !validComponentIDRe.MatchString(m.ID) {
		return fmt.Errorf("invalid manifest id %q (must match ^[a-z0-9][a-z0-9_-]{1,62}$)", m.ID)
	}
	if m.Version == "" || strings.ContainsAny(m.Version, "/\\ \t\n\r") {
		return fmt.Errorf("invalid manifest version %q", m.Version)
	}
	if m.SDKProtocol != sdk.SDKProtocolVersion {
		return fmt.Errorf("unsupported sdk_protocol %q (gateway expects %q)", m.SDKProtocol, sdk.SDKProtocolVersion)
	}
	expectedPlatform := runtime.GOOS + "/" + runtime.GOARCH
	if m.Platform != expectedPlatform {
		return fmt.Errorf("platform mismatch: manifest=%q host=%q", m.Platform, expectedPlatform)
	}
	if m.Entrypoint == "" || strings.HasPrefix(m.Entrypoint, "/") || strings.Contains(m.Entrypoint, "\\") {
		return fmt.Errorf("invalid entrypoint path %q", m.Entrypoint)
	}
	cleanEP := path.Clean(m.Entrypoint)
	if cleanEP != m.Entrypoint || !strings.HasPrefix(cleanEP, "bin/") || cleanEP == "bin/" || strings.Contains(cleanEP, "..") {
		return fmt.Errorf("entrypoint %q must live cleanly under bin/", m.Entrypoint)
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
	return nil
}
