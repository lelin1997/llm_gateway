package resources

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// ErrResourceForbidden indicates a caller tried to overwrite a resource owned by another tenant.
var ErrResourceForbidden = errors.New("forbidden to modify resource owned by another tenant")

// ApprovedResource describes a centrally governed external dependency (detector, external model, webhook)
// referenced by resource ID inside component configs without exposing endpoints or raw credentials.
type ApprovedResource struct {
	ID           string    `json:"id"`
	Type         string    `json:"type"`     // e.g. "detector", "external_model"
	Name         string    `json:"name"`
	TenantID     string    `json:"tenant_id"` // "*" for platform-wide approved resource, or specific tenant
	Protocol     string    `json:"protocol"`  // "custom_http" | "openai_compatible"
	EndpointURL  string    `json:"endpoint_url"`
	Model        string    `json:"model,omitempty"`
	CredentialRef string   `json:"credential_ref,omitempty"`
	SystemPrompt string    `json:"system_prompt,omitempty"`
	AllowPrivate bool      `json:"allow_private"`
	Approved     bool      `json:"approved"`
	Enabled      bool      `json:"enabled"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// Registry maintains authorized external resource definitions with tenant scoping and revocation checks.
type Registry struct {
	mu    sync.RWMutex
	items map[string]ApprovedResource
}

func NewRegistry() *Registry {
	return &Registry{
		items: make(map[string]ApprovedResource),
	}
}

func normalizeAndValidateResource(res *ApprovedResource) error {
	res.ID = strings.TrimSpace(res.ID)
	res.Type = strings.TrimSpace(res.Type)
	res.TenantID = strings.TrimSpace(res.TenantID)
	res.EndpointURL = strings.TrimSpace(res.EndpointURL)
	if res.ID == "" || strings.ContainsAny(res.ID, " \t\n\r") {
		return fmt.Errorf("valid resource id without whitespace is required")
	}
	if res.Type == "" {
		res.Type = "detector"
	}
	if res.TenantID == "" {
		res.TenantID = "*"
	}
	if res.Protocol == "" {
		res.Protocol = "custom_http"
	}
	if res.EndpointURL == "" {
		return fmt.Errorf("endpoint_url is required")
	}
	if res.Protocol == "openai_compatible" && strings.TrimSpace(res.Model) == "" {
		return fmt.Errorf("model is required when protocol is openai_compatible")
	}
	res.UpdatedAt = time.Now().UTC()
	return nil
}

func (r *Registry) Upsert(res ApprovedResource) error {
	if err := normalizeAndValidateResource(&res); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	r.items[res.ID] = res
	return nil
}

// UpsertScoped validates tenant ownership before overwriting an existing resource ID.
func (r *Registry) UpsertScoped(res ApprovedResource, callerTenantID string, isPlatformAdmin bool) error {
	if err := normalizeAndValidateResource(&res); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, exists := r.items[res.ID]; exists && !isPlatformAdmin && existing.TenantID != callerTenantID {
		return fmt.Errorf("%w: %s", ErrResourceForbidden, res.ID)
	}
	r.items[res.ID] = res
	return nil
}

func (r *Registry) Get(id string) (ApprovedResource, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	res, ok := r.items[id]
	return res, ok
}

// GetAuthorized resolves a resource only if it exists, is approved & enabled, matches expectedType (if non-empty),
// and belongs to tenantID (or "*").
func (r *Registry) GetAuthorized(tenantID, resourceID, expectedType string) (ApprovedResource, error) {
	r.mu.RLock()
	res, ok := r.items[resourceID]
	r.mu.RUnlock()
	if !ok {
		return ApprovedResource{}, fmt.Errorf("approved resource %q not found", resourceID)
	}
	if !res.Approved || !res.Enabled {
		return ApprovedResource{}, fmt.Errorf("resource %q is disabled or not approved", resourceID)
	}
	if expectedType != "" && res.Type != expectedType {
		return ApprovedResource{}, fmt.Errorf("resource %q type %q does not match %q", resourceID, res.Type, expectedType)
	}
	if res.TenantID != "*" && res.TenantID != tenantID {
		return ApprovedResource{}, fmt.Errorf("tenant %q not authorized for resource %q", tenantID, resourceID)
	}
	return res, nil
}

func (r *Registry) Delete(tenantID, resourceID string, isPlatformAdmin bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	res, ok := r.items[resourceID]
	if !ok {
		return fmt.Errorf("resource %q not found", resourceID)
	}
	if !isPlatformAdmin && res.TenantID != tenantID {
		return fmt.Errorf("forbidden to delete resource %q of another tenant", resourceID)
	}
	delete(r.items, resourceID)
	return nil
}

func (r *Registry) List(tenantID, typeFilter string) []ApprovedResource {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]ApprovedResource, 0, len(r.items))
	for _, item := range r.items {
		if tenantID != "" && item.TenantID != "*" && item.TenantID != tenantID {
			continue
		}
		if typeFilter != "" && item.Type != typeFilter {
			continue
		}
		out = append(out, item)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
