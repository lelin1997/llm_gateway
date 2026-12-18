package kernel_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/transport"
)

func TestGlobalDefaultGroupAndUserPipelineAuth(t *testing.T) {
	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	deps := kernel.ComponentDeps{
		Metrics:   core.NewInMemoryMetrics(),
		Audit:     core.NewInMemoryAudit(),
		AuxClient: tr,
	}

	makePipe := func(id string) kernel.PipelineConfig {
		return kernel.PipelineConfig{
			ID: id,
			Components: []kernel.ComponentInstanceConfig{
				{ID: id + "-guard", Type: components.MandatoryGuardType, Config: map[string]any{"policy_version": "v1"}},
			},
		}
	}

	cfg := kernel.GatewayConfig{
		Version:             "grp-v1",
		PolicyVersion:       "v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		DefaultPipelineID:   "pipe-global",
		UserGroups: []kernel.UserGroupConfig{
			{
				ID:                "group-vip",
				Name:              "VIP Users",
				TenantID:          "t1",
				DefaultPipelineID: "pipe-vip",
				AllowedPipelines:  []string{"pipe-vip"},
			},
		},
		Tenants: []kernel.TenantConfig{
			{ID: "t1", AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}, // Intentionally empty Default/AllowedPipelines!
			{ID: "t2", DefaultPipelineID: "pipe-tenant", AllowedPipelines: []string{"pipe-tenant"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}},
		},
		APIKeys: []kernel.APIKeyConfig{
			{ID: "k-plain", TenantID: "t1", SubjectID: "plain-user", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k-plain")},
			{ID: "k-group", TenantID: "t1", SubjectID: "vip-group-user", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k-group"), GroupIDs: []string{"group-vip"}},
			{ID: "k-user", TenantID: "t1", SubjectID: "direct-user", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k-user"), GroupIDs: []string{"group-vip"}, DefaultPipelineID: "pipe-direct", AllowedPipelines: []string{"pipe-direct"}},
			{ID: "k-t2", TenantID: "t2", SubjectID: "t2-user", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k-t2")},
		},
		Pipelines: []kernel.PipelineConfig{
			makePipe("pipe-global"),
			makePipe("pipe-tenant"),
			makePipe("pipe-vip"),
			makePipe("pipe-direct"),
		},
		EntrypointMappings: map[string]string{
			"/v1/vip": "pipe-vip",
		},
	}

	snap, err := kernel.CompileSnapshot(cfg, reg, deps)
	if err != nil {
		t.Fatalf("CompileSnapshot failed: %v", err)
	}

	assertSelected := func(rawKey string, hdrs http.Header, wantPipe string, wantErr core.ErrorCode) {
		t.Helper()
		h := hdrs.Clone()
		if h == nil {
			h = make(http.Header)
		}
		h.Set("Authorization", "Bearer "+rawKey)
		id, gerr := kernel.BindIdentity(h, snap)
		if gerr != nil {
			t.Fatalf("BindIdentity(%s) failed: %v", rawKey, gerr)
		}
		cp, serr := kernel.SelectPipeline(id, h, snap)
		if wantErr != "" {
			if serr == nil || serr.Code != wantErr {
				t.Fatalf("key %s expected err %s, got cp=%v err=%v", rawKey, wantErr, cp, serr)
			}
			return
		}
		if serr != nil {
			t.Fatalf("SelectPipeline(%s) unexpected error: %v", rawKey, serr)
		}
		if cp.ID != wantPipe {
			t.Fatalf("key %s expected pipeline %q, got %q", rawKey, wantPipe, cp.ID)
		}
	}

	// 1. Plain user with empty tenant/key pipeline config falls back to global default!
	assertSelected("k-plain", nil, "pipe-global", "")
	// 2. Plain user CANNOT call VIP entrypoint without group/user grant!
	hVip := make(http.Header)
	hVip.Set("X-Gateway-Entrypoint", "/v1/vip")
	assertSelected("k-plain", hVip, "", core.CodePipelineUnauthorized)

	// 3. Group member defaults to group DefaultPipelineID (pipe-vip) and can access global default too!
	assertSelected("k-group", nil, "pipe-vip", "")
	assertSelected("k-group", hVip, "pipe-vip", "")

	// 4. User override beats group default (pipe-direct > pipe-vip), while still keeping group access!
	assertSelected("k-user", nil, "pipe-direct", "")
	assertSelected("k-user", hVip, "pipe-vip", "")

	// 5. Tenant default (pipe-tenant) beats global default (pipe-global), and still allows global route!
	assertSelected("k-t2", nil, "pipe-tenant", "")

	// 6. Cross-tenant group attachment MUST be rejected at CompileSnapshot!
	badCfg := cfg
	badCfg.APIKeys = append([]kernel.APIKeyConfig(nil), cfg.APIKeys...)
	badCfg.APIKeys[3].GroupIDs = []string{"group-vip"} // t2 key cannot join t1 group
	if _, err := kernel.CompileSnapshot(badCfg, reg, deps); err == nil || !strings.Contains(err.Error(), "cannot join group") {
		t.Fatalf("expected cross-tenant group attachment rejection, got err=%v", err)
	}
}
