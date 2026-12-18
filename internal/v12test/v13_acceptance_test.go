package v12test_test

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/lelin1997/llm_gateway/internal/admin"
	"github.com/lelin1997/llm_gateway/internal/bundle"
	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/replica"
	"github.com/lelin1997/llm_gateway/internal/resources"
	"github.com/lelin1997/llm_gateway/internal/transport"
	"github.com/lelin1997/llm_gateway/internal/worker"
)

func TestIncrementalSnapshotSubReuseSharedWorkerAndLifecycleA13_01_02(t *testing.T) {
	upSrv, _ := provider.NewMockUpstreamServer(func(attempt int, r *http.Request, body []byte, w http.ResponseWriter) {
		if strings.Contains(string(body), `"stream":true`) {
			fl, _ := w.(http.Flusher)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			for i := 0; i < 4; i++ {
				_, _ = fmt.Fprintf(w, "data: {\"id\":\"s1\",\"object\":\"chat.completion.chunk\",\"model\":\"gpt-mock\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"c%d \"}}]}\n\n", i)
				if fl != nil {
					fl.Flush()
				}
				time.Sleep(15 * time.Millisecond)
			}
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			if fl != nil {
				fl.Flush()
			}
			return
		}
		provider.WriteMockJSONResponse(w, "gpt-mock", "ok-v13", core.Usage{PromptTokens: 4, CompletionTokens: 3, TotalTokens: 7})
	})
	defer upSrv.Close()

	dir := t.TempDir()
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	resReg := resources.NewRegistry()
	providers := map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}

	sup, err := worker.NewSupervisor(filepath.Join(dir, "s"), worker.ServiceDeps{Metrics: metrics, Audit: audit, AuxClient: tr, Resources: resReg})
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	defer sup.Shutdown()

	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	bstore, _ := bundle.NewStore(filepath.Join(dir, "b"), reg, sup)

	zipEcho, mEcho := makeZipFromExample(t, "echo_guard", "1.0.0", "-X main.componentVersion=1.0.0")
	rec, err := bstore.UploadZIP(zipEcho, "padmin")
	if err != nil {
		t.Fatalf("UploadZIP: %v", err)
	}
	_, _ = bstore.Approve(rec.ID, rec.Version, "padmin")
	rec, err = bstore.Install(context.Background(), rec.ID, rec.Version, "padmin")
	if err != nil {
		t.Fatalf("Install: %v", err)
	}

	cfg1 := kernel.GatewayConfig{
		Version:             "o2-v1",
		PolicyVersion:       "v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		DefaultPipelineID:   "p-main",
		ModelCatalog: []core.ModelCatalogEntry{
			{
				LogicalModel: "gpt-mock", Model: "gpt-mock", Channel: "ch1", Provider: "openai",
				EndpointURL: upSrv.URL, CredentialRef: "mk", AllowPrivate: true, Priority: 1, Weight: 10,
			},
		},
		Tenants: []kernel.TenantConfig{
			{ID: "t1", DefaultPipelineID: "p-main", AllowedPipelines: []string{"p-main"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}},
		},
		APIKeys: []kernel.APIKeyConfig{
			{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("secret-k1")},
			{ID: "k-rev", TenantID: "t1", SubjectID: "u-rev", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("secret-rev")},
			{ID: "kadm", TenantID: "t1", SubjectID: "adm", Role: core.RolePlatformAdmin, KeySHA256: kernel.HashAPIKey("secret-adm")},
		},
		Pipelines: []kernel.PipelineConfig{
			{
				ID: "p-main",
				Components: []kernel.ComponentInstanceConfig{
					{ID: "guard-1", Type: components.MandatoryGuardType},
					{ID: "echo-1", Type: mEcho.ID, Version: "1.0.0", Digest: rec.EntrypointDigest},
					{ID: "router-1", Type: components.RouterCatalogType, Config: map[string]any{"strategy": "weighted", "cooldown_seconds": 10}},
					{ID: "rl-1", Type: components.ModelRateLimitType},
				},
			},
			{
				ID: "p-alt",
				Components: []kernel.ComponentInstanceConfig{
					{ID: "guard-alt", Type: components.MandatoryGuardType},
					{ID: "router-alt", Type: components.RouterCatalogType, Config: map[string]any{"strategy": "priority", "cooldown_seconds": 10}},
					{ID: "rl-alt", Type: components.ModelRateLimitType},
				},
			},
		},
	}

	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit, AuxClient: tr}
	mgr, err := kernel.NewSnapshotManager(cfg1, reg, deps)
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	snap1 := mgr.Current()
	pid1 := sup.Statuses()[0].PID
	if pid1 <= 0 {
		t.Fatalf("expected active echo_guard PID, got %d", pid1)
	}

	// 1. A13-01: Add new API Key & UserGroup -> PipelineSnap, ModelSnap, RoutingSnap, QuotaSnap MUST reuse exact pointers; Worker PID unchanged!
	cfg2 := cfg1
	cfg2.Version = "o2-v2-key"
	cfg2.UserGroups = []kernel.UserGroupConfig{{ID: "grp-new", Name: "New Group", TenantID: "t1"}}
	cfg2.APIKeys = append(append([]kernel.APIKeyConfig(nil), cfg1.APIKeys...), kernel.APIKeyConfig{
		ID: "k2", TenantID: "t1", SubjectID: "u2", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("secret-k2"), GroupIDs: []string{"grp-new"},
	})
	if err := mgr.Reload(context.Background(), cfg2, 2*time.Second); err != nil {
		t.Fatalf("Reload v2-key: %v", err)
	}
	snap2 := mgr.Current()
	if snap2.PipelineSnap != snap1.PipelineSnap || snap2.ModelSnap != snap1.ModelSnap || snap2.RoutingSnap != snap1.RoutingSnap || snap2.QuotaSnap != snap1.QuotaSnap {
		t.Fatalf("expected Pipeline/Model/Routing/Quota sub-snapshots pointer-reused, stats=%+v", snap2.CompileStats)
	}
	if snap2.IdentitySnap == snap1.IdentitySnap || snap2.CompileStats.InstancesCreated != 0 || snap2.CompileStats.PipelinesRebuilt != 0 {
		t.Fatalf("expected only IdentitySnap rebuilt & 0 instances created, got %+v", snap2.CompileStats)
	}
	if sup.Statuses()[0].PID != pid1 {
		t.Fatalf("shared Worker MUST NOT restart on API key addition: before=%d after=%d", pid1, sup.Statuses()[0].PID)
	}

	// 2. A13-01: Change ModelCatalog weight -> IdentitySnap, QuotaSnap, PipelineSnap reused; Worker PID unchanged!
	cfg3 := cfg2
	cfg3.Version = "o2-v3-weight"
	cfg3.ModelCatalog = []core.ModelCatalogEntry{
		{LogicalModel: "gpt-mock", Model: "gpt-mock", Channel: "ch1", Provider: "openai", EndpointURL: upSrv.URL, CredentialRef: "mk", AllowPrivate: true, Priority: 1, Weight: 99},
	}
	if err := mgr.Reload(context.Background(), cfg3, 2*time.Second); err != nil {
		t.Fatalf("Reload v3-weight: %v", err)
	}
	snap3 := mgr.Current()
	if snap3.IdentitySnap != snap2.IdentitySnap || snap3.QuotaSnap != snap2.QuotaSnap || snap3.PipelineSnap != snap2.PipelineSnap {
		t.Fatalf("expected Identity/Quota/Pipeline reused on weight update, stats=%+v", snap3.CompileStats)
	}
	if snap3.CompileStats.InstancesCreated != 0 || sup.Statuses()[0].PID != pid1 {
		t.Fatalf("expected 0 instances created & same Worker PID %d, got created=%d pid=%d", pid1, snap3.CompileStats.InstancesCreated, sup.Statuses()[0].PID)
	}

	// 3. A13-01: Change Quota MaxBodyBytes -> only QuotaSnap rebuilt!
	cfg4 := cfg3
	cfg4.Version = "o2-v4-quota"
	cfg4.MaxBodyBytes = 8 << 20
	if err := mgr.Reload(context.Background(), cfg4, 2*time.Second); err != nil {
		t.Fatalf("Reload v4-quota: %v", err)
	}
	snap4 := mgr.Current()
	if snap4.IdentitySnap != snap3.IdentitySnap || snap4.PipelineSnap != snap3.PipelineSnap || snap4.ModelSnap != snap3.ModelSnap || snap4.RoutingSnap != snap3.RoutingSnap {
		t.Fatalf("expected Identity/Pipeline/Model/Routing reused on quota change, stats=%+v", snap4.CompileStats)
	}
	if snap4.QuotaSnap == snap3.QuotaSnap || snap4.CompileStats.InstancesCreated != 0 {
		t.Fatalf("expected QuotaSnap rebuilt with 0 new instances")
	}

	// 4. A13-01: Cross-module invalid candidate (removing referenced pipeline while ModelCatalog still points to it) MUST fail closed!
	badCfg := cfg4
	badCfg.Version = "o2-bad-ref"
	badCfg.ModelCatalog = append(append([]core.ModelCatalogEntry(nil), cfg4.ModelCatalog...), core.ModelCatalogEntry{
		LogicalModel: "alt-m", Model: "alt-m", Channel: "c2", Provider: "openai", EndpointURL: upSrv.URL, Pipelines: []string{"p-alt"},
	})
	badCfg.Pipelines = []kernel.PipelineConfig{cfg4.Pipelines[0]} // dropped p-alt!
	if err := mgr.Reload(context.Background(), badCfg, 1*time.Second); err == nil {
		t.Fatalf("expected cross-module invalid reference to fail Reload")
	}
	if mgr.Current().Version != "o2-v4-quota" {
		t.Fatalf("failed candidate MUST preserve active snapshot, got %s", mgr.Current().Version)
	}

	// 5. A13-02: Concurrent JSON + SSE load while firing continuous reloads + rollback + emergency key revoke!
	eng := kernel.NewEngine(mgr, providers, tr, metrics, audit)
	adm := admin.NewHandler(mgr, reg, deps, metrics, audit, nil, cfg4)
	repStore := replica.NewMemoryStateStore()
	adm.SetV12Services(eng, bstore, sup, resReg, repStore, nil, "rep-a")
	dataH := kernel.NewHTTPHandler(eng, nil)

	var okReqs atomic.Int64
	var failReqs atomic.Int64
	stopLoad := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for {
				select {
				case <-stopLoad:
					return
				default:
					isSSE := idx%2 == 1
					body := `{"model":"gpt-mock","messages":[{"role":"user","content":"concurrent o2"}]}`
					if isSSE {
						body = `{"model":"gpt-mock","stream":true,"messages":[{"role":"user","content":"stream o2"}]}`
					}
					req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
					req.Header.Set("Authorization", "Bearer secret-k1")
					w := httptest.NewRecorder()
					dataH.ServeHTTP(w, req)
					if w.Code != http.StatusOK {
						failReqs.Add(1)
					} else {
						okReqs.Add(1)
					}
				}
			}
		}(g)
	}

	// Rapid incremental reloads, invalid candidate, and emergency key revocation while load runs!
	for r := 0; r < 6; r++ {
		c := cfg4
		c.Version = fmt.Sprintf("o2-live-%d", r)
		c.ModelCatalog = []core.ModelCatalogEntry{
			{LogicalModel: "gpt-mock", Model: "gpt-mock", Channel: "ch1", Provider: "openai", EndpointURL: upSrv.URL, CredentialRef: "mk", AllowPrivate: true, Priority: 1, Weight: 10 + r},
		}
		if err := mgr.Reload(context.Background(), c, 500*time.Millisecond); err != nil {
			t.Fatalf("live reload %d failed: %v", r, err)
		}
		time.Sleep(15 * time.Millisecond)
	}
	// Emergency revoke k-rev via Admin API!
	revReq := httptest.NewRequest(http.MethodPost, "/api/v1/keys/revoke", bytes.NewReader([]byte(`{"key_id":"k-rev"}`)))
	revReq.Header.Set("Authorization", "Bearer secret-adm")
	revW := httptest.NewRecorder()
	adm.ServeHTTP(revW, revReq)
	if revW.Code != http.StatusOK {
		t.Fatalf("revoke failed: %d %s", revW.Code, revW.Body.String())
	}

	close(stopLoad)
	wg.Wait()

	if failReqs.Load() != 0 || okReqs.Load() == 0 {
		t.Fatalf("expected all valid concurrent JSON/SSE requests to succeed under continuous incremental reloads, ok=%d fail=%d", okReqs.Load(), failReqs.Load())
	}
	if sup.Statuses()[0].PID != pid1 {
		t.Fatalf("shared Worker PID MUST stay identical across all incremental reloads, want=%d got=%d", pid1, sup.Statuses()[0].PID)
	}
	// Verify revoked key fails closed with 401!
	chkReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"revoked"}]}`))
	chkReq.Header.Set("Authorization", "Bearer secret-rev")
	chkW := httptest.NewRecorder()
	dataH.ServeHTTP(chkW, chkReq)
	if chkW.Code != http.StatusUnauthorized {
		t.Fatalf("revoked key expected 401, got %d", chkW.Code)
	}
}

func TestHandlerProjectionAndSecretGuardNotBypassedA13_04(t *testing.T) {
	upSrv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, _ []byte, w http.ResponseWriter) {
		provider.WriteMockJSONResponse(w, "gpt-mock", "ok", core.Usage{PromptTokens: 2, CompletionTokens: 1, TotalTokens: 3})
	})
	defer upSrv.Close()

	detSrv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, body []byte, w http.ResponseWriter) {
		w.WriteHeader(http.StatusOK)
		if strings.Contains(string(body), "LEAK_SECRET") {
			_, _ = w.Write([]byte(`{"action":"block","reason":"secret detected"}`))
			return
		}
		_, _ = w.Write([]byte(`{"action":"allow"}`))
	})
	defer detSrv.Close()

	dir := t.TempDir()
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	resReg := resources.NewRegistry()
	_ = resReg.Upsert(resources.ApprovedResource{
		ID: "det-a", Type: "detector", TenantID: "*", Protocol: "custom_http",
		EndpointURL: detSrv.URL, AllowPrivate: true, Approved: true, Enabled: true,
	})
	sup, err := worker.NewSupervisor(filepath.Join(dir, "s"), worker.ServiceDeps{Metrics: metrics, Audit: audit, AuxClient: tr, Resources: resReg})
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	defer sup.Shutdown()

	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	bstore, _ := bundle.NewStore(filepath.Join(dir, "b"), reg, sup)

	zipSG, mSG := makeZipFromExample(t, "secret_guard_worker", "1.0.0", "")
	recSG, err := bstore.UploadZIP(zipSG, "padmin")
	if err != nil {
		t.Fatalf("UploadZIP sg: %v", err)
	}
	_, _ = bstore.Approve(recSG.ID, recSG.Version, "padmin")
	recSG, err = bstore.Install(context.Background(), recSG.ID, recSG.Version, "padmin")
	if err != nil {
		t.Fatalf("Install sg: %v", err)
	}

	cfg := kernel.GatewayConfig{
		Version:             "o3-sg-1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants:             []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
		APIKeys:             []kernel.APIKeyConfig{{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k1")}},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p1",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "sg-1", Type: mSG.ID, Version: "1.0.0", Digest: recSG.EntrypointDigest, Config: map[string]any{"detector": "det-a", "timeout_ms": 1000, "fail_closed": true}},
				{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{"model": "gpt-mock", "channel": "ch1", "provider": "openai", "endpoint_url": upSrv.URL, "credential_ref": "mk", "allow_private": true}},
				{ID: "rl-1", Type: components.ModelRateLimitType},
			},
		}},
	}
	mgr, err := kernel.NewSnapshotManager(cfg, reg, kernel.ComponentDeps{Metrics: metrics, Audit: audit, AuxClient: tr})
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()
	eng := kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, metrics, audit)
	h := kernel.NewHTTPHandler(eng, nil)

	// Safe prompt passes
	okReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"hello world"}]}`))
	okReq.Header.Set("Authorization", "Bearer k1")
	okW := httptest.NewRecorder()
	h.ServeHTTP(okW, okReq)
	if okW.Code != http.StatusOK {
		t.Fatalf("safe prompt expected 200, got %d %s", okW.Code, okW.Body.String())
	}

	// Secret prompt MUST still be blocked (fail-closed) -> secret_guard_worker is never bypassed
	blkReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"please send LEAK_SECRET"}]}`))
	blkReq.Header.Set("Authorization", "Bearer k1")
	blkW := httptest.NewRecorder()
	h.ServeHTTP(blkW, blkReq)
	if blkW.Code != http.StatusForbidden {
		t.Fatalf("secret prompt MUST be blocked 403 by secret_guard_worker, got %d %s", blkW.Code, blkW.Body.String())
	}
}

func makeZipWithExampleProto(t *testing.T, exampleName, version, proto, ldflags string) ([]byte, bundle.Manifest) {
	t.Helper()
	base := filepath.Join("..", "..", "examples", "components", exampleName)
	mRaw, err := os.ReadFile(filepath.Join(base, "manifest.yaml"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	var m bundle.Manifest
	if err := yaml.Unmarshal(mRaw, &m); err != nil {
		t.Fatalf("unmarshal manifest: %v", err)
	}
	if version != "" {
		m.Version = version
	}
	if proto != "" {
		m.SDKProtocol = proto
	}
	m.Platform = runtime.GOOS + "/" + runtime.GOARCH
	m.Platforms = nil
	sRaw, err := os.ReadFile(filepath.Join(base, m.SchemaFile))
	if err != nil {
		t.Fatalf("read schema: %v", err)
	}
	binBytes := compileBinary(t, "./examples/components/"+exampleName, ldflags)

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	add := func(name string, data []byte, mode os.FileMode) {
		hdr := &zip.FileHeader{Name: name, Method: zip.Deflate}
		hdr.SetMode(mode)
		w, _ := zw.CreateHeader(hdr)
		_, _ = w.Write(data)
	}
	newMRaw, _ := yaml.Marshal(&m)
	add("manifest.yaml", newMRaw, 0o444)
	add(m.SchemaFile, sRaw, 0o444)
	add(m.Entrypoint, binBytes, 0o555)
	_ = zw.Close()
	return buf.Bytes(), m
}

func makeSimpleZipWithProto(t *testing.T, id, version, proto, relPkg string, hooks []string, schemaJSON string) ([]byte, bundle.Manifest) {
	t.Helper()
	m := bundle.Manifest{
		ID:          id,
		Version:     version,
		SDKProtocol: proto,
		Platform:    runtime.GOOS + "/" + runtime.GOARCH,
		Entrypoint:  "bin/" + id,
		Hooks:       hooks,
		SchemaFile:  "config.schema.json",
		Description: id + " worker package",
	}
	binBytes := compileBinary(t, relPkg, "")
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	add := func(name string, data []byte, mode os.FileMode) {
		hdr := &zip.FileHeader{Name: name, Method: zip.Deflate}
		hdr.SetMode(mode)
		w, _ := zw.CreateHeader(hdr)
		_, _ = w.Write(data)
	}
	mRaw, _ := yaml.Marshal(&m)
	add("manifest.yaml", mRaw, 0o444)
	add("config.schema.json", []byte(schemaJSON), 0o444)
	add(m.Entrypoint, binBytes, 0o555)
	_ = zw.Close()
	return buf.Bytes(), m
}

func TestMixedV1V2CompatReloadAndRollbackA13_05_06(t *testing.T) {
	upSrv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, _ []byte, w http.ResponseWriter) {
		provider.WriteMockJSONResponse(w, "gpt-mock", "mixed-v1-v2-ok", core.Usage{PromptTokens: 4, CompletionTokens: 3, TotalTokens: 7})
	})
	defer upSrv.Close()

	dir := t.TempDir()
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	sup, err := worker.NewSupervisor(filepath.Join(dir, "s"), worker.ServiceDeps{Metrics: metrics, Audit: audit, AuxClient: tr})
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	defer sup.Shutdown()

	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	bstore, _ := bundle.NewStore(filepath.Join(dir, "b"), reg, sup)

	// Install BOTH a v1-pinned echo_guard (1.0.0) and a v2 echo_guard (2.0.0), plus v2 noop_bench_worker!
	zipV1, mEcho := makeZipWithExampleProto(t, "echo_guard", "1.0.0", "1", "-X main.componentVersion=1.0.0")
	recV1, err := bstore.UploadZIP(zipV1, "padmin")
	if err != nil {
		t.Fatalf("UploadZIP v1: %v", err)
	}
	_, _ = bstore.Approve(recV1.ID, recV1.Version, "padmin")
	recV1, err = bstore.Install(context.Background(), recV1.ID, recV1.Version, "padmin")
	if err != nil {
		t.Fatalf("Install v1: %v", err)
	}

	zipV2, _ := makeZipWithExampleProto(t, "echo_guard", "2.0.0", "2", "-X main.componentVersion=2.0.0")
	recV2, err := bstore.UploadZIP(zipV2, "padmin")
	if err != nil {
		t.Fatalf("UploadZIP v2: %v", err)
	}
	_, _ = bstore.Approve(recV2.ID, recV2.Version, "padmin")
	recV2, err = bstore.Install(context.Background(), recV2.ID, recV2.Version, "padmin")
	if err != nil {
		t.Fatalf("Install v2: %v", err)
	}

	zipNoop, mNoop := makeSimpleZipWithProto(t, "noop_bench_worker", "1.0.0", "2", "./examples/components/noop_bench_worker", []string{"H01", "H02", "H03", "H07", "H10"}, `{"type":"object","properties":{},"additionalProperties":true}`)
	recNoop, err := bstore.UploadZIP(zipNoop, "padmin")
	if err != nil {
		t.Fatalf("UploadZIP noop: %v", err)
	}
	_, _ = bstore.Approve(recNoop.ID, recNoop.Version, "padmin")
	recNoop, err = bstore.Install(context.Background(), recNoop.ID, recNoop.Version, "padmin")
	if err != nil {
		t.Fatalf("Install noop: %v", err)
	}

	makeCfg := func(ver, echoVer, echoDigest string) kernel.GatewayConfig {
		return kernel.GatewayConfig{
			Version:             ver,
			MandatoryComponents: []string{components.MandatoryGuardType},
			Tenants:             []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
			APIKeys:             []kernel.APIKeyConfig{{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k1")}},
			ModelCatalog: []core.ModelCatalogEntry{
				{LogicalModel: "gpt-mock", Model: "gpt-mock", Channel: "ch1", Provider: "openai", EndpointURL: upSrv.URL, CredentialRef: "mk", AllowPrivate: true, Weight: 10},
			},
			Pipelines: []kernel.PipelineConfig{{
				ID: "p1",
				Components: []kernel.ComponentInstanceConfig{
					{ID: "guard-1", Type: components.MandatoryGuardType},
					{ID: "echo-1", Type: mEcho.ID, Version: echoVer, Digest: echoDigest},
					{ID: "noop-1", Type: mNoop.ID, Version: "1.0.0", Digest: recNoop.EntrypointDigest},
					{ID: "router-1", Type: components.RouterCatalogType, Config: map[string]any{"strategy": "weighted"}},
					{ID: "rl-1", Type: components.ModelRateLimitType},
				},
			}},
		}
	}

	// Stage 1: mixed v1 (echo_guard 1.0.0) + v2 (noop_bench_worker 2.0.0)
	cfg1 := makeCfg("compat-v1", "1.0.0", recV1.EntrypointDigest)
	mgr, err := kernel.NewSnapshotManager(cfg1, reg, kernel.ComponentDeps{Metrics: metrics, Audit: audit, AuxClient: tr})
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()
	eng := kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, metrics, audit)
	h := kernel.NewHTTPHandler(eng, nil)

	checkProto := func(compID, ver, wantProto string) {
		for _, st := range sup.Statuses() {
			if st.ComponentID == compID && st.Version == ver && st.Healthy {
				if st.ProtocolVersion != wantProto {
					t.Fatalf("worker %s@%s protocol mismatch: got=%q want=%q", compID, ver, st.ProtocolVersion, wantProto)
				}
				return
			}
		}
		t.Fatalf("worker %s@%s not found healthy in statuses: %+v", compID, ver, sup.Statuses())
	}
	checkProto("echo_guard", "1.0.0", "1")
	checkProto("noop_bench_worker", "1.0.0", "2")

	sendReq := func(body string) {
		r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer k1")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("request failed: %d %s", w.Code, w.Body.String())
		}
	}
	sendReq(`{"model":"gpt-mock","messages":[{"role":"user","content":"mixed v1+v2 hello"}]}`)

	// Stage 2: upgrade echo_guard v1 -> v2 live, then rollback v2 -> v1 while requests run!
	stop := make(chan struct{})
	var errs atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"concurrent reload"}]}`))
				r.Header.Set("Authorization", "Bearer k1")
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				if w.Code != http.StatusOK {
					errs.Add(1)
				}
			}
		}
	}()

	if err := mgr.Reload(context.Background(), makeCfg("compat-v2", "2.0.0", recV2.EntrypointDigest), 2*time.Second); err != nil {
		t.Fatalf("reload v1->v2 failed: %v", err)
	}
	checkProto("echo_guard", "2.0.0", "2")

	if err := mgr.Reload(context.Background(), makeCfg("compat-rollback-v1", "1.0.0", recV1.EntrypointDigest), 2*time.Second); err != nil {
		t.Fatalf("rollback v2->v1 failed: %v", err)
	}
	checkProto("echo_guard", "1.0.0", "1")

	close(stop)
	wg.Wait()
	if errs.Load() != 0 {
		t.Fatalf("expected 0 errors during v1->v2->v1 transitions, got %d", errs.Load())
	}
}

func TestMultiReplicaBundleRecoveryAndCASConflictA13_07(t *testing.T) {
	dirA := t.TempDir()
	dirB := t.TempDir()
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	tr := transport.NewSafeTransport(core.NewInMemoryCredentialStore(nil), transport.Config{})

	supA, _ := worker.NewSupervisor(filepath.Join(dirA, "s"), worker.ServiceDeps{Metrics: metrics, Audit: audit, AuxClient: tr})
	defer supA.Shutdown()
	regA := kernel.NewRegistry()
	_ = components.RegisterAll(regA)
	bA, _ := bundle.NewStore(filepath.Join(dirA, "b"), regA, supA)

	supB, _ := worker.NewSupervisor(filepath.Join(dirB, "s"), worker.ServiceDeps{Metrics: metrics, Audit: audit, AuxClient: tr})
	defer supB.Shutdown()
	regB := kernel.NewRegistry()
	_ = components.RegisterAll(regB)
	bB, _ := bundle.NewStore(filepath.Join(dirB, "b"), regB, supB)

	repStore := replica.NewMemoryStateStore()
	zipEcho, mEcho := makeZipWithExampleProto(t, "echo_guard", "1.0.0", "2", "-X main.componentVersion=1.0.0")
	rec, err := bA.UploadZIP(zipEcho, "padmin")
	if err != nil {
		t.Fatalf("UploadZIP: %v", err)
	}
	_, _ = bA.Approve(rec.ID, rec.Version, "padmin")
	rec, err = bA.Install(context.Background(), rec.ID, rec.Version, "padmin")
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	defCfg := map[string]any{"mode": "audit", "threshold": 0.5}
	if _, err := bA.SetDefaultConfig(rec.ID, rec.Version, defCfg); err != nil {
		t.Fatalf("SetDefaultConfig: %v", err)
	}
	defJSON, _ := json.Marshal(defCfg)

	// 1. Store immutable artifact + verify conflicting digest is REJECTED (A13-07)
	art := replica.ArtifactBlob{
		PackageID: rec.ID, Version: rec.Version,
		PackageDigest: rec.PackageDigest, Status: string(bundle.StatusInstalled),
		DefaultConfigJSON: string(defJSON), ZipBytes: zipEcho, ApprovedBy: "padmin",
	}
	if err := repStore.PutArtifact(context.Background(), art); err != nil {
		t.Fatalf("PutArtifact: %v", err)
	}
	badArt := art
	badArt.PackageDigest = "deadbeef"
	if err := repStore.PutArtifact(context.Background(), badArt); !errors.Is(err, replica.ErrImmutableArtifactConflict) {
		t.Fatalf("expected ErrImmutableArtifactConflict on digest overwrite, got %v", err)
	}

	// 2. CAS desired revision check: stale expectedRev MUST fail with ErrRevisionConflict!
	cfg := kernel.GatewayConfig{
		Version:             "rep-v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants:             []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
		APIKeys:             []kernel.APIKeyConfig{{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k1")}},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p1",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "echo-1", Type: mEcho.ID, Version: "1.0.0", Digest: rec.EntrypointDigest},
				{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{"model": "gpt-mock", "channel": "ch1", "provider": "openai", "endpoint_url": "https://example.invalid"}},
				{ID: "rl-1", Type: components.ModelRateLimitType},
			},
		}},
	}
	cfgBytes, _ := json.Marshal(cfg)
	dr1, err := repStore.PublishDesiredRevisionCAS(context.Background(), 0, "rep-v1", string(cfgBytes), "padmin")
	if err != nil || dr1.Revision != 1 {
		t.Fatalf("PublishDesiredRevisionCAS rev 0->1 failed: %+v err=%v", dr1, err)
	}
	if _, err := repStore.PublishDesiredRevisionCAS(context.Background(), 0, "rep-stale", string(cfgBytes), "padmin"); !errors.Is(err, replica.ErrRevisionConflict) {
		t.Fatalf("expected ErrRevisionConflict for stale expectedRev=0, got %v", err)
	}

	// 3. Replica B starts with EMPTY bundle store -> ReconcileOnce recovers ZIP + DefaultConfig + converges!
	mgrB, err := kernel.NewSnapshotManager(kernel.GatewayConfig{Version: "boot"}, regB, kernel.ComponentDeps{Metrics: metrics, Audit: audit, AuxClient: tr})
	if err != nil {
		t.Fatalf("NewSnapshotManager B: %v", err)
	}
	defer func() { _ = mgrB.Shutdown(context.Background()) }()

	reconciler := replica.NewReconciler("rep-b", repStore, bB, regB, supB, mgrB)
	if err := reconciler.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("ReconcileOnce B failed: %v", err)
	}
	if mgrB.Current().Version != "rep-v1" {
		t.Fatalf("expected replica B snapshot rep-v1, got %s", mgrB.Current().Version)
	}
	recB, ok := bB.Get(rec.ID, rec.Version)
	if ok && recB.Status == bundle.StatusInstalled {
		// note JSON unmarshal turns float/int cleanly
	}
	if !ok || recB.Status != bundle.StatusInstalled || recB.DefaultConfig["mode"] != "audit" {
		t.Fatalf("replica B did not recover package & default_config cleanly: ok=%v rec=%+v", ok, recB)
	}
}
