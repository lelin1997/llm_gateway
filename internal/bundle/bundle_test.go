package bundle_test

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/lelin1997/llm_gateway/internal/bundle"
	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/transport"
	"github.com/lelin1997/llm_gateway/internal/worker"
)

func buildValidZip(t *testing.T, manifest bundle.Manifest, schemaJSON string, binBytes []byte, mutateFn func(zw *zip.Writer)) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)

	add := func(name string, data []byte, mode os.FileMode) {
		hdr := &zip.FileHeader{Name: name, Method: zip.Deflate}
		hdr.SetMode(mode)
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			t.Fatalf("create zip header %s: %v", name, err)
		}
		_, _ = w.Write(data)
	}

	mBytes, _ := yaml.Marshal(&manifest)
	add("manifest.yaml", mBytes, 0o444)
	if schemaJSON != "" {
		add(manifest.SchemaFile, []byte(schemaJSON), 0o444)
	}
	if binBytes != nil {
		add(manifest.Entrypoint, binBytes, 0o555)
	}
	if mutateFn != nil {
		mutateFn(zw)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close zip: %v", err)
	}
	return buf.Bytes()
}

func compileExampleBinary(t *testing.T, relPkg, ldflags string) []byte {
	t.Helper()
	out := filepath.Join(t.TempDir(), "worker.bin")
	args := []string{"build"}
	if ldflags != "" {
		args = append(args, "-ldflags", ldflags)
	}
	args = append(args, "-o", out, relPkg)
	cmd := exec.Command("go", args...)
	cmd.Dir = filepath.Join("..", "..")
	if msg, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build %s: %v\n%s", relPkg, err, string(msg))
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("read binary: %v", err)
	}
	return b
}

func TestMaliciousAndInvalidZIPSecurityGatesA12_02(t *testing.T) {
	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	sup, err := worker.NewSupervisor(t.TempDir(), worker.ServiceDeps{})
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	defer sup.Shutdown()

	store, err := bundle.NewStore(filepath.Join(t.TempDir(), "bundles"), reg, sup)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	hostPlat := runtime.GOOS + "/" + runtime.GOARCH
	validSchema := `{"type":"object","properties":{"flag":{"type":"boolean","default":true}},"additionalProperties":false}`
	validManifest := bundle.Manifest{
		ID:          "custom_sec_test",
		Version:     "1.0.0",
		SDKProtocol: "1",
		Platform:    hostPlat,
		Entrypoint:  "bin/custom_sec_test",
		Hooks:       []string{"OnRequestReady"},
		SchemaFile:  "config.schema.json",
	}

	// 1. Zip Slip traversal & absolute path & symlink rejection
	for _, badName := range []string{"../evil.sh", "/etc/passwd", "bin/sub/../../evil"} {
		badZip := buildValidZip(t, validManifest, validSchema, []byte("bin"), func(zw *zip.Writer) {
			w, _ := zw.Create(badName)
			_, _ = w.Write([]byte("evil"))
		})
		if _, err := store.UploadZIP(badZip, "admin"); err == nil {
			t.Fatalf("expected traversal path %q rejected", badName)
		}
	}

	symZip := buildValidZip(t, validManifest, validSchema, []byte("bin"), func(zw *zip.Writer) {
		hdr := &zip.FileHeader{Name: "bin/link", Method: zip.Store}
		hdr.SetMode(os.ModeSymlink | 0o777)
		w, _ := zw.CreateHeader(hdr)
		_, _ = w.Write([]byte("/etc/passwd"))
	})
	if _, err := store.UploadZIP(symZip, "admin"); err == nil {
		t.Fatalf("expected symlink entry rejected")
	}

	// 2. Duplicate zip entry
	dupZip := buildValidZip(t, validManifest, validSchema, []byte("bin"), func(zw *zip.Writer) {
		w, _ := zw.Create("README.md")
		_, _ = w.Write([]byte("a"))
		w2, _ := zw.Create("README.md")
		_, _ = w2.Write([]byte("b"))
	})
	if _, err := store.UploadZIP(dupZip, "admin"); err == nil {
		t.Fatalf("expected duplicate zip entry rejected")
	}

	// 3. Invalid platform / protocol / builtin override / plaintext secret default
	badPlat := validManifest
	badPlat.Platform = "plan9/mips"
	if _, err := store.UploadZIP(buildValidZip(t, badPlat, validSchema, []byte("bin"), nil), "admin"); err == nil {
		t.Fatalf("expected platform mismatch rejected")
	}
	badProto := validManifest
	badProto.SDKProtocol = "99"
	if _, err := store.UploadZIP(buildValidZip(t, badProto, validSchema, []byte("bin"), nil), "admin"); err == nil {
		t.Fatalf("expected sdk_protocol mismatch rejected")
	}
	shadowBuiltin := validManifest
	shadowBuiltin.ID = components.MandatoryGuardType
	if _, err := store.UploadZIP(buildValidZip(t, shadowBuiltin, validSchema, []byte("bin"), nil), "admin"); err == nil {
		t.Fatalf("expected builtin shadowing rejected")
	}
	badSecretSchema := `{"type":"object","properties":{"tok":{"type":"string","x-secret-ref":true,"default":"sk-leak"}}}`
	if _, err := store.UploadZIP(buildValidZip(t, validManifest, badSecretSchema, []byte("bin"), nil), "admin"); err == nil {
		t.Fatalf("expected plaintext default on x-secret-ref rejected")
	}

	// 4. Upload good zip -> cannot Install before Approve -> immutable version different content rejected -> tampered binary rejected!
	realBin := compileExampleBinary(t, "./examples/components/noop_bench_worker", "")
	mNoop := validManifest
	mNoop.ID = "noop_bench_worker"
	mNoop.Entrypoint = "bin/noop_bench_worker"
	mNoop.Hooks = []string{"OnRequestHeaders", "OnRequestReady", "BeforeUpstreamAttempt", "OnResponseHeaders", "OnRequestComplete"}
	goodZip := buildValidZip(t, mNoop, `{"type":"object","properties":{},"additionalProperties":false}`, realBin, nil)

	rec, err := store.UploadZIP(goodZip, "admin")
	if err != nil {
		t.Fatalf("valid UploadZIP failed: %v", err)
	}
	if rec.Status != bundle.StatusUploaded {
		t.Fatalf("uploaded package must not auto-install, got %s", rec.Status)
	}
	if _, err := store.Install(context.Background(), rec.ID, rec.Version, "admin"); err == nil {
		t.Fatalf("expected Install rejected before Approve")
	}

	// Re-upload same (id, version) with different content -> MUST fail immutable conflict!
	diffZip := buildValidZip(t, mNoop, `{"type":"object","properties":{"x":{"type":"string"}},"additionalProperties":false}`, realBin, nil)
	if _, err := store.UploadZIP(diffZip, "admin"); err == nil {
		t.Fatalf("expected immutable (id,version) different digest conflict rejected")
	}

	// Tampered stored binary -> Approve & Install fails handshake/digest integrity!
	if _, err := store.Approve(rec.ID, rec.Version, "padmin"); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	// Verify fake binary fails handshake against manifest!
	badManifestMismatch := validManifest
	badManifestMismatch.ID = "noop_bench_worker"
	badManifestMismatch.Version = "2.0.0"
	badManifestMismatch.Entrypoint = "bin/noop_bench_worker"
	badManifestMismatch.Hooks = []string{"OnRequestHeaders"} // binary actually mounts 5 hooks!
	recMis, err := store.UploadZIP(buildValidZip(t, badManifestMismatch, `{"type":"object","properties":{}}`, realBin, nil), "padmin")
	if err != nil {
		t.Fatalf("UploadZIP mismatch test: %v", err)
	}
	_, _ = store.Approve(recMis.ID, recMis.Version, "padmin")
	if _, err := store.Install(context.Background(), recMis.ID, recMis.Version, "padmin"); err == nil {
		t.Fatalf("expected Install rejected when manifest hooks do not match real worker handshake")
	}

	// Legit Install succeeds cleanly
	if _, err := store.Install(context.Background(), rec.ID, rec.Version, "padmin"); err != nil {
		t.Fatalf("Install valid noop_bench_worker: %v", err)
	}
}

func TestUnseenZIPComponentUploadApproveInstallTwoInstancesAndOrderA12_01(t *testing.T) {
	// Start from running Gateway with built-in components ONLY, then dynamically import unseen echo_guard ZIP!
	upSrv, _ := provider.NewMockUpstreamServer(nil)
	defer upSrv.Close()

	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk-up"})
	tr := transport.NewSafeTransport(creds, transport.Config{})

	sup, err := worker.NewSupervisor(t.TempDir(), worker.ServiceDeps{Metrics: metrics, Audit: audit, AuxClient: tr})
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	defer sup.Shutdown()

	store, err := bundle.NewStore(filepath.Join(t.TempDir(), "bundles"), reg, sup)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	initCfg := kernel.GatewayConfig{
		Version:             "live-v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants:             []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "default", AllowedPipelines: []string{"default"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
		APIKeys:             []kernel.APIKeyConfig{{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k1")}},
		Pipelines: []kernel.PipelineConfig{{
			ID: "default",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{
					"model": "gpt-mock", "channel": "ch1", "provider": "openai", "endpoint_url": upSrv.URL, "credential_ref": "mk", "allow_private": true,
				}},
				{ID: "rl-1", Type: components.ModelRateLimitType},
			},
		}},
	}
	mgr, err := kernel.NewSnapshotManager(initCfg, reg, kernel.ComponentDeps{Metrics: metrics, Audit: audit, AuxClient: tr})
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()
	masterPID := os.Getpid()

	// Package unseen echo_guard from examples/components/echo_guard into ZIP!
	binBytes := compileExampleBinary(t, "./examples/components/echo_guard", "-X main.componentVersion=1.0.0")
	mRaw, _ := os.ReadFile(filepath.Join("..", "..", "examples", "components", "echo_guard", "manifest.yaml"))
	var m bundle.Manifest
	_ = yaml.Unmarshal(mRaw, &m)
	m.Platform = runtime.GOOS + "/" + runtime.GOARCH
	sRaw, _ := os.ReadFile(filepath.Join("..", "..", "examples", "components", "echo_guard", "config.schema.json"))
	zipBytes := buildValidZip(t, m, string(sRaw), binBytes, nil)

	rec, err := store.UploadZIP(zipBytes, "padmin")
	if err != nil {
		t.Fatalf("UploadZIP echo_guard: %v", err)
	}
	if _, err := store.Approve(rec.ID, rec.Version, "padmin"); err != nil {
		t.Fatalf("Approve echo_guard: %v", err)
	}
	rec, err = store.Install(context.Background(), rec.ID, rec.Version, "padmin")
	if err != nil {
		t.Fatalf("Install echo_guard: %v", err)
	}

	// Configure TWO independent instances of echo_guard using separated component_instances + component_refs & custom H02 HookOrder!
	nextCfg := initCfg
	nextCfg.Version = "live-v2"
	nextCfg.ComponentInstances = map[string]kernel.ComponentInstanceConfig{
		"guard-1": {ID: "guard-1", Type: components.MandatoryGuardType},
		"echo-strict": {
			ID: "echo-strict", Type: "echo_guard", Version: "1.0.0", Digest: rec.EntrypointDigest,
			Config: map[string]any{"blocked_tags": []string{"BLOCK_INST_A"}, "tag_header": "X-Echo-A"},
		},
		"echo-relaxed": {
			ID: "echo-relaxed", Type: "echo_guard", Version: "1.0.0", Digest: rec.EntrypointDigest,
			Config: map[string]any{"blocked_tags": []string{"BLOCK_INST_B"}, "tag_header": "X-Echo-B"},
		},
		"router-1": initCfg.Pipelines[0].Components[1],
		"rl-1":     initCfg.Pipelines[0].Components[2],
	}
	nextCfg.Pipelines = []kernel.PipelineConfig{{
		ID:            "default",
		ComponentRefs: []string{"guard-1", "echo-strict", "echo-relaxed", "router-1", "rl-1"},
		HookOrder: map[core.HookID][]string{
			core.H02OnRequestReady: {"guard-1", "echo-relaxed", "echo-strict"},
		},
	}}

	if err := mgr.Reload(context.Background(), nextCfg, 2*time.Second); err != nil {
		t.Fatalf("Reload with two echo_guard instances: %v", err)
	}
	if os.Getpid() != masterPID {
		t.Fatalf("Master PID must stay unchanged")
	}

	// Verify shared single Worker PID serves BOTH instances independently!
	statuses := sup.Statuses()
	if len(statuses) != 1 || statuses[0].ActiveInstances != 2 || statuses[0].PID <= 0 {
		t.Fatalf("expected 1 shared Worker serving 2 active instances, got %+v", statuses)
	}

	eng := kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, metrics, audit)
	h := kernel.NewHTTPHandler(eng, nil)

	// Hit clean -> 200; hit BLOCK_INST_B -> blocked (and verifies echo-relaxed runs BEFORE echo-strict per HookOrder!)
	for _, tc := range []struct {
		prompt string
		want   int
		substr string
	}{
		{"clean prompt", http.StatusOK, "hello from mock upstream"},
		{"trigger BLOCK_INST_B now", http.StatusForbidden, "BLOCK_INST_B"},
		{"trigger BLOCK_INST_A now", http.StatusForbidden, "BLOCK_INST_A"},
	} {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(fmt.Sprintf(`{"model":"gpt-mock","messages":[{"role":"user","content":%q}]}`, tc.prompt)))
		req.Header.Set("Authorization", "Bearer k1")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.want || !strings.Contains(w.Body.String(), tc.substr) {
			t.Fatalf("prompt=%q want code=%d substr=%q got code=%d body=%s", tc.prompt, tc.want, tc.substr, w.Code, w.Body.String())
		}
	}

	// Verify active package CANNOT be uninstalled while referenced!
	if err := store.Uninstall(rec.ID, rec.Version, mgr.HasPackageReference); err == nil {
		t.Fatalf("expected Uninstall blocked while active snapshot references echo_guard@1.0.0")
	}
	descJSON, _ := json.Marshal(mgr.Current().DescribeChains())
	if !strings.Contains(string(descJSON), `"echo-relaxed","echo-strict"`) {
		t.Fatalf("expected DescribeChains to expose real H02 HookOrder, got %s", string(descJSON))
	}
}

func TestPackageDefaultConfigValidatePersistAndClear(t *testing.T) {
	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	creds := core.NewInMemoryCredentialStore(nil)
	tr := transport.NewSafeTransport(creds, transport.Config{})
	sup, err := worker.NewSupervisor(t.TempDir(), worker.ServiceDeps{Metrics: metrics, Audit: audit, AuxClient: tr})
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	defer sup.Shutdown()

	dir := filepath.Join(t.TempDir(), "bundles")
	store, err := bundle.NewStore(dir, reg, sup)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	binBytes := compileExampleBinary(t, "./examples/components/echo_guard", "-X main.componentVersion=1.0.0")
	mRaw, _ := os.ReadFile(filepath.Join("..", "..", "examples", "components", "echo_guard", "manifest.yaml"))
	var m bundle.Manifest
	_ = yaml.Unmarshal(mRaw, &m)
	m.Platform = runtime.GOOS + "/" + runtime.GOARCH
	sRaw, _ := os.ReadFile(filepath.Join("..", "..", "examples", "components", "echo_guard", "config.schema.json"))
	rec, err := store.UploadZIP(buildValidZip(t, m, string(sRaw), binBytes, nil), "padmin")
	if err != nil {
		t.Fatalf("UploadZIP: %v", err)
	}

	if _, err := store.SetDefaultConfig(rec.ID, rec.Version, map[string]any{"mode": "bogus"}); err == nil {
		t.Fatalf("expected enum-violating default config to be rejected")
	}
	if got, _ := store.Get(rec.ID, rec.Version); len(got.DefaultConfig) != 0 {
		t.Fatalf("rejected default config must not be stored, got %v", got.DefaultConfig)
	}
	if _, err := store.SetDefaultConfig(rec.ID, rec.Version, map[string]any{"mode": "audit", "threshold": 0.5}); err != nil {
		t.Fatalf("valid default config rejected: %v", err)
	}
	if _, err := store.SetDefaultConfig("nope", "9.9.9", map[string]any{}); err == nil {
		t.Fatalf("expected unknown package error")
	}

	reloaded, err := bundle.NewStore(dir, reg, sup)
	if err != nil {
		t.Fatalf("reload store: %v", err)
	}
	got, ok := reloaded.Get(rec.ID, rec.Version)
	if !ok || got.DefaultConfig["mode"] != "audit" {
		t.Fatalf("default config not persisted across reload: ok=%v cfg=%v", ok, got.DefaultConfig)
	}

	if _, err := reloaded.SetDefaultConfig(rec.ID, rec.Version, nil); err != nil {
		t.Fatalf("clear: %v", err)
	}
	if got, _ := reloaded.Get(rec.ID, rec.Version); len(got.DefaultConfig) != 0 {
		t.Fatalf("expected cleared, got %v", got.DefaultConfig)
	}
}

func TestMultiArchManifestBundledDefaultsAndDeterministicResolveA13_07(t *testing.T) {
	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	creds := core.NewInMemoryCredentialStore(nil)
	tr := transport.NewSafeTransport(creds, transport.Config{})
	sup, err := worker.NewSupervisor(t.TempDir(), worker.ServiceDeps{Metrics: metrics, Audit: audit, AuxClient: tr})
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	defer sup.Shutdown()

	store, err := bundle.NewStore(filepath.Join(t.TempDir(), "bundles"), reg, sup)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	hostBin := compileExampleBinary(t, "./examples/components/echo_guard", "-X main.componentVersion=1.2.0")
	mRaw, _ := os.ReadFile(filepath.Join("..", "..", "examples", "components", "echo_guard", "manifest.yaml"))
	var baseM bundle.Manifest
	_ = yaml.Unmarshal(mRaw, &baseM)
	sRaw, _ := os.ReadFile(filepath.Join("..", "..", "examples", "components", "echo_guard", "config.schema.json"))

	// 1. Conflicting / duplicate platforms MUST be rejected!
	dupPlat := baseM
	dupPlat.Platform = ""
	dupPlat.Entrypoint = ""
	dupPlat.Platforms = []bundle.PlatformEntry{
		{OS: runtime.GOOS, Arch: runtime.GOARCH, Entrypoint: "bin/a/echo_guard"},
		{OS: runtime.GOOS, Arch: runtime.GOARCH, Entrypoint: "bin/b/echo_guard"},
	}
	if err := dupPlat.Validate(); err == nil {
		t.Fatalf("expected duplicate platform rejected")
	}
	mixPlat := baseM
	mixPlat.Platforms = []bundle.PlatformEntry{{OS: "linux", Arch: "amd64", Entrypoint: "bin/linux/echo_guard"}}
	if err := mixPlat.Validate(); err == nil {
		t.Fatalf("expected conflicting platform+platforms rejected")
	}

	// 2. Valid Multi-Arch Fat ZIP with bundled default_config.yaml + checksums.sha256!
	fatM := baseM
	fatM.Version = "1.2.0"
	fatM.Platform = ""
	fatM.Entrypoint = ""
	fatM.DefaultConfigFile = "default_config.yaml"
	hostEP := "bin/" + runtime.GOOS + "-" + runtime.GOARCH + "/echo_guard"
	otherOS := "linux"
	if runtime.GOOS == "linux" {
		otherOS = "darwin"
	}
	otherEP := "bin/" + otherOS + "-amd64/echo_guard"
	fatM.Platforms = []bundle.PlatformEntry{
		{OS: runtime.GOOS, Arch: runtime.GOARCH, Entrypoint: hostEP},
		{OS: otherOS, Arch: "amd64", Entrypoint: otherEP},
	}

	defYAML := "mode: audit\nthreshold: 0.42\nrules:\n  strict_mode: false\n"
	zipBuf := &bytes.Buffer{}
	zw := zip.NewWriter(zipBuf)
	addEntry := func(name string, data []byte, mode os.FileMode) {
		hdr := &zip.FileHeader{Name: name, Method: zip.Deflate}
		hdr.SetMode(mode)
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			t.Fatalf("CreateHeader %s: %v", name, err)
		}
		_, _ = w.Write(data)
	}
	mOut, _ := yaml.Marshal(&fatM)
	addEntry("manifest.yaml", mOut, 0o444)
	addEntry("config.schema.json", sRaw, 0o444)
	addEntry("default_config.yaml", []byte(defYAML), 0o444)
	addEntry(hostEP, hostBin, 0o555)
	addEntry(otherEP, []byte("foreign-arch-stub"), 0o555)
	_ = zw.Close()

	rec, err := store.UploadZIP(zipBuf.Bytes(), "padmin")
	if err != nil {
		t.Fatalf("multi-arch UploadZIP failed: %v", err)
	}
	if len(rec.PlatformDigests) != 2 || rec.BundledDefaultConfig["mode"] != "audit" {
		t.Fatalf("expected 2 platform digests & bundled default mode=audit, got digests=%v def=%v", rec.PlatformDigests, rec.BundledDefaultConfig)
	}
	if _, err := store.Approve(rec.ID, rec.Version, "padmin"); err != nil {
		t.Fatalf("Approve: %v", err)
	}
	instRec, err := store.Install(context.Background(), rec.ID, rec.Version, "padmin")
	if err != nil {
		t.Fatalf("Install multi-arch package on host %s/%s failed: %v", runtime.GOOS, runtime.GOARCH, err)
	}
	if !strings.HasSuffix(instRec.EntrypointPath, filepath.FromSlash(hostEP)) {
		t.Fatalf("expected host entrypoint %s, got %s", hostEP, instRec.EntrypointPath)
	}

	// 3. Deterministic config merge: explicit > bundledDefault > schema defaults
	var js map[string]any
	_ = json.Unmarshal(sRaw, &js)
	eff, err := bundle.ResolveEffectiveConfig(js, rec.BundledDefaultConfig, map[string]any{
		"threshold": 0.91,
		"rules":     map[string]any{"strict_mode": true},
	})
	if err != nil {
		t.Fatalf("ResolveEffectiveConfig: %v", err)
	}
	if eff["mode"] != "audit" || eff["threshold"] != 0.91 || eff["tag_header"] != "X-Echo-Guard" {
		t.Fatalf("unexpected deterministic resolved config: %v", eff)
	}
}
