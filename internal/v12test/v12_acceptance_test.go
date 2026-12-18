package v12test_test

import (
	"archive/zip"
	"bufio"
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
	"sync"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/lelin1997/llm_gateway/internal/admin"
	"github.com/lelin1997/llm_gateway/internal/bundle"
	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/provider"
	"github.com/lelin1997/llm_gateway/internal/quota"
	"github.com/lelin1997/llm_gateway/internal/replica"
	"github.com/lelin1997/llm_gateway/internal/resources"
	"github.com/lelin1997/llm_gateway/internal/transport"
	"github.com/lelin1997/llm_gateway/internal/worker"
)

func compileBinary(t *testing.T, relPkg, ldflags string) []byte {
	t.Helper()
	out := filepath.Join(t.TempDir(), "comp.bin")
	args := []string{"build"}
	if ldflags != "" {
		args = append(args, "-ldflags", ldflags)
	}
	args = append(args, "-o", out, relPkg)
	cmd := exec.Command("go", args...)
	cmd.Dir = filepath.Join("..", "..")
	if msg, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build %s failed: %v\n%s", relPkg, err, string(msg))
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("read binary: %v", err)
	}
	return b
}

func makeZipFromExample(t *testing.T, exampleName, version, ldflags string) ([]byte, bundle.Manifest) {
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
	m.Platform = runtime.GOOS + "/" + runtime.GOARCH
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

func makeSimpleZip(t *testing.T, id, version, relPkg string, hooks []string, schemaJSON string) []byte {
	t.Helper()
	m := bundle.Manifest{
		ID:          id,
		Version:     version,
		SDKProtocol: "1",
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
	add(m.SchemaFile, []byte(schemaJSON), 0o444)
	add(m.Entrypoint, binBytes, 0o555)
	_ = zw.Close()
	return buf.Bytes()
}

func TestReloadUpgradeConfigReuseRollbackAndUninstallA12_05(t *testing.T) {
	gateCh := make(chan struct{})
	upSrv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, body []byte, w http.ResponseWriter) {
		var req map[string]any
		_ = json.Unmarshal(body, &req)
		if stream, _ := req["stream"].(bool); stream {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)
			_, _ = w.Write([]byte("data: {\"id\":\"1\",\"model\":\"gpt-mock\",\"choices\":[{\"delta\":{\"content\":\"chunk1 \"}}]}\n\n"))
			if fl != nil {
				fl.Flush()
			}
			// Hold active v1 stream until test signals release
			<-gateCh
			_, _ = w.Write([]byte("data: {\"id\":\"2\",\"model\":\"gpt-mock\",\"choices\":[{\"delta\":{\"content\":\"chunk2\"},\"finish_reason\":\"stop\"}]}\n\n"))
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
			if fl != nil {
				fl.Flush()
			}
			return
		}
		provider.WriteMockJSONResponse(w, "gpt-mock", "ok", core.Usage{PromptTokens: 5, CompletionTokens: 2, TotalTokens: 7})
	})
	defer upSrv.Close()

	tmpDir := t.TempDir()
	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk-up"})
	tr := transport.NewSafeTransport(creds, transport.Config{})

	sup, err := worker.NewSupervisor(filepath.Join(tmpDir, "socks"), worker.ServiceDeps{Metrics: metrics, Audit: audit, AuxClient: tr})
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	defer sup.Shutdown()

	bStore, err := bundle.NewStore(filepath.Join(tmpDir, "bundles"), reg, sup)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	zipV1, mV1 := makeZipFromExample(t, "echo_guard", "1.0.0", "-X main.componentVersion=1.0.0")
	recV1, err := bStore.UploadZIP(zipV1, "padmin")
	if err != nil {
		t.Fatalf("UploadZIP v1: %v", err)
	}
	_, _ = bStore.Approve(recV1.ID, recV1.Version, "padmin")
	recV1, err = bStore.Install(context.Background(), recV1.ID, recV1.Version, "padmin")
	if err != nil {
		t.Fatalf("Install v1: %v", err)
	}

	zipBuf := makeSimpleZip(t, "sse_buf_worker", "1.0.0", "./examples/components/sse_buf_worker",
		[]string{"OnResponseData", "OnResponseEnd"},
		`{"type":"object","properties":{"buffer_chars":{"type":"integer","default":1},"suffix_on_eof":{"type":"string","default":" [BUF]"}}}`)
	recBuf, err := bStore.UploadZIP(zipBuf, "padmin")
	if err != nil {
		t.Fatalf("UploadZIP buf: %v", err)
	}
	_, _ = bStore.Approve(recBuf.ID, recBuf.Version, "padmin")
	recBuf, err = bStore.Install(context.Background(), recBuf.ID, recBuf.Version, "padmin")
	if err != nil {
		t.Fatalf("Install buf: %v", err)
	}

	cfg1 := kernel.GatewayConfig{
		Version:             "rel-v1",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants:             []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
		APIKeys: []kernel.APIKeyConfig{
			{ID: "k-caller", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k-caller")},
			{ID: "k-admin", TenantID: "t1", SubjectID: "adm", Role: core.RolePlatformAdmin, KeySHA256: kernel.HashAPIKey("k-admin")},
		},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p1",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "echo-1", Type: mV1.ID, Version: "1.0.0", Digest: recV1.EntrypointDigest, Config: map[string]any{"blocked_tags": []string{"TAG_V1"}}},
				{ID: "buf-1", Type: recBuf.ID, Version: "1.0.0", Digest: recBuf.EntrypointDigest, Config: map[string]any{"buffer_chars": 1, "suffix_on_eof": " [BUF]"}},
				{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{"model": "gpt-mock", "channel": "ch1", "provider": "openai", "endpoint_url": upSrv.URL, "credential_ref": "mk", "allow_private": true}},
				{ID: "rl-1", Type: components.ModelRateLimitType},
			},
		}},
	}

	deps := kernel.ComponentDeps{Metrics: metrics, Audit: audit, AuxClient: tr}
	mgr, err := kernel.NewSnapshotManager(cfg1, reg, deps)
	if err != nil {
		t.Fatalf("NewSnapshotManager: %v", err)
	}
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	eng := kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, metrics, audit)
	adm := admin.NewHandler(mgr, reg, deps, metrics, audit, nil, cfg1)
	adm.SetV12Services(eng, bStore, sup, nil, nil, nil, "local-1")
	dataH := kernel.NewHTTPHandler(eng, nil)

	findPID := func(compID, ver string) int {
		for _, st := range sup.Statuses() {
			if st.ComponentID == compID && st.Version == ver {
				return st.PID
			}
		}
		return 0
	}

	pidV1 := findPID("echo_guard", "1.0.0")
	pidBufInitial := findPID("sse_buf_worker", "1.0.0")
	if pidV1 <= 0 || pidBufInitial <= 0 {
		t.Fatalf("expected live worker PIDs, got echo=%d buf=%d", pidV1, pidBufInitial)
	}

	// 1. Config-only update MUST reuse exact same echo_guard@1.0.0 PID while applying new blocked_tags!
	cfgOnly := cfg1
	cfgOnly.Version = "rel-v1-cfg"
	cfgOnly.Pipelines = []kernel.PipelineConfig{{
		ID: "p1",
		Components: []kernel.ComponentInstanceConfig{
			cfg1.Pipelines[0].Components[0],
			{ID: "echo-1", Type: mV1.ID, Version: "1.0.0", Digest: recV1.EntrypointDigest, Config: map[string]any{"blocked_tags": []string{"TAG_CFG2"}}},
			cfg1.Pipelines[0].Components[2],
			cfg1.Pipelines[0].Components[3],
			cfg1.Pipelines[0].Components[4],
		},
	}}
	if err := mgr.Reload(context.Background(), cfgOnly, 500*time.Millisecond); err != nil {
		t.Fatalf("config-only Reload: %v", err)
	}
	if gotPID := findPID("echo_guard", "1.0.0"); gotPID != pidV1 {
		t.Fatalf("config-only update MUST reuse same Worker PID %d, got %d", pidV1, gotPID)
	}

	// 2. Start long-running SSE request pinned to v1 BEFORE v1->v2 code upgrade!
	tsData := httptest.NewServer(dataH)
	defer tsData.Close()

	var sseRespBody strings.Builder
	var sseCode int
	var sseWG sync.WaitGroup
	sseWG.Add(1)
	go func() {
		defer sseWG.Done()
		req, _ := http.NewRequest(http.MethodPost, tsData.URL+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","stream":true,"messages":[{"role":"user","content":"long stream"}]}`))
		req.Header.Set("Authorization", "Bearer k-caller")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Errorf("SSE request error: %v", err)
			return
		}
		defer resp.Body.Close()
		sseCode = resp.StatusCode
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			sseRespBody.WriteString(sc.Text())
			sseRespBody.WriteByte('\n')
		}
	}()

	// Wait briefly until first SSE chunk arrives so stream is active on old snapshot!
	time.Sleep(150 * time.Millisecond)

	// 3. Import & upgrade to echo_guard@2.0.0 while SSE is mid-flight!
	zipV2, mV2 := makeZipFromExample(t, "echo_guard", "2.0.0", "-X main.componentVersion=2.0.0")
	recV2, err := bStore.UploadZIP(zipV2, "padmin")
	if err != nil {
		t.Fatalf("UploadZIP v2: %v", err)
	}
	_, _ = bStore.Approve(recV2.ID, recV2.Version, "padmin")
	recV2, err = bStore.Install(context.Background(), recV2.ID, recV2.Version, "padmin")
	if err != nil {
		t.Fatalf("Install v2: %v", err)
	}

	cfg2 := cfgOnly
	cfg2.Version = "rel-v2"
	cfg2.Pipelines = []kernel.PipelineConfig{{
		ID: "p1",
		Components: []kernel.ComponentInstanceConfig{
			cfg1.Pipelines[0].Components[0],
			{ID: "echo-1", Type: mV2.ID, Version: "2.0.0", Digest: recV2.EntrypointDigest, Config: map[string]any{"blocked_tags": []string{"TAG_V2"}}},
			cfg1.Pipelines[0].Components[2],
			cfg1.Pipelines[0].Components[3],
			cfg1.Pipelines[0].Components[4],
		},
	}}
	// Publish via admin handler (with long drainTimeout so active v1 SSE finishes before v1 worker stops!)
	cfg2Bytes, _ := json.Marshal(cfg2)
	reqPub := httptest.NewRequest(http.MethodPost, "/api/v1/config/publish", bytes.NewReader(cfg2Bytes))
	reqPub.Header.Set("Authorization", "Bearer k-admin")
	wPub := httptest.NewRecorder()
	adm.ServeHTTP(wPub, reqPub)
	if wPub.Code != http.StatusOK {
		t.Fatalf("admin publish v2 failed: %d %s", wPub.Code, wPub.Body.String())
	}

	pidV2 := findPID("echo_guard", "2.0.0")
	if pidV2 <= 0 || pidV2 == pidV1 {
		t.Fatalf("expected new v2 worker PID distinct from v1=%d, got v2=%d", pidV1, pidV2)
	}
	if findPID("echo_guard", "1.0.0") != pidV1 {
		t.Fatalf("expected old v1 worker PID %d to stay alive while old SSE is draining", pidV1)
	}
	if findPID("sse_buf_worker", "1.0.0") != pidBufInitial {
		t.Fatalf("unrelated worker sse_buf_worker PID must NOT restart during echo_guard upgrade!")
	}

	// Verify new requests execute immediately on v2 while v1 SSE is still blocked!
	reqNew := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"TAG_V2 check"}]}`))
	reqNew.Header.Set("Authorization", "Bearer k-caller")
	wNew := httptest.NewRecorder()
	dataH.ServeHTTP(wNew, reqNew)
	if wNew.Code != http.StatusForbidden {
		t.Fatalf("new request must hit v2 TAG_V2 rule, got %d body=%s", wNew.Code, wNew.Body.String())
	}

	// Release v1 SSE stream and wait for drain reclamation of echo_guard@1.0.0!
	close(gateCh)
	sseWG.Wait()
	if sseCode != http.StatusOK || !strings.Contains(sseRespBody.String(), "[BUF]") {
		t.Fatalf("old v1 SSE stream failed or missed buffer EOF: code=%d body=%s", sseCode, sseRespBody.String())
	}

	// Poll briefly for background drain reaper to stop echo_guard@1.0.0
	reclaimed := false
	for i := 0; i < 40; i++ {
		if findPID("echo_guard", "1.0.0") == 0 {
			reclaimed = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !reclaimed {
		t.Fatalf("expected old v1 worker PID %d to be reclaimed after SSE drain", pidV1)
	}

	// 4. Failed candidate publish MUST leave active v2 intact!
	badCfg := cfg2
	badCfg.Version = "rel-bad"
	badCfg.MandatoryComponents = []string{"nonexistent_mandatory_comp"}
	badBytes, _ := json.Marshal(badCfg)
	reqBad := httptest.NewRequest(http.MethodPost, "/api/v1/config/publish", bytes.NewReader(badBytes))
	reqBad.Header.Set("Authorization", "Bearer k-admin")
	wBad := httptest.NewRecorder()
	adm.ServeHTTP(wBad, reqBad)
	if wBad.Code == http.StatusOK || mgr.Current().Version != "rel-v2" || findPID("echo_guard", "2.0.0") != pidV2 {
		t.Fatalf("failed publish must keep rel-v2 and worker %d intact", pidV2)
	}

	// 5. Revoke k-caller, then rollback to rel-v1 -> k-caller MUST stay revoked after rollback!
	reqRev := httptest.NewRequest(http.MethodPost, "/api/v1/keys/revoke", strings.NewReader(`{"key_id":"k-caller"}`))
	reqRev.Header.Set("Authorization", "Bearer k-admin")
	wRev := httptest.NewRecorder()
	adm.ServeHTTP(wRev, reqRev)
	if wRev.Code != http.StatusOK {
		t.Fatalf("key revoke failed: %d", wRev.Code)
	}
	reqRB := httptest.NewRequest(http.MethodPost, "/api/v1/config/rollback", strings.NewReader(`{"version":"rel-v1"}`))
	reqRB.Header.Set("Authorization", "Bearer k-admin")
	wRB := httptest.NewRecorder()
	adm.ServeHTTP(wRB, reqRB)
	if wRB.Code != http.StatusOK {
		t.Fatalf("rollback failed: %d %s", wRB.Code, wRB.Body.String())
	}
	reqCallAfter := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"hi"}]}`))
	reqCallAfter.Header.Set("Authorization", "Bearer k-caller")
	wCallAfter := httptest.NewRecorder()
	dataH.ServeHTTP(wCallAfter, reqCallAfter)
	if wCallAfter.Code != http.StatusUnauthorized {
		t.Fatalf("rollback MUST NOT resurrect revoked key k-caller, got %d", wCallAfter.Code)
	}

	// 6. Active package uninstall refused (409); after switching off v2, uninstall v2 succeeds!
	reqUnActive := httptest.NewRequest(http.MethodPost, "/api/v1/packages/uninstall", strings.NewReader(`{"id":"echo_guard","version":"1.0.0"}`))
	reqUnActive.Header.Set("Authorization", "Bearer k-admin")
	wUnActive := httptest.NewRecorder()
	adm.ServeHTTP(wUnActive, reqUnActive)
	if wUnActive.Code != http.StatusConflict {
		t.Fatalf("expected 409 uninstalling active v1, got %d %s", wUnActive.Code, wUnActive.Body.String())
	}
	// Since active snapshot rolled back to rel-v1, echo_guard@2.0.0 is no longer referenced once drained -> uninstall succeeds!
	var unV2Code int
	for i := 0; i < 40; i++ {
		reqUnV2 := httptest.NewRequest(http.MethodPost, "/api/v1/packages/uninstall", strings.NewReader(`{"id":"echo_guard","version":"2.0.0"}`))
		reqUnV2.Header.Set("Authorization", "Bearer k-admin")
		wUnV2 := httptest.NewRecorder()
		adm.ServeHTTP(wUnV2, reqUnV2)
		unV2Code = wUnV2.Code
		if unV2Code == http.StatusOK {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if unV2Code != http.StatusOK {
		t.Fatalf("expected uninstall of unreferenced v2 to succeed 200, got %d", unV2Code)
	}
}

func TestWorkerKillRecoveryFailClosedAndMasterRestartA12_06(t *testing.T) {
	upSrv, _ := provider.NewMockUpstreamServer(nil)
	defer upSrv.Close()
	detSrv, _ := provider.NewMockUpstreamServer(func(_ int, _ *http.Request, _ []byte, w http.ResponseWriter) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"action":"allow"}`))
	})
	defer detSrv.Close()

	tmpDir := t.TempDir()
	bundlesDir := filepath.Join(tmpDir, "bundles")
	socksDir := filepath.Join(tmpDir, "socks")

	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	resReg := resources.NewRegistry()
	_ = resReg.Upsert(resources.ApprovedResource{
		ID: "det-a", Type: "detector", TenantID: "*", Protocol: "custom_http",
		EndpointURL: detSrv.URL, AllowPrivate: true, Approved: true, Enabled: true,
	})

	metrics := core.NewInMemoryMetrics()
	audit := core.NewInMemoryAudit()
	sup, err := worker.NewSupervisor(socksDir, worker.ServiceDeps{Metrics: metrics, Audit: audit, AuxClient: tr, Resources: resReg})
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}

	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)
	bStore, _ := bundle.NewStore(bundlesDir, reg, sup)

	zipSG, mSG := makeZipFromExample(t, "secret_guard_worker", "1.0.0", "")
	recSG, err := bStore.UploadZIP(zipSG, "padmin")
	if err != nil {
		t.Fatalf("UploadZIP sg: %v", err)
	}
	_, _ = bStore.Approve(recSG.ID, recSG.Version, "padmin")
	recSG, err = bStore.Install(context.Background(), recSG.ID, recSG.Version, "padmin")
	if err != nil {
		t.Fatalf("Install sg: %v", err)
	}

	cfg := kernel.GatewayConfig{
		Version:             "fault-v1",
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
	eng := kernel.NewEngine(mgr, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, metrics, audit)
	h := kernel.NewHTTPHandler(eng, nil)

	// 1. Disabling approved detector -> SecretGuard Worker MUST fail closed (503)!
	_ = resReg.Upsert(resources.ApprovedResource{
		ID: "det-a", Type: "detector", TenantID: "*", Protocol: "custom_http",
		EndpointURL: detSrv.URL, AllowPrivate: true, Approved: true, Enabled: false,
	})
	reqDisabled := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"hi"}]}`))
	reqDisabled.Header.Set("Authorization", "Bearer k1")
	wDis := httptest.NewRecorder()
	h.ServeHTTP(wDis, reqDisabled)
	if wDis.Code != http.StatusForbidden && wDis.Code != http.StatusServiceUnavailable {
		t.Fatalf("disabled detector must fail closed, got %d body=%s", wDis.Code, wDis.Body.String())
	}

	// Re-enable detector -> passes 200
	_ = resReg.Upsert(resources.ApprovedResource{
		ID: "det-a", Type: "detector", TenantID: "*", Protocol: "custom_http",
		EndpointURL: detSrv.URL, AllowPrivate: true, Approved: true, Enabled: true,
	})

	// 2. Kill live Worker OS process (SIGKILL) -> bounded backoff restart recovery without restart storm!
	killedPID, err := sup.KillWorkerForTest("secret_guard_worker", "1.0.0")
	if err != nil {
		t.Fatalf("KillWorkerForTest: %v", err)
	}
	var newPID int
	for i := 0; i < 40; i++ {
		for _, st := range sup.Statuses() {
			if st.ComponentID == "secret_guard_worker" && st.Healthy && st.PID > 0 && st.PID != killedPID {
				newPID = st.PID
				break
			}
		}
		if newPID > 0 {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if newPID <= 0 {
		t.Fatalf("expected dead worker PID %d to recover cleanly, statuses=%+v", killedPID, sup.Statuses())
	}

	reqAfterKill := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"after kill"}]}`))
	reqAfterKill.Header.Set("Authorization", "Bearer k1")
	wAK := httptest.NewRecorder()
	h.ServeHTTP(wAK, reqAfterKill)
	if wAK.Code != http.StatusOK {
		t.Fatalf("expected 200 after worker crash recovery, got %d body=%s", wAK.Code, wAK.Body.String())
	}

	// 3. Simulate Master crash/restart (shut down mgr+sup, verify BundleStore.RestoreOnStartup & clean socket recovery!)
	_ = mgr.Shutdown(context.Background())
	sup.Shutdown()

	sup2, err := worker.NewSupervisor(socksDir, worker.ServiceDeps{Metrics: metrics, Audit: audit, AuxClient: tr, Resources: resReg})
	if err != nil {
		t.Fatalf("NewSupervisor restart: %v", err)
	}
	defer sup2.Shutdown()
	reg2 := kernel.NewRegistry()
	_ = components.RegisterAll(reg2)
	bStore2, _ := bundle.NewStore(bundlesDir, reg2, sup2)
	if err := bStore2.RestoreOnStartup(context.Background()); err != nil {
		t.Fatalf("RestoreOnStartup: %v", err)
	}
	mgr2, err := kernel.NewSnapshotManager(cfg, reg2, kernel.ComponentDeps{Metrics: metrics, Audit: audit, AuxClient: tr})
	if err != nil {
		t.Fatalf("NewSnapshotManager after restart: %v", err)
	}
	defer func() { _ = mgr2.Shutdown(context.Background()) }()

	eng2 := kernel.NewEngine(mgr2, map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}, tr, metrics, audit)
	h2 := kernel.NewHTTPHandler(eng2, nil)
	reqR := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"post restart"}]}`))
	reqR.Header.Set("Authorization", "Bearer k1")
	wR := httptest.NewRecorder()
	h2.ServeHTTP(wR, reqR)
	if wR.Code != http.StatusOK {
		t.Fatalf("expected 200 after Master restart bundle restore, got %d body=%s", wR.Code, wR.Body.String())
	}
}

func TestTwoReplicaConvergenceMixedVersionsQuotaAndRevokeA12_07(t *testing.T) {
	upSrv, _ := provider.NewMockUpstreamServer(nil)
	defer upSrv.Close()

	var repStore replica.StateStore
	if dsn := os.Getenv("TEST_PG_DSN"); dsn != "" {
		ps, err := replica.NewPGStateStore(context.Background(), dsn)
		if err != nil {
			t.Fatalf("NewPGStateStore: %v", err)
		}
		defer ps.Close()
		repStore = ps
	} else {
		repStore = replica.NewMemoryStateStore()
	}

	var quotaSvc core.QuotaService
	if raddr := os.Getenv("TEST_REDIS_ADDR"); raddr != "" {
		rq, err := quota.NewRedisQuotaEngine(raddr, fmt.Sprintf("v12rep-%d", time.Now().UnixNano()))
		if err != nil {
			t.Fatalf("NewRedisQuotaEngine: %v", err)
		}
		defer rq.Close()
		quotaSvc = rq
	}

	creds := core.NewInMemoryCredentialStore(map[string]string{"mk": "sk"})
	tr := transport.NewSafeTransport(creds, transport.Config{})
	providers := map[string]provider.Provider{"openai": provider.NewOpenAIProvider("openai", nil)}

	type repNode struct {
		sup  *worker.Supervisor
		reg  *kernel.Registry
		b    *bundle.Store
		mgr  *kernel.SnapshotManager
		eng  *kernel.Engine
		rec  *replica.Reconciler
		adm  *admin.Handler
		data http.Handler
	}
	baseCfg := kernel.GatewayConfig{
		Version:             "rep-init",
		MandatoryComponents: []string{components.MandatoryGuardType},
		Tenants:             []kernel.TenantConfig{{ID: "t1", DefaultPipelineID: "p1", AllowedPipelines: []string{"p1"}, AllowedModels: []string{"*"}, AllowedChannels: []string{"*"}}},
		APIKeys: []kernel.APIKeyConfig{
			{ID: "k1", TenantID: "t1", SubjectID: "u1", Role: core.RoleCaller, KeySHA256: kernel.HashAPIKey("k1")},
			{ID: "kadm", TenantID: "t1", SubjectID: "adm", Role: core.RolePlatformAdmin, KeySHA256: kernel.HashAPIKey("kadm")},
		},
		Pipelines: []kernel.PipelineConfig{{
			ID: "p1",
			Components: []kernel.ComponentInstanceConfig{
				{ID: "guard-1", Type: components.MandatoryGuardType},
				{ID: "router-1", Type: components.RouterBasicType, Config: map[string]any{"model": "gpt-mock", "channel": "ch1", "provider": "openai", "endpoint_url": upSrv.URL, "credential_ref": "mk", "allow_private": true}},
				{ID: "rl-1", Type: components.ModelRateLimitType},
			},
		}},
	}

	makeNode := func(id string) *repNode {
		dir := t.TempDir()
		m := core.NewInMemoryMetrics()
		a := core.NewInMemoryAudit()
		deps := kernel.ComponentDeps{Metrics: m, Audit: a, Quota: quotaSvc, AuxClient: tr}
		sup, err := worker.NewSupervisor(filepath.Join(dir, "s"), worker.ServiceDeps{Metrics: m, Audit: a, AuxClient: tr})
		if err != nil {
			t.Fatalf("sup %s: %v", id, err)
		}
		reg := kernel.NewRegistry()
		_ = components.RegisterAll(reg)
		bs, _ := bundle.NewStore(filepath.Join(dir, "b"), reg, sup)
		bs.SetArtifactSyncHook(func(ctx context.Context, rec bundle.PackageRecord, rawZip []byte) error {
			var defJSON string
			if len(rec.DefaultConfig) > 0 {
				if b, err := json.Marshal(rec.DefaultConfig); err == nil {
					defJSON = string(b)
				}
			}
			return repStore.PutArtifact(ctx, replica.ArtifactBlob{
				PackageID: rec.ID, Version: rec.Version, PackageDigest: rec.PackageDigest,
				Status: string(rec.Status), ZipBytes: rawZip, DefaultConfigJSON: defJSON, ApprovedBy: rec.ApprovedBy,
			})
		})
		mgr, err := kernel.NewSnapshotManager(baseCfg, reg, deps)
		if err != nil {
			t.Fatalf("mgr %s: %v", id, err)
		}
		eng := kernel.NewEngine(mgr, providers, tr, m, a)
		rec := replica.NewReconciler(id, repStore, bs, reg, sup, mgr)
		adm := admin.NewHandler(mgr, reg, deps, m, a, nil, baseCfg)
		adm.SetV12Services(eng, bs, sup, nil, repStore, rec, id)
		return &repNode{sup: sup, reg: reg, b: bs, mgr: mgr, eng: eng, rec: rec, adm: adm, data: kernel.NewHTTPHandler(eng, nil)}
	}

	repA := makeNode("replica-a")
	defer func() { _ = repA.mgr.Shutdown(context.Background()); repA.sup.Shutdown() }()
	repB := makeNode("replica-b")
	defer func() { _ = repB.mgr.Shutdown(context.Background()); repB.sup.Shutdown() }()

	// Publish v1 artifact + desired config via Replica A admin
	zipV1, mV1 := makeZipFromExample(t, "echo_guard", "1.0.0", "-X main.componentVersion=1.0.0")
	recV1, err := repA.b.UploadZIP(zipV1, "kadm")
	if err != nil {
		t.Fatalf("Upload v1 on repA: %v", err)
	}
	_, _ = repA.b.Approve(recV1.ID, recV1.Version, "kadm")
	recV1, _ = repA.b.Install(context.Background(), recV1.ID, recV1.Version, "kadm")

	zipV2, mV2 := makeZipFromExample(t, "echo_guard", "2.0.0", "-X main.componentVersion=2.0.0")
	recV2, err := repA.b.UploadZIP(zipV2, "kadm")
	if err != nil {
		t.Fatalf("Upload v2 on repA: %v", err)
	}
	_, _ = repA.b.Approve(recV2.ID, recV2.Version, "kadm")
	recV2, _ = repA.b.Install(context.Background(), recV2.ID, recV2.Version, "kadm")

	cfgV1 := baseCfg
	cfgV1.Version = "rep-v1"
	compListV1 := []kernel.ComponentInstanceConfig{
		baseCfg.Pipelines[0].Components[0],
		{ID: "echo-1", Type: mV1.ID, Version: "1.0.0", Digest: recV1.EntrypointDigest},
		baseCfg.Pipelines[0].Components[1],
	}
	if quotaSvc != nil {
		// Enforce shared Redis 4 RPM quota across BOTH replicas regardless of v1/v2 version!
		compListV1 = append(compListV1, kernel.ComponentInstanceConfig{
			ID: "quota-1", Type: components.QuotaGuardType, Config: map[string]any{"rpm_limit": 4, "tpm_limit": 100000, "concurrency_limit": 10, "daily_budget_usd": 100.0},
		})
	} else {
		compListV1 = append(compListV1, baseCfg.Pipelines[0].Components[2])
	}
	cfgV1.Pipelines = []kernel.PipelineConfig{{ID: "p1", Components: compListV1}}
	bV1, _ := json.Marshal(cfgV1)
	reqP1 := httptest.NewRequest(http.MethodPost, "/api/v1/config/publish", bytes.NewReader(bV1))
	reqP1.Header.Set("Authorization", "Bearer kadm")
	wP1 := httptest.NewRecorder()
	repA.adm.ServeHTTP(wP1, reqP1)
	if wP1.Code != http.StatusOK {
		t.Fatalf("publish rep-v1 failed: %d %s", wP1.Code, wP1.Body.String())
	}

	if err := repA.rec.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("repA reconcile v1: %v", err)
	}
	if err := repB.rec.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("repB reconcile v1: %v", err)
	}
	if repA.mgr.Current().Version != "rep-v1" || repB.mgr.Current().Version != "rep-v1" {
		t.Fatalf("both replicas should converge to rep-v1")
	}

	// Inject fault on Replica B so upgrade to rep-v2 causes observable mixed-version skew!
	repB.rec.SetFaultHook(func(_ context.Context) error {
		return fmt.Errorf("simulated slow replica pull")
	})

	cfgV2 := cfgV1
	cfgV2.Version = "rep-v2"
	compListV2 := append([]kernel.ComponentInstanceConfig(nil), compListV1...)
	compListV2[1] = kernel.ComponentInstanceConfig{ID: "echo-1", Type: mV2.ID, Version: "2.0.0", Digest: recV2.EntrypointDigest}
	cfgV2.Pipelines = []kernel.PipelineConfig{{ID: "p1", Components: compListV2}}
	bV2, _ := json.Marshal(cfgV2)
	reqP2 := httptest.NewRequest(http.MethodPost, "/api/v1/config/publish", bytes.NewReader(bV2))
	reqP2.Header.Set("Authorization", "Bearer kadm")
	wP2 := httptest.NewRecorder()
	repA.adm.ServeHTTP(wP2, reqP2)
	if wP2.Code != http.StatusOK {
		t.Fatalf("publish rep-v2 failed: %d %s", wP2.Code, wP2.Body.String())
	}

	_ = repA.rec.ReconcileOnce(context.Background())
	_ = repB.rec.ReconcileOnce(context.Background()) // fails intentionally

	if repA.mgr.Current().Version != "rep-v2" || repB.mgr.Current().Version != "rep-v1" {
		t.Fatalf("expected version skew A=rep-v2 B=rep-v1, got A=%s B=%s", repA.mgr.Current().Version, repB.mgr.Current().Version)
	}

	// Verify /api/v1/replicas exposes observable version difference & failure reason!
	reqSt := httptest.NewRequest(http.MethodGet, "/api/v1/replicas", nil)
	reqSt.Header.Set("Authorization", "Bearer kadm")
	wSt := httptest.NewRecorder()
	repA.adm.ServeHTTP(wSt, reqSt)
	if wSt.Code != http.StatusOK || !strings.Contains(wSt.Body.String(), "simulated slow replica pull") {
		t.Fatalf("expected observable replica error in /api/v1/replicas: %d %s", wSt.Code, wSt.Body.String())
	}

	// While mixed versions (A=v2, B=v1), shared Redis RPM=4 MUST NOT be amplified across replicas!
	if quotaSvc != nil {
		okCount := 0
		for i := 0; i < 6; i++ {
			targetHandler := repA.data
			if i%2 == 1 {
				targetHandler = repB.data
			}
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-mock","messages":[{"role":"user","content":"quota mix"}]}`))
			req.Header.Set("Authorization", "Bearer k1")
			w := httptest.NewRecorder()
			targetHandler.ServeHTTP(w, req)
			if w.Code == http.StatusOK {
				okCount++
			}
		}
		if okCount != 4 {
			t.Fatalf("shared Redis quota across mixed versions (A=v2, B=v1) MUST allow exactly 4 requests, got %d", okCount)
		}
	}

	// Heal Replica B -> converges to rep-v2 with its own distinct Worker PID!
	repB.rec.SetFaultHook(nil)
	if err := repB.rec.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("repB heal reconcile failed: %v", err)
	}
	if repB.mgr.Current().Version != "rep-v2" {
		t.Fatalf("expected repB converged to rep-v2, got %s", repB.mgr.Current().Version)
	}
	if repA.sup.Statuses()[0].PID == repB.sup.Statuses()[0].PID {
		t.Fatalf("expected separate local worker PIDs on repA and repB, both=%d", repA.sup.Statuses()[0].PID)
	}

	// Readiness gate test: new Replica C starts NOT ready until initial ReconcileOnce finishes!
	repC := makeNode("replica-c")
	defer func() { _ = repC.mgr.Shutdown(context.Background()); repC.sup.Shutdown() }()
	wRzBefore := httptest.NewRecorder()
	repC.adm.ServeHTTP(wRzBefore, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if wRzBefore.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected new replica /readyz=503 before initial convergence, got %d", wRzBefore.Code)
	}
	if err := repC.rec.ReconcileOnce(context.Background()); err != nil {
		t.Fatalf("repC reconcile failed: %v", err)
	}
	wRzAfter := httptest.NewRecorder()
	repC.adm.ServeHTTP(wRzAfter, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if wRzAfter.Code != http.StatusOK {
		t.Fatalf("expected converged replica /readyz=200, got %d", wRzAfter.Code)
	}
}
