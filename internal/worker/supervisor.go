package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/telemetry"
	sdk "github.com/lelin1997/llm_gateway/pkg/componentsdk"
)

// WorkerSpec describes a precompiled local Worker executable bound to an immutable digest.
type WorkerSpec struct {
	ComponentID       string
	Version           string
	Digest            string // SHA-256 of entrypoint binary
	PackageDigest     string // SHA-256 of entire ZIP bundle
	BinaryPath        string
	PreferredProtocol string // "1" or "2" (default "2")
	DeclaredHooks     []core.HookID
	DeclaredServices  []string
	Capabilities      []core.CapabilityDecl
	StateViews        []core.StateViewSpec
	Descriptor        *telemetry.PackageDescriptorSnapshot
	RequiresBefore    []string
	AllowedFields     map[core.HookID][]sdk.FieldID
	Schema            map[string]any
	Mandatory         bool
}

func (s WorkerSpec) Key() string {
	return s.ComponentID + "@" + s.Version + "#" + s.Digest
}

// WorkerStatus exposes live process health, PID, version, digest, and errors to Control Plane / Web.
type WorkerStatus struct {
	Key              string    `json:"key"`
	ComponentID      string    `json:"component_id"`
	Version          string    `json:"version"`
	Digest           string    `json:"digest"`
	ProtocolVersion  string    `json:"protocol_version,omitempty"`
	Generation       uint64    `json:"generation"`
	PID              int       `json:"pid"`
	State            string    `json:"state"` // starting, ready, degraded, restarting, stopped
	Healthy          bool      `json:"healthy"`
	LegacyProjection bool      `json:"legacy_projection,omitempty"`
	ActiveInstances  int       `json:"active_instances"`
	InflightCalls    int       `json:"inflight_calls"`
	Restarts         int       `json:"restarts"`
	SocketPath       string    `json:"socket_path"`
	SandboxMode      string    `json:"sandbox_mode,omitempty"`
	LastError        string    `json:"last_error,omitempty"`
	StartedAt        time.Time `json:"started_at"`
}

// InstanceHandle binds an active component instance generation to its supervising ManagedWorker.
type InstanceHandle struct {
	worker     *ManagedWorker
	instanceID string
	generation uint64
}

func (h *InstanceHandle) InvokeHook(ctx context.Context, scope ActiveCallScope, req sdk.InvokeHookReq) (sdk.InvokeHookResp, error) {
	if h == nil || h.worker == nil {
		return sdk.InvokeHookResp{}, core.NewError(core.CodeServiceUnavailable, core.SourceComponent, "worker handle nil", true)
	}
	client := h.worker.CurrentClient()
	if client == nil {
		return sdk.InvokeHookResp{}, core.NewError(core.CodeServiceUnavailable, core.SourceComponent, "worker process unavailable", true)
	}
	req.InstanceID = h.instanceID
	req.Generation = h.generation
	return client.InvokeHook(ctx, scope, req)
}

func (h *InstanceHandle) WorkerPID() int {
	if h == nil || h.worker == nil {
		return 0
	}
	h.worker.mu.RLock()
	defer h.worker.mu.RUnlock()
	return h.worker.pid
}

func (h *InstanceHandle) HookMask(hook core.HookID) sdk.FieldMask {
	if h == nil || h.worker == nil {
		return sdk.LegacyHookMask(sdk.HookID(hook))
	}
	h.worker.mu.RLock()
	m, ok := h.worker.fieldMasks[hook]
	h.worker.mu.RUnlock()
	if !ok {
		return sdk.LegacyHookMask(sdk.HookID(hook))
	}
	return m
}

func (h *InstanceHandle) WireVersion() uint8 {
	if h == nil || h.worker == nil {
		return sdk.WireVersion1
	}
	cl := h.worker.CurrentClient()
	if cl == nil {
		return sdk.WireVersion1
	}
	return cl.WireVersion()
}

type Supervisor struct {
	socketDir    string
	ownedSockDir bool
	workBaseDir  string
	deps         ServiceDeps
	sandbox      SandboxConfig

	mu       sync.Mutex
	workers  map[string]*ManagedWorker
	genSeq   atomic.Uint64
	sockSeq  atomic.Uint64
	stopOnce sync.Once
	closed   bool
}

func NewSupervisor(socketDir string, deps ServiceDeps) (*Supervisor, error) {
	workBase := socketDir
	if workBase == "" {
		workBase = filepath.Join(os.TempDir(), fmt.Sprintf("llmgw-work-%d", os.Getpid()))
	}
	if absBase, err := filepath.Abs(workBase); err == nil {
		workBase = absBase
	}
	if err := os.MkdirAll(workBase, 0o700); err != nil {
		return nil, fmt.Errorf("create worker work dir: %w", err)
	}
	_ = os.Chmod(workBase, 0o700)

	// macOS sockaddr_un.sun_path is capped at 104 bytes; ensure socketDir stays compact (<64 bytes).
	ownedSock := false
	resolvedSockDir := workBase
	if len(resolvedSockDir) > 60 {
		h := sha256.Sum256([]byte(workBase))
		resolvedSockDir = filepath.Join("/tmp", fmt.Sprintf("lgw-%d-%s", os.Getpid(), hex.EncodeToString(h[:4])))
		if err := os.MkdirAll(resolvedSockDir, 0o700); err != nil {
			return nil, fmt.Errorf("create compact socket dir: %w", err)
		}
		_ = os.Chmod(resolvedSockDir, 0o700)
		ownedSock = true
	}

	// Clean stale orphan .sock files on startup.
	if entries, err := os.ReadDir(resolvedSockDir); err == nil {
		for _, ent := range entries {
			if strings.HasSuffix(ent.Name(), ".sock") {
				_ = os.RemoveAll(filepath.Join(resolvedSockDir, ent.Name()))
			}
		}
	}
	if entries, err := os.ReadDir(workBase); err == nil {
		for _, ent := range entries {
			if strings.HasPrefix(ent.Name(), "work-") {
				_ = os.RemoveAll(filepath.Join(workBase, ent.Name()))
			}
		}
	}
	return &Supervisor{
		socketDir:    resolvedSockDir,
		ownedSockDir: ownedSock,
		workBaseDir:  workBase,
		deps:         deps,
		workers:      make(map[string]*ManagedWorker),
	}, nil
}

// SetSandboxConfig validates and applies the OS sandbox policy for future Worker processes.
func (s *Supervisor) SetSandboxConfig(cfg SandboxConfig) error {
	resolved, err := ValidateSandboxConfig(cfg)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.sandbox = resolved
	s.mu.Unlock()
	return nil
}

// ProbeBinary launches a short-lived Worker process solely to verify protocol handshake,
// declared hooks vs real registered hooks, and services during T02 Install before approving execution.
func (s *Supervisor) ProbeBinary(ctx context.Context, spec WorkerSpec) (sdk.HandshakeResp, error) {
	if err := verifyBinaryDigest(spec.BinaryPath, spec.Digest); err != nil {
		return sdk.HandshakeResp{}, err
	}
	gen := s.genSeq.Add(1)
	mw := s.newManagedWorker(spec, gen)
	if err := mw.startProcess(ctx); err != nil {
		mw.forceStop()
		return sdk.HandshakeResp{}, err
	}
	hs := mw.handshake
	mw.forceStop()
	return hs, nil
}

// AcquireInstance starts or reuses the Worker matching spec, configures instanceID@generation, and returns a handle.
// Config-only reloads reuse the exact same Worker PID while creating an immutable generation inside it!
func (s *Supervisor) AcquireInstance(ctx context.Context, spec WorkerSpec, instanceID string, cfg map[string]any) (*InstanceHandle, error) {
	if err := verifyBinaryDigest(spec.BinaryPath, spec.Digest); err != nil {
		return nil, err
	}
	gen := s.genSeq.Add(1)

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, fmt.Errorf("worker supervisor closed")
	}
	sb := s.sandbox
	mw, exists := s.workers[spec.Key()]
	if !exists {
		mw = s.newManagedWorkerWithSandbox(spec, gen, sb)
		s.workers[spec.Key()] = mw
	}
	mw.addRef()
	s.mu.Unlock()

	if err := mw.ensureStarted(ctx); err != nil {
		s.ReleaseInstance(&InstanceHandle{worker: mw, instanceID: instanceID, generation: gen})
		return nil, err
	}

	client := mw.CurrentClient()
	if client == nil {
		s.ReleaseInstance(&InstanceHandle{worker: mw, instanceID: instanceID, generation: gen})
		return nil, fmt.Errorf("worker %s not ready", spec.Key())
	}

	if err := client.ConfigureInstance(ctx, instanceID, gen, cfg); err != nil {
		s.ReleaseInstance(&InstanceHandle{worker: mw, instanceID: instanceID, generation: gen})
		return nil, fmt.Errorf("configure worker instance %q: %w", instanceID, err)
	}

	mw.recordInstance(instanceID, gen, cfg)
	return &InstanceHandle{
		worker:     mw,
		instanceID: instanceID,
		generation: gen,
	}, nil
}

func (s *Supervisor) ReleaseInstance(h *InstanceHandle) {
	if h == nil || h.worker == nil {
		return
	}
	mw := h.worker
	if cl := mw.CurrentClient(); cl != nil {
		rctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_ = cl.ReleaseInstance(rctx, h.instanceID, h.generation)
		cancel()
	}
	mw.removeInstance(h.instanceID, h.generation)

	if mw.releaseRef() == 0 {
		s.mu.Lock()
		if cur, ok := s.workers[mw.spec.Key()]; ok && cur == mw && mw.refs.Load() == 0 {
			delete(s.workers, mw.spec.Key())
			s.mu.Unlock()
			mw.stopGraceful()
			return
		}
		s.mu.Unlock()
	}
}

func (s *Supervisor) Statuses() []WorkerStatus {
	s.mu.Lock()
	list := make([]*ManagedWorker, 0, len(s.workers))
	for _, w := range s.workers {
		list = append(list, w)
	}
	s.mu.Unlock()

	out := make([]WorkerStatus, 0, len(list))
	for _, w := range list {
		out = append(out, w.status())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

// KillWorkerForTest terminates the live child OS process for a matching componentID+version (used in A12-06 fault tests).
func (s *Supervisor) KillWorkerForTest(componentID, version string) (int, error) {
	s.mu.Lock()
	var target *ManagedWorker
	for _, w := range s.workers {
		if w.spec.ComponentID == componentID && (version == "" || w.spec.Version == version) {
			target = w
			break
		}
	}
	s.mu.Unlock()
	if target == nil {
		return 0, fmt.Errorf("active worker %s@%s not found", componentID, version)
	}
	target.mu.RLock()
	cmd := target.cmd
	pid := target.pid
	target.mu.RUnlock()
	if cmd == nil || cmd.Process == nil {
		return 0, fmt.Errorf("worker process not running")
	}
	return pid, cmd.Process.Kill()
}

func (s *Supervisor) Shutdown() {
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		list := make([]*ManagedWorker, 0, len(s.workers))
		for _, w := range s.workers {
			list = append(list, w)
		}
		s.workers = make(map[string]*ManagedWorker)
		s.mu.Unlock()

		for _, w := range list {
			w.stopGraceful()
		}
		if s.ownedSockDir && s.socketDir != "" {
			_ = os.RemoveAll(s.socketDir)
		}
	})
}

func (s *Supervisor) newManagedWorker(spec WorkerSpec, gen uint64) *ManagedWorker {
	s.mu.Lock()
	sb := s.sandbox
	s.mu.Unlock()
	return s.newManagedWorkerWithSandbox(spec, gen, sb)
}

func (s *Supervisor) newManagedWorkerWithSandbox(spec WorkerSpec, gen uint64, sb SandboxConfig) *ManagedWorker {
	seq := s.sockSeq.Add(1)
	sockPath := filepath.Join(s.socketDir, fmt.Sprintf("w-%d-%d.sock", seq, time.Now().UnixNano()%100000))
	workDir := filepath.Join(s.workBaseDir, fmt.Sprintf("work-%d", seq))
	if sb.Mode == "" {
		sb.Mode = SandboxModeNone
	}
	return &ManagedWorker{
		spec:       spec,
		generation: gen,
		sockPath:   sockPath,
		workDir:    workDir,
		deps:       s.deps,
		sandbox:    sb,
		state:      "starting",
		configs:    make(map[string]configuredGen),
		stopCh:     make(chan struct{}),
	}
}

type configuredGen struct {
	id  string
	gen uint64
	cfg map[string]any
}

type ManagedWorker struct {
	spec       WorkerSpec
	generation uint64
	sockPath   string
	workDir    string
	deps       ServiceDeps
	sandbox    SandboxConfig

	startMu sync.Mutex
	mu      sync.RWMutex
	cmd     *exec.Cmd
	pid     int
	client  *IPCClient
	ln      net.Listener
	handshake        sdk.HandshakeResp
	fieldMasks       map[core.HookID]sdk.FieldMask
	legacyProjection bool
	protocolVersion  string
	state            string
	healthy          bool
	restarts         int
	lastErr          string
	startedAt        time.Time
	configs          map[string]configuredGen

	refs     atomic.Int32
	stopping atomic.Bool
	stopCh   chan struct{}
	monOnce  sync.Once
}

func (w *ManagedWorker) addRef() int32     { return w.refs.Add(1) }
func (w *ManagedWorker) releaseRef() int32 { return w.refs.Add(-1) }

func (w *ManagedWorker) CurrentClient() *IPCClient {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.client
}

func (w *ManagedWorker) recordInstance(id string, gen uint64, cfg map[string]any) {
	w.mu.Lock()
	w.configs[fmt.Sprintf("%s#%d", id, gen)] = configuredGen{id: id, gen: gen, cfg: cfg}
	w.mu.Unlock()
}

func (w *ManagedWorker) removeInstance(id string, gen uint64) {
	w.mu.Lock()
	delete(w.configs, fmt.Sprintf("%s#%d", id, gen))
	w.mu.Unlock()
}

func (w *ManagedWorker) ensureStarted(ctx context.Context) error {
	w.startMu.Lock()
	defer w.startMu.Unlock()

	if w.CurrentClient() != nil && w.healthy {
		return nil
	}
	if err := w.startProcess(ctx); err != nil {
		return err
	}
	w.monOnce.Do(func() {
		go w.monitorLoop()
	})
	return nil
}

func (w *ManagedWorker) startProcess(ctx context.Context) error {
	_ = os.Remove(w.sockPath)
	if err := os.MkdirAll(w.workDir, 0o700); err != nil {
		return fmt.Errorf("create isolated worker dir: %w", err)
	}

	ln, err := net.Listen("unix", w.sockPath)
	if err != nil {
		return fmt.Errorf("listen worker uds %s: %w", w.sockPath, err)
	}
	_ = os.Chmod(w.sockPath, 0o600)

	binPath := w.spec.BinaryPath
	if absBin, err := filepath.Abs(binPath); err == nil {
		binPath = absBin
	}
	prefProto := w.spec.PreferredProtocol
	if prefProto == "" {
		prefProto = sdk.SDKProtocolV2
	}
	// Direct process exec or OS sandbox wrapper (no shell), scrubbed environment (zero Master secrets!).
	prog, args, env, dir, berr := BuildWorkerCommand(w.sandbox, binPath, w.sockPath, w.workDir, prefProto, w.spec.ComponentID, w.spec.Version)
	if berr != nil {
		_ = ln.Close()
		_ = os.Remove(w.sockPath)
		return fmt.Errorf("build worker command: %w", berr)
	}
	cmd := exec.Command(prog, args...)
	cmd.Dir = dir
	cmd.Env = env
	bootErr := &cappedBuffer{max: 4096}
	stdioCap := &stdioTelemetryWriter{
		bootErr: bootErr,
		deps:    w.deps,
		spec:    w.spec,
		gen:     w.generation,
	}
	cmd.Stdout = &stdioTelemetryWriter{deps: w.deps, spec: w.spec, gen: w.generation, level: "info"}
	cmd.Stderr = stdioCap

	if err := cmd.Start(); err != nil {
		_ = ln.Close()
		_ = os.Remove(w.sockPath)
		emitLifecycleLog(w.deps, w.spec, w.generation, "error", fmt.Sprintf("worker binary start failed: %v", err))
		return fmt.Errorf("start worker binary %s: %w", binPath, err)
	}

	// Wait for Worker UDS dial with bounded timeout.
	acceptCh := make(chan net.Conn, 1)
	acceptErrCh := make(chan error, 1)
	go func() {
		conn, aerr := ln.Accept()
		if aerr != nil {
			acceptErrCh <- aerr
			return
		}
		acceptCh <- conn
	}()

	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	var conn net.Conn
	select {
	case conn = <-acceptCh:
	case aerr := <-acceptErrCh:
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		_ = ln.Close()
		_ = os.Remove(w.sockPath)
		return fmt.Errorf("worker accept failed: %w (%s)", aerr, strings.TrimSpace(bootErr.String()))
	case <-waitCtx.Done():
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		_ = ln.Close()
		_ = os.Remove(w.sockPath)
		return fmt.Errorf("worker %s did not connect to UDS within deadline (%s)", w.spec.Key(), strings.TrimSpace(bootErr.String()))
	}

	client := NewIPCClient(conn, w.spec.DeclaredServices, w.deps, defaultMaxInflight)
	hsCtx, hsCancel := context.WithTimeout(ctx, 3*time.Second)
	defer hsCancel()
	hs, err := client.Handshake(hsCtx, w.generation, prefProto)
	if err != nil {
		_ = client.Close()
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		_ = ln.Close()
		_ = os.Remove(w.sockPath)
		return fmt.Errorf("worker handshake failed: %w", err)
	}

	masks, legacyProj, err := verifyHandshakeAgainstSpec(hs, w.spec)
	if err != nil {
		_ = client.Close()
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		_ = ln.Close()
		_ = os.Remove(w.sockPath)
		emitLifecycleLog(w.deps, w.spec, w.generation, "error", fmt.Sprintf("worker handshake verification failed: %v", err))
		return err
	}

	client.SetWorkerMeta(buildWorkerMeta(w.spec, w.generation))
	emitLifecycleLog(w.deps, w.spec, w.generation, "info", fmt.Sprintf("worker ready pid=%d protocol=%s", cmd.Process.Pid, hs.ProtocolVersion))

	w.mu.Lock()
	w.cmd = cmd
	w.pid = cmd.Process.Pid
	w.ln = ln
	w.client = client
	w.handshake = hs
	w.fieldMasks = masks
	w.legacyProjection = legacyProj
	w.protocolVersion = hs.ProtocolVersion
	w.state = "ready"
	w.healthy = true
	w.lastErr = ""
	w.startedAt = time.Now().UTC()
	w.mu.Unlock()

	// Reap child process when it exits cleanly or unexpectedly.
	go func(c *exec.Cmd, cl *IPCClient) {
		werr := c.Wait()
		_ = cl.Close()
		w.mu.Lock()
		if w.cmd == c {
			w.healthy = false
			if w.stopping.Load() {
				w.state = "stopped"
			} else {
				w.state = "degraded"
				if werr != nil {
					w.lastErr = werr.Error()
				} else {
					w.lastErr = "worker exited unexpectedly"
				}
				emitLifecycleLog(w.deps, w.spec, w.generation, "error", "worker exited unexpectedly: "+w.lastErr)
			}
			w.client = nil
		}
		w.mu.Unlock()
	}(cmd, client)

	return nil
}

func (w *ManagedWorker) monitorLoop() {
	backoff := 200 * time.Millisecond
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-w.stopCh:
			return
		case <-ticker.C:
			if w.stopping.Load() || w.refs.Load() <= 0 {
				continue
			}
			cl := w.CurrentClient()
			if cl != nil {
				hctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
				_, err := cl.Health(hctx)
				cancel()
				if err == nil {
					backoff = 200 * time.Millisecond
					continue
				}
				w.mu.Lock()
				w.healthy = false
				w.state = "restarting"
				w.lastErr = "health probe failed: " + err.Error()
				w.mu.Unlock()
				_ = cl.Close()
			}

			// Bounded restart backoff to prevent crash-loop storms.
			if err := verifyBinaryDigest(w.spec.BinaryPath, w.spec.Digest); err != nil {
				w.mu.Lock()
				w.state = "degraded"
				w.lastErr = "digest verification blocked restart: " + err.Error()
				w.mu.Unlock()
				time.Sleep(backoff)
				continue
			}

			time.Sleep(backoff)
			if w.stopping.Load() || w.refs.Load() <= 0 {
				return
			}
			w.startMu.Lock()
			if !w.stopping.Load() && w.CurrentClient() == nil {
				rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				err := w.startProcess(rctx)
				cancel()
				w.mu.Lock()
				w.restarts++
				if err != nil {
					w.lastErr = err.Error()
					w.state = "degraded"
				} else {
					// Replay all active instance configs onto restarted Worker process!
					w.replayConfigsLocked(w.client)
				}
				w.mu.Unlock()
			}
			w.startMu.Unlock()

			if backoff < 5*time.Second {
				backoff *= 2
			}
		}
	}
}

func (w *ManagedWorker) replayConfigsLocked(cl *IPCClient) {
	if cl == nil {
		return
	}
	for _, cg := range w.configs {
		cctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		if err := cl.ConfigureInstance(cctx, cg.id, cg.gen, cg.cfg); err != nil {
			w.lastErr = fmt.Sprintf("replay instance %s: %v", cg.id, err)
		}
		cancel()
	}
}

func (w *ManagedWorker) stopGraceful() {
	w.stopping.Store(true)
	select {
	case <-w.stopCh:
	default:
		close(w.stopCh)
	}
	w.forceStop()
}

func (w *ManagedWorker) forceStop() {
	w.mu.Lock()
	cl := w.client
	cmd := w.cmd
	ln := w.ln
	w.client = nil
	w.healthy = false
	w.state = "stopped"
	w.mu.Unlock()

	if cl != nil {
		sctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		_ = cl.Shutdown(sctx)
		cancel()
		_ = cl.Close()
	}
	if ln != nil {
		_ = ln.Close()
	}
	if cmd != nil && cmd.Process != nil {
		done := make(chan struct{})
		go func() {
			_, _ = cmd.Process.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(1 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
	}
	_ = os.Remove(w.sockPath)
	_ = os.RemoveAll(w.workDir)
}

func (w *ManagedWorker) status() WorkerStatus {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return WorkerStatus{
		Key:              w.spec.Key(),
		ComponentID:      w.spec.ComponentID,
		Version:          w.spec.Version,
		Digest:           w.spec.Digest,
		ProtocolVersion:  w.protocolVersion,
		Generation:       w.generation,
		PID:              w.pid,
		State:            w.state,
		Healthy:          w.healthy,
		LegacyProjection: w.legacyProjection,
		ActiveInstances:  len(w.configs),
		Restarts:        w.restarts,
		SocketPath:      w.sockPath,
		SandboxMode:     string(w.sandbox.Mode),
		LastError:       w.lastErr,
		StartedAt:       w.startedAt,
	}
}

func verifyBinaryDigest(binPath, expectedDigest string) error {
	if expectedDigest == "" {
		return fmt.Errorf("missing expected sha256 digest for %s", binPath)
	}
	actual, err := FileSHA256(binPath)
	if err != nil {
		return fmt.Errorf("hash binary %s: %w", binPath, err)
	}
	if !strings.EqualFold(actual, expectedDigest) {
		return fmt.Errorf("binary integrity mismatch for %s: expected=%s actual=%s", binPath, expectedDigest, actual)
	}
	return nil
}

func verifyHandshakeAgainstSpec(hs sdk.HandshakeResp, spec WorkerSpec) (map[core.HookID]sdk.FieldMask, bool, error) {
	if hs.ProtocolVersion != sdk.SDKProtocolVersion && hs.ProtocolVersion != sdk.SDKProtocolV2 {
		return nil, false, fmt.Errorf("worker protocol %q unsupported by master", hs.ProtocolVersion)
	}
	if spec.PreferredProtocol == sdk.SDKProtocolVersion && hs.ProtocolVersion != sdk.SDKProtocolVersion {
		return nil, false, fmt.Errorf("worker negotiated %q despite manifest sdk_protocol=1", hs.ProtocolVersion)
	}
	if spec.ComponentID != "" && hs.ComponentID != spec.ComponentID {
		return nil, false, fmt.Errorf("handshake component_id %q != manifest %q", hs.ComponentID, spec.ComponentID)
	}
	if spec.Version != "" && hs.Version != spec.Version {
		return nil, false, fmt.Errorf("handshake version %q != manifest %q", hs.Version, spec.Version)
	}
	if len(spec.DeclaredHooks) > 0 {
		declared := make(map[core.HookID]bool, len(spec.DeclaredHooks))
		for _, h := range spec.DeclaredHooks {
			declared[h] = true
		}
		actual := make(map[core.HookID]bool, len(hs.Hooks))
		for _, h := range hs.Hooks {
			actual[core.HookID(h)] = true
			if !declared[core.HookID(h)] {
				return nil, false, fmt.Errorf("worker registered undeclared hook %q", h)
			}
		}
		for h := range declared {
			if !actual[h] {
				return nil, false, fmt.Errorf("worker missing manifest-declared hook %q", h)
			}
		}
	}
	if len(hs.Services) > 0 {
		allowed := make(map[string]bool, len(spec.DeclaredServices))
		for _, s := range spec.DeclaredServices {
			allowed[s] = true
		}
		for _, s := range hs.Services {
			if !allowed[s] {
				return nil, false, fmt.Errorf("worker requested undeclared service %q", s)
			}
		}
	}
	if len(hs.RequiredCapabilities) > 0 {
		allowedCaps := buildAllowedCapabilities(spec)
		for _, rc := range hs.RequiredCapabilities {
			base := strings.Split(rc, "@")[0]
			if !core.SupportedHostCapabilities[rc] && !core.SupportedHostCapabilities[base] {
				return nil, false, fmt.Errorf("worker requires unsupported host capability %q", rc)
			}
			if !allowedCaps[rc] && !allowedCaps[base] {
				return nil, false, fmt.Errorf("worker required capability %q not approved in manifest", rc)
			}
		}
	}

	// Compile Handler-level field projections: Declared ∩ ManifestAllowed ∩ HookLegalFields.
	masks := make(map[core.HookID]sdk.FieldMask, len(hs.Hooks))
	specByHook := make(map[core.HookID]sdk.HandlerFieldDecl, len(hs.HandlerSpecs))
	for _, decl := range hs.HandlerSpecs {
		specByHook[core.HookID(decl.Hook)] = decl
	}
	usedLegacy := false
	for _, h := range hs.Hooks {
		ch := core.HookID(h)
		decl, hasDecl := specByHook[ch]
		if !hasDecl {
			decl = sdk.HandlerFieldDecl{Hook: h, Legacy: true}
		}
		if decl.Legacy {
			usedLegacy = true
		}
		var allowedByManifest []sdk.FieldID
		if spec.AllowedFields != nil {
			af, ok := spec.AllowedFields[ch]
			if ok {
				allowedByManifest = af
			} else {
				allowedByManifest = []sdk.FieldID{}
			}
		}
		mask, err := sdk.CompileEffectiveFieldMask(decl, allowedByManifest)
		if err != nil {
			return nil, false, err
		}
		masks[ch] = mask
	}
	return masks, usedLegacy, nil
}

func readFileLimited(path string, maxBytes int64) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if info.Size() > maxBytes {
		return nil, fmt.Errorf("file %s size %d exceeds max %d", path, info.Size(), maxBytes)
	}
	return os.ReadFile(path)
}

type cappedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
	max int
}

func (c *cappedBuffer) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.buf.Len() < c.max {
		rem := c.max - c.buf.Len()
		if len(p) > rem {
			_, _ = c.buf.Write(p[:rem])
		} else {
			_, _ = c.buf.Write(p)
		}
	}
	return len(p), nil
}

func (c *cappedBuffer) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

func buildAllowedCapabilities(spec WorkerSpec) map[string]bool {
	out := map[string]bool{
		"telemetry_batch@1": true,
		"telemetry_batch":   true,
	}
	for _, s := range spec.DeclaredServices {
		out[s] = true
		out[s+"@1"] = true
	}
	for _, c := range spec.Capabilities {
		out[c.Key()] = true
		out[c.Name] = true
	}
	return out
}

func buildWorkerMeta(spec WorkerSpec, gen uint64) WorkerMeta {
	svMap := make(map[string]core.StateViewSpec, len(spec.StateViews))
	for _, sv := range spec.StateViews {
		svMap[sv.Name] = sv
	}
	return WorkerMeta{
		ComponentID:       spec.ComponentID,
		Version:           spec.Version,
		PackageDigest:     spec.PackageDigest,
		Generation:        gen,
		AllowedCaps:       buildAllowedCapabilities(spec),
		Descriptor:        spec.Descriptor,
		AllowedStateViews: svMap,
	}
}

func emitLifecycleLog(deps ServiceDeps, spec WorkerSpec, gen uint64, level, msg string) {
	if deps.Telemetry == nil || spec.ComponentID == "" {
		return
	}
	repID := deps.ReplicaID
	if repID == "" {
		repID = "local"
	}
	deps.Telemetry.Enqueue(telemetry.TelemetryBatch{
		BatchID:          fmt.Sprintf("lc-%s-%d-%d", spec.ComponentID, gen, time.Now().UnixNano()),
		ComponentID:      spec.ComponentID,
		ComponentVersion: spec.Version,
		PackageDigest:    spec.PackageDigest,
		WorkerGeneration: gen,
		ReplicaID:        repID,
		Logs: []telemetry.ComponentLogRecord{{
			ID:               fmt.Sprintf("lc-%d", time.Now().UnixNano()),
			Source:           "worker_lifecycle",
			ComponentID:      spec.ComponentID,
			ComponentVersion: spec.Version,
			PackageDigest:    spec.PackageDigest,
			WorkerGeneration: gen,
			ReplicaID:        repID,
			TenantScope:      "", // strictly platform_admin scoped (D79)
			Level:            level,
			Message:          msg,
			Timestamp:        time.Now().UTC(),
		}},
	}, spec.Descriptor)
}

type stdioTelemetryWriter struct {
	mu      sync.Mutex
	bootErr *cappedBuffer
	deps    ServiceDeps
	spec    WorkerSpec
	gen     uint64
	level   string
	winAt   time.Time
	winCnt  int
}

func (w *stdioTelemetryWriter) Write(p []byte) (int, error) {
	if w.bootErr != nil {
		_, _ = w.bootErr.Write(p)
	}
	if w.deps.Telemetry == nil || w.spec.ComponentID == "" {
		return len(p), nil
	}
	lvl := w.level
	if lvl == "" {
		lvl = "warn"
	}
	repID := w.deps.ReplicaID
	if repID == "" {
		repID = "local"
	}
	lines := strings.Split(strings.TrimSpace(string(p)), "\n")
	var logs []telemetry.ComponentLogRecord
	w.mu.Lock()
	now := time.Now().UTC()
	if w.winAt.IsZero() || now.Sub(w.winAt) >= time.Second {
		w.winAt = now
		w.winCnt = 0
	}
	for _, ln := range lines {
		ln = strings.TrimSpace(ln)
		if ln == "" {
			continue
		}
		if w.winCnt >= 20 { // rate-limit worker stdio log flooding
			break
		}
		w.winCnt++
		logs = append(logs, telemetry.ComponentLogRecord{
			ID:               fmt.Sprintf("io-%d-%d", now.UnixNano(), w.winCnt),
			Source:           "worker_stdio",
			ComponentID:      w.spec.ComponentID,
			ComponentVersion: w.spec.Version,
			PackageDigest:    w.spec.PackageDigest,
			WorkerGeneration: w.gen,
			ReplicaID:        repID,
			TenantScope:      "", // strictly platform_admin only
			Level:            lvl,
			Message:          ln,
			Timestamp:        now,
		})
	}
	w.mu.Unlock()
	if len(logs) > 0 {
		w.deps.Telemetry.Enqueue(telemetry.TelemetryBatch{
			BatchID:          fmt.Sprintf("io-%s-%d-%d", w.spec.ComponentID, w.gen, time.Now().UnixNano()),
			ComponentID:      w.spec.ComponentID,
			ComponentVersion: w.spec.Version,
			PackageDigest:    w.spec.PackageDigest,
			WorkerGeneration: w.gen,
			ReplicaID:        repID,
			Logs:             logs,
		}, w.spec.Descriptor)
	}
	return len(p), nil
}
