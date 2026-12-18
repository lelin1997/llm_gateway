package bundle

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/telemetry"
	"github.com/lelin1997/llm_gateway/internal/worker"
	sdk "github.com/lelin1997/llm_gateway/pkg/componentsdk"
)

const (
	MaxZipUploadBytes       int64 = 32 << 20
	MaxUncompressedTotal    int64 = 64 << 20
	MaxUncompressedFileSize int64 = 32 << 20
	MaxZipFiles             int   = 64
)

type PackageStatus string

const (
	StatusUploaded  PackageStatus = "uploaded"
	StatusApproved  PackageStatus = "approved"
	StatusInstalled PackageStatus = "installed"
)

// PackageRecord represents an immutable component ZIP package tracked across Upload -> Approve -> Install -> Uninstall.
type PackageRecord struct {
	ID               string            `json:"id"`
	Version          string            `json:"version"`
	PackageDigest     string            `json:"package_digest"`
	EntrypointDigest  string            `json:"entrypoint_digest,omitempty"`
	PlatformDigests   map[string]string `json:"platform_digests,omitempty"`
	SignatureVerified bool              `json:"signature_verified,omitempty"`
	Status            PackageStatus     `json:"status"`
	Manifest         Manifest          `json:"manifest"`
	JSONSchema       map[string]any    `json:"json_schema"`
	ZipPath          string            `json:"zip_path"`
	InstallDir       string            `json:"install_dir,omitempty"`
	EntrypointPath   string            `json:"entrypoint_path,omitempty"`
	UploadedAt       time.Time         `json:"uploaded_at"`
	UploadedBy       string            `json:"uploaded_by"`
	ApprovedAt       *time.Time        `json:"approved_at,omitempty"`
	ApprovedBy       string            `json:"approved_by,omitempty"`
	InstalledAt      *time.Time        `json:"installed_at,omitempty"`
	InstalledBy      string            `json:"installed_by,omitempty"`
	LastError        string            `json:"last_error,omitempty"`
	// BundledDefaultConfig comes from optional default_config inside the immutable ZIP.
	BundledDefaultConfig map[string]any `json:"bundled_default_config,omitempty"`
	// DefaultConfig is the active cluster-synced mounting template validated against JSONSchema.
	// It never contains plaintext secrets (only x-secret-ref names).
	DefaultConfig map[string]any `json:"default_config,omitempty"`
}

func PackageKey(id, version string) string {
	return id + "@" + version
}

// ArtifactSyncHook is called when a package changes state (used to sync artifacts to PostgreSQL in multi-replica mode).
type ArtifactSyncHook func(ctx context.Context, rec PackageRecord, rawZip []byte) error

type Store struct {
	baseDir        string
	reg            *kernel.Registry
	sup            *worker.Supervisor
	tel            telemetry.Store
	syncHook       ArtifactSyncHook
	trustedPubKeys []ed25519.PublicKey

	mu       sync.Mutex
	packages map[string]PackageRecord // keyed by id + "@" + version
}

// SetTrustedPublicKeys configures Ed25519 public keys required to sign uploaded component ZIPs.
// Passing nil/empty disables mandatory signature enforcement (dev/unsigned mode).
func (s *Store) SetTrustedPublicKeys(keys []ed25519.PublicKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(keys) == 0 {
		s.trustedPubKeys = nil
		return
	}
	cp := make([]ed25519.PublicKey, 0, len(keys))
	for _, k := range keys {
		if len(k) == ed25519.PublicKeySize {
			kcp := append(ed25519.PublicKey(nil), k...)
			cp = append(cp, kcp)
		}
	}
	s.trustedPubKeys = cp
}

// SignatureRequired reports whether uploaded packages must carry a valid Ed25519 signature.
func (s *Store) SignatureRequired() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.trustedPubKeys) > 0
}

func NewStore(baseDir string, reg *kernel.Registry, sup *worker.Supervisor) (*Store, error) {
	if baseDir == "" {
		baseDir = filepath.Join("var", "bundles")
	}
	if abs, err := filepath.Abs(baseDir); err == nil {
		baseDir = abs
	}
	if err := os.MkdirAll(baseDir, 0o700); err != nil {
		return nil, fmt.Errorf("create bundles dir: %w", err)
	}
	_ = os.Chmod(baseDir, 0o700)
	s := &Store{
		baseDir:  baseDir,
		reg:      reg,
		sup:      sup,
		packages: make(map[string]PackageRecord),
	}
	_ = s.loadIndex()
	return s, nil
}

func (s *Store) SetArtifactSyncHook(fn ArtifactSyncHook) {
	s.mu.Lock()
	s.syncHook = fn
	s.mu.Unlock()
}

func (s *Store) SetTelemetryStore(st telemetry.Store) {
	s.mu.Lock()
	s.tel = st
	s.mu.Unlock()
}

func (s *Store) indexPath() string {
	return filepath.Join(s.baseDir, "index.json")
}

func (s *Store) loadIndex() error {
	b, err := os.ReadFile(s.indexPath())
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var list []PackageRecord
	if err := json.Unmarshal(b, &list); err != nil {
		return err
	}
	for _, r := range list {
		s.packages[PackageKey(r.ID, r.Version)] = r
	}
	return nil
}

func (s *Store) saveIndexLocked() error {
	list := make([]PackageRecord, 0, len(s.packages))
	for _, r := range s.packages {
		list = append(list, r)
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].ID == list[j].ID {
			return list[i].Version < list[j].Version
		}
		return list[i].ID < list[j].ID
	})
	b, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.indexPath() + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.indexPath())
}

// RestoreOnStartup re-verifies and re-registers previously installed component packages into Registry.
func (s *Store) RestoreOnStartup(ctx context.Context) error {
	s.mu.Lock()
	var installed []PackageRecord
	for _, r := range s.packages {
		if r.Status == StatusInstalled {
			installed = append(installed, r)
		}
	}
	s.mu.Unlock()

	for _, r := range installed {
		if _, err := s.Install(ctx, r.ID, r.Version, "startup-restore"); err != nil {
			return fmt.Errorf("restore package %s@%s: %w", r.ID, r.Version, err)
		}
	}
	return nil
}

func (s *Store) List() []PackageRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]PackageRecord, 0, len(s.packages))
	for _, r := range s.packages {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ID == out[j].ID {
			return out[i].Version < out[j].Version
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// SetDefaultConfig validates cfg against the package JSON Schema and stores it as the mounting template.
// A nil/empty cfg clears the template.
func (s *Store) SetDefaultConfig(id, version string, cfg map[string]any) (PackageRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := PackageKey(id, version)
	rec, ok := s.packages[key]
	if !ok {
		return PackageRecord{}, fmt.Errorf("package %s not found", key)
	}
	if len(cfg) == 0 {
		rec.DefaultConfig = nil
	} else {
		if _, err := core.ValidateAndApplyJSONSchema(rec.JSONSchema, cfg); err != nil {
			return PackageRecord{}, fmt.Errorf("default config invalid: %w", err)
		}
		rec.DefaultConfig = cloneConfigMap(cfg)
	}
	s.packages[key] = rec
	if err := s.saveIndexLocked(); err != nil {
		return PackageRecord{}, err
	}
	hook := s.syncHook
	zipPath := rec.ZipPath
	if hook != nil && zipPath != "" {
		if raw, err := os.ReadFile(zipPath); err == nil {
			_ = hook(context.Background(), rec, raw)
		}
	}
	return rec, nil
}

func (s *Store) Get(id, version string) (PackageRecord, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.packages[PackageKey(id, version)]
	return r, ok
}

func (s *Store) ReadZipBytes(id, version string) ([]byte, error) {
	r, ok := s.Get(id, version)
	if !ok {
		return nil, fmt.Errorf("package %s@%s not found", id, version)
	}
	return os.ReadFile(r.ZipPath)
}

func (s *Store) UploadZIP(rawZip []byte, actor string) (PackageRecord, error) {
	return s.UploadZIPWithOptions(rawZip, actor, false)
}

// UploadZIPWithOptions validates the untrusted ZIP archive (traversal, symlink, zip-bomb, duplicates,
// checksums.sha256, manifest, platform/protocol, JSON Schema, bundled default_config) WITHOUT executing
// anything inside it. Set crossVerify=true in offline packaging verification when validating foreign arch ZIPs.
func (s *Store) UploadZIPWithOptions(rawZip []byte, actor string, crossVerify bool) (PackageRecord, error) {
	if int64(len(rawZip)) == 0 {
		return PackageRecord{}, fmt.Errorf("empty zip payload")
	}
	if int64(len(rawZip)) > MaxZipUploadBytes {
		return PackageRecord{}, fmt.Errorf("zip size %d exceeds limit %d", len(rawZip), MaxZipUploadBytes)
	}
	pkgSum := sha256.Sum256(rawZip)
	pkgDigest := hex.EncodeToString(pkgSum[:])

	zr, err := zip.NewReader(bytes.NewReader(rawZip), int64(len(rawZip)))
	if err != nil {
		return PackageRecord{}, fmt.Errorf("invalid zip archive: %w", err)
	}
	if len(zr.File) > MaxZipFiles {
		return PackageRecord{}, fmt.Errorf("zip file count %d exceeds limit %d", len(zr.File), MaxZipFiles)
	}

	seen := make(map[string]bool, len(zr.File))
	files := make(map[string][]byte)
	var totalUncompressed int64

	for _, zf := range zr.File {
		if err := validateZipEntryMeta(zf); err != nil {
			return PackageRecord{}, err
		}
		clean := path.Clean(zf.Name)
		if seen[clean] {
			return PackageRecord{}, fmt.Errorf("duplicate zip entry %q", clean)
		}
		seen[clean] = true
		if zf.FileInfo().IsDir() {
			continue
		}
		if int64(zf.UncompressedSize64) > MaxUncompressedFileSize {
			return PackageRecord{}, fmt.Errorf("zip entry %q declared uncompressed size exceeds %d", clean, MaxUncompressedFileSize)
		}
		rc, err := zf.Open()
		if err != nil {
			return PackageRecord{}, fmt.Errorf("open zip entry %q: %w", clean, err)
		}
		maxRead := MaxUncompressedTotal - totalUncompressed + 1
		if maxRead > MaxUncompressedFileSize+1 {
			maxRead = MaxUncompressedFileSize + 1
		}
		data, rerr := io.ReadAll(io.LimitReader(rc, maxRead))
		_ = rc.Close()
		if rerr != nil {
			return PackageRecord{}, fmt.Errorf("read zip entry %q: %w", clean, rerr)
		}
		if int64(len(data)) > MaxUncompressedFileSize {
			return PackageRecord{}, fmt.Errorf("zip bomb guard: entry %q exceeded max single file size %d", clean, MaxUncompressedFileSize)
		}
		totalUncompressed += int64(len(data))
		if totalUncompressed > MaxUncompressedTotal {
			return PackageRecord{}, fmt.Errorf("zip bomb guard: total uncompressed size exceeded %d", MaxUncompressedTotal)
		}
		files[clean] = data
	}

	manifestBytes, ok := files["manifest.yaml"]
	if !ok {
		manifestBytes, ok = files["manifest.yml"]
	}
	if !ok {
		return PackageRecord{}, fmt.Errorf("missing manifest.yaml in zip archive")
	}

	var manifest Manifest
	if err := yaml.Unmarshal(manifestBytes, &manifest); err != nil {
		return PackageRecord{}, fmt.Errorf("parse manifest.yaml: %w", err)
	}
	if crossVerify {
		if err := manifest.ValidateSyntax(); err != nil {
			return PackageRecord{}, err
		}
	} else {
		if err := manifest.Validate(); err != nil {
			return PackageRecord{}, err
		}
	}

	schemaBytes, ok := files[manifest.SchemaFile]
	if !ok {
		return PackageRecord{}, fmt.Errorf("declared schema file %q not found in zip", manifest.SchemaFile)
	}
	var jsonSchema map[string]any
	if err := json.Unmarshal(schemaBytes, &jsonSchema); err != nil {
		return PackageRecord{}, fmt.Errorf("parse %s: %w", manifest.SchemaFile, err)
	}
	if err := core.ValidateJSONSchemaDefinition(jsonSchema); err != nil {
		return PackageRecord{}, fmt.Errorf("invalid component schema: %w", err)
	}

	// Verify optional bundled default_config file inside ZIP against component JSON Schema.
	var bundledDefault map[string]any
	if manifest.DefaultConfigFile != "" {
		defRaw, ok := files[manifest.DefaultConfigFile]
		if !ok {
			return PackageRecord{}, fmt.Errorf("declared default_config file %q not found in zip", manifest.DefaultConfigFile)
		}
		var rawMap map[string]any
		if err := yaml.Unmarshal(defRaw, &rawMap); err != nil {
			return PackageRecord{}, fmt.Errorf("parse %s: %w", manifest.DefaultConfigFile, err)
		}
		normalizedDef, err := core.ValidateAndApplyJSONSchema(jsonSchema, rawMap)
		if err != nil {
			return PackageRecord{}, fmt.Errorf("bundled default_config invalid: %w", err)
		}
		bundledDefault = normalizedDef
	}

	// Validate optional manifest allowed_fields against SDK Hook legal matrices.
	if _, err := parseManifestAllowedFields(manifest.AllowedFields); err != nil {
		return PackageRecord{}, err
	}

	// Validate optional v1.4/v1.5 capabilities, observability metrics, state_views, and dashboard descriptor.
	if err := core.ValidateComponentDescriptors(manifest.Capabilities, manifest.Observability, manifest.StateViews, manifest.Dashboard, jsonSchema); err != nil {
		return PackageRecord{}, fmt.Errorf("invalid component observability/dashboard descriptor: %w", err)
	}

	s.mu.Lock()
	pubKeys := make([]ed25519.PublicKey, len(s.trustedPubKeys))
	copy(pubKeys, s.trustedPubKeys)
	s.mu.Unlock()

	// Verify optional checksums.sha256 entries against ZIP contents, and enforce Ed25519 signature if configured.
	csRaw, hasCS := files[ChecksumsFilename]
	var covered map[string]bool
	if hasCS {
		var cerr error
		covered, cerr = verifyChecksumsManifest(csRaw, files)
		if cerr != nil {
			return PackageRecord{}, cerr
		}
	}
	signatureVerified := false
	if len(pubKeys) > 0 {
		if !hasCS {
			return PackageRecord{}, fmt.Errorf("signed package required: missing %s", ChecksumsFilename)
		}
		sigRaw, hasSig := files[ChecksumsSigFilename]
		if !hasSig {
			return PackageRecord{}, fmt.Errorf("signed package required: missing %s", ChecksumsSigFilename)
		}
		if err := VerifyChecksumsSignature(pubKeys, csRaw, sigRaw); err != nil {
			return PackageRecord{}, err
		}
		for relPath := range files {
			if relPath == ChecksumsFilename || relPath == ChecksumsSigFilename {
				continue
			}
			if !covered[relPath] {
				return PackageRecord{}, fmt.Errorf("signed package contains uncovered file %q not listed in %s", relPath, ChecksumsFilename)
			}
		}
		signatureVerified = true
	}

	// Verify every declared platform entrypoint binary is present, non-empty, and record SHA-256 digests.
	plats, err := manifest.NormalizedPlatforms()
	if err != nil {
		return PackageRecord{}, err
	}
	platDigests := make(map[string]string, len(plats))
	for _, pe := range plats {
		epBytes, ok := files[pe.Entrypoint]
		if !ok || len(epBytes) == 0 {
			return PackageRecord{}, fmt.Errorf("declared entrypoint binary %q (%s) missing or empty in zip", pe.Entrypoint, pe.Key())
		}
		epSum := sha256.Sum256(epBytes)
		platDigests[pe.Key()] = hex.EncodeToString(epSum[:])
	}
	epDigest := platDigests[runtime.GOOS+"/"+runtime.GOARCH]
	if epDigest == "" && len(plats) > 0 {
		epDigest = platDigests[plats[0].Key()]
	}

	// Protect built-in components from being shadowed/replaced by uploaded ZIP packages.
	if s.reg != nil {
		if existing, ok := s.reg.Descriptor(manifest.ID); ok && existing.Source == "builtin" {
			return PackageRecord{}, fmt.Errorf("cannot override builtin component %q", manifest.ID)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	key := PackageKey(manifest.ID, manifest.Version)
	if existing, exists := s.packages[key]; exists {
		if existing.PackageDigest != pkgDigest {
			return PackageRecord{}, fmt.Errorf("immutable version conflict: %s already exists with digest %s (uploaded %s)", key, existing.PackageDigest, pkgDigest)
		}
		return existing, nil
	}

	zipDest := filepath.Join(s.baseDir, "zips", fmt.Sprintf("%s-%s-%s.zip", manifest.ID, manifest.Version, pkgDigest[:12]))
	if err := os.MkdirAll(filepath.Dir(zipDest), 0o700); err != nil {
		return PackageRecord{}, err
	}
	if err := os.WriteFile(zipDest, rawZip, 0o400); err != nil {
		return PackageRecord{}, err
	}

	rec := PackageRecord{
		ID:                   manifest.ID,
		Version:              manifest.Version,
		PackageDigest:        pkgDigest,
		EntrypointDigest:     epDigest,
		PlatformDigests:      platDigests,
		SignatureVerified:    signatureVerified,
		Status:               StatusUploaded,
		Manifest:             manifest,
		JSONSchema:           jsonSchema,
		ZipPath:              zipDest,
		UploadedAt:           time.Now().UTC(),
		UploadedBy:           actor,
		BundledDefaultConfig: bundledDefault,
		DefaultConfig:        cloneConfigMap(bundledDefault),
	}
	s.packages[key] = rec
	if err := s.saveIndexLocked(); err != nil {
		return PackageRecord{}, err
	}
	hook := s.syncHook
	if hook != nil {
		_ = hook(context.Background(), rec, rawZip)
	}
	return rec, nil
}

// Approve transitions an uploaded trusted package to approved status (platform_admin only).
func (s *Store) Approve(id, version, actor string) (PackageRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := PackageKey(id, version)
	rec, ok := s.packages[key]
	if !ok {
		return PackageRecord{}, fmt.Errorf("package %s not found", key)
	}
	if rec.Status == StatusApproved || rec.Status == StatusInstalled {
		return rec, nil
	}
	now := time.Now().UTC()
	rec.Status = StatusApproved
	rec.ApprovedAt = &now
	rec.ApprovedBy = actor
	rec.LastError = ""
	s.packages[key] = rec
	if err := s.saveIndexLocked(); err != nil {
		return PackageRecord{}, err
	}
	hook := s.syncHook
	if hook != nil {
		raw, _ := os.ReadFile(rec.ZipPath)
		_ = hook(context.Background(), rec, raw)
	}
	return rec, nil
}

// Install extracts approved ZIP artifacts safely, verifies SHA-256 digests, probes the real Worker binary
// via UDS handshake to verify hooks/services match manifest, and registers the versioned factory in Registry.
func (s *Store) Install(ctx context.Context, id, version, actor string) (PackageRecord, error) {
	s.mu.Lock()
	key := PackageKey(id, version)
	rec, ok := s.packages[key]
	if !ok {
		s.mu.Unlock()
		return PackageRecord{}, fmt.Errorf("package %s not found", key)
	}
	if rec.Status == StatusUploaded {
		s.mu.Unlock()
		return PackageRecord{}, fmt.Errorf("package %s must be approved by platform_admin before install", key)
	}
	s.mu.Unlock()

	rawZip, err := os.ReadFile(rec.ZipPath)
	if err != nil {
		return PackageRecord{}, fmt.Errorf("read stored zip %s: %w", rec.ZipPath, err)
	}
	sum := sha256.Sum256(rawZip)
	if hex.EncodeToString(sum[:]) != rec.PackageDigest {
		return PackageRecord{}, fmt.Errorf("stored zip integrity mismatch for %s", key)
	}

	hostEP, err := rec.Manifest.ResolveEntrypoint(runtime.GOOS, runtime.GOARCH)
	if err != nil {
		return PackageRecord{}, err
	}
	allEPs, err := rec.Manifest.AllEntrypoints()
	if err != nil {
		return PackageRecord{}, err
	}
	epSet := make(map[string]bool, len(allEPs))
	for _, ep := range allEPs {
		epSet[ep] = true
	}

	installDir := filepath.Join(s.baseDir, "installed", rec.ID, rec.Version+"-"+rec.PackageDigest[:12])
	if err := extractVerifiedZip(rawZip, installDir, epSet); err != nil {
		return PackageRecord{}, err
	}
	entrypointPath := filepath.Join(installDir, filepath.FromSlash(hostEP))
	wantEPDigest := rec.PlatformDigests[runtime.GOOS+"/"+runtime.GOARCH]
	if wantEPDigest == "" {
		wantEPDigest = rec.EntrypointDigest
	}
	actualEPDigest, err := worker.FileSHA256(entrypointPath)
	if err != nil || actualEPDigest != wantEPDigest {
		return PackageRecord{}, fmt.Errorf("extracted entrypoint digest mismatch for %s (%s/%s): got=%s want=%s err=%v", key, runtime.GOOS, runtime.GOARCH, actualEPDigest, wantEPDigest, err)
	}
	rec.EntrypointDigest = actualEPDigest

	hooks, err := rec.Manifest.NormalizedHooks()
	if err != nil {
		return PackageRecord{}, err
	}

	allowedFields, err := parseManifestAllowedFields(rec.Manifest.AllowedFields)
	if err != nil {
		return PackageRecord{}, err
	}

	descSnap := &telemetry.PackageDescriptorSnapshot{
		ComponentID:   rec.ID,
		Version:       rec.Version,
		PackageDigest: rec.PackageDigest,
		Schema:        rec.JSONSchema,
		Capabilities:  append([]core.CapabilityDecl(nil), rec.Manifest.Capabilities...),
		Observability: rec.Manifest.Observability,
		StateViews:    append([]core.StateViewSpec(nil), rec.Manifest.StateViews...),
		Dashboard:     rec.Manifest.Dashboard,
	}
	s.mu.Lock()
	telStore := s.tel
	s.mu.Unlock()
	if telStore != nil {
		if err := telStore.SaveDescriptor(ctx, *descSnap); err != nil {
			return PackageRecord{}, fmt.Errorf("persist package descriptor %s: %w", key, err)
		}
	}

	wSpec := worker.WorkerSpec{
		ComponentID:       rec.ID,
		Version:           rec.Version,
		Digest:            rec.EntrypointDigest,
		PackageDigest:     rec.PackageDigest,
		BinaryPath:        entrypointPath,
		PreferredProtocol: rec.Manifest.SDKProtocol,
		DeclaredHooks:     hooks,
		DeclaredServices:  append([]string(nil), rec.Manifest.Services...),
		Capabilities:      append([]core.CapabilityDecl(nil), rec.Manifest.Capabilities...),
		StateViews:        append([]core.StateViewSpec(nil), rec.Manifest.StateViews...),
		Descriptor:        descSnap,
		RequiresBefore:    append([]string(nil), rec.Manifest.RequiresBefore...),
		AllowedFields:     allowedFields,
		Schema:            rec.JSONSchema,
	}

	if s.sup != nil {
		if _, err := s.sup.ProbeBinary(ctx, wSpec); err != nil {
			s.mu.Lock()
			cur := s.packages[key]
			cur.LastError = err.Error()
			s.packages[key] = cur
			_ = s.saveIndexLocked()
			s.mu.Unlock()
			return PackageRecord{}, fmt.Errorf("worker handshake probe failed for %s: %w", key, err)
		}
	}

	desc := core.ComponentDescriptor{
		Type:           rec.ID,
		Version:        rec.Version,
		Description:    rec.Manifest.Description,
		Schema:         core.ConfigSchema{AllowUnknown: true},
		JSONSchema:     rec.JSONSchema,
		MountedHooks:   hooks,
		RequiresBefore: append([]string(nil), rec.Manifest.RequiresBefore...),
		Services:       append([]string(nil), rec.Manifest.Services...),
		Source:         "worker_zip",
		Digest:         rec.EntrypointDigest,
	}

	if s.reg != nil {
		if err := s.reg.RegisterVersioned(rec.ID, rec.Version, func(instID string, cfg map[string]any, _ kernel.ComponentDeps) (kernel.Component, error) {
			return worker.NewWorkerComponent(instID, wSpec, cfg, desc, s.sup), nil
		}, desc); err != nil {
			return PackageRecord{}, err
		}
	}

	s.mu.Lock()
	now := time.Now().UTC()
	rec.Status = StatusInstalled
	rec.InstallDir = installDir
	rec.EntrypointPath = entrypointPath
	rec.InstalledAt = &now
	rec.InstalledBy = actor
	rec.LastError = ""
	s.packages[key] = rec
	_ = s.saveIndexLocked()
	hook := s.syncHook
	s.mu.Unlock()

	if hook != nil {
		_ = hook(context.Background(), rec, rawZip)
	}
	return rec, nil
}

// Uninstall removes an unreferenced component package after checking active/candidate/draining/rollback snapshots.
func (s *Store) Uninstall(id, version string, inUseFn func(compType, version, digest string) bool) error {
	s.mu.Lock()
	key := PackageKey(id, version)
	rec, ok := s.packages[key]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("package %s not found", key)
	}
	s.mu.Unlock()

	if inUseFn != nil && inUseFn(id, version, rec.EntrypointDigest) {
		return fmt.Errorf("cannot uninstall %s: still referenced by active, draining, candidate, or rollback snapshot", key)
	}

	if s.reg != nil {
		s.reg.UnregisterVersion(id, version)
	}

	s.mu.Lock()
	delete(s.packages, key)
	_ = s.saveIndexLocked()
	s.mu.Unlock()

	if rec.InstallDir != "" {
		// Extracted dir may contain read-only files (0400/0500); make writable first before cleanup.
		_ = makeTreeWritable(rec.InstallDir)
		_ = os.RemoveAll(rec.InstallDir)
	}
	if rec.ZipPath != "" {
		_ = os.Chmod(rec.ZipPath, 0o600)
		_ = os.Remove(rec.ZipPath)
	}
	return nil
}

func validateZipEntryMeta(zf *zip.File) error {
	rawName := zf.Name
	if rawName == "" || strings.HasPrefix(rawName, "/") || strings.Contains(rawName, "\\") {
		return fmt.Errorf("rejected unsafe zip entry path %q", rawName)
	}
	if strings.Contains(rawName, "..") {
		return fmt.Errorf("rejected path traversal in zip entry %q", rawName)
	}
	parts := strings.Split(strings.TrimSuffix(rawName, "/"), "/")
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("rejected non-canonical path segment in zip entry %q", rawName)
		}
	}
	mode := zf.Mode()
	if mode&os.ModeSymlink != 0 {
		return fmt.Errorf("rejected symlink zip entry %q", rawName)
	}
	if !zf.FileInfo().IsDir() && !mode.IsRegular() {
		return fmt.Errorf("rejected non-regular file zip entry %q (mode %v)", rawName, mode)
	}
	return nil
}

func extractVerifiedZip(rawZip []byte, destDir string, entrypoints map[string]bool) error {
	_ = makeTreeWritable(destDir)
	_ = os.RemoveAll(destDir)
	if err := os.MkdirAll(destDir, 0o700); err != nil {
		return err
	}
	zr, err := zip.NewReader(bytes.NewReader(rawZip), int64(len(rawZip)))
	if err != nil {
		return err
	}
	for _, zf := range zr.File {
		if err := validateZipEntryMeta(zf); err != nil {
			return err
		}
		clean := path.Clean(zf.Name)
		target := filepath.Join(destDir, filepath.FromSlash(clean))
		if !strings.HasPrefix(target, destDir+string(os.PathSeparator)) {
			return fmt.Errorf("escaped extraction path %q", clean)
		}
		if zf.FileInfo().IsDir() {
			if err := os.MkdirAll(target, 0o700); err != nil {
				return err
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
			return err
		}
		rc, err := zf.Open()
		if err != nil {
			return err
		}
		data, rerr := io.ReadAll(io.LimitReader(rc, MaxUncompressedFileSize+1))
		_ = rc.Close()
		if rerr != nil {
			return rerr
		}
		perm := os.FileMode(0o400)
		if entrypoints[clean] {
			perm = 0o500
		}
		if err := os.WriteFile(target, data, perm); err != nil {
			return err
		}
	}
	return nil
}

// ResolveEffectiveConfig deterministically merges explicit > defaultCfg > schema defaults and validates
// the final object against the package JSON Schema. Explicit values (including false/0/empty slice/nil overrides)
// take precedence over default template fields; nested maps merge deterministically key-by-key.
func ResolveEffectiveConfig(schema, defaultCfg, explicitCfg map[string]any) (map[string]any, error) {
	merged := mergeConfigOverlay(defaultCfg, explicitCfg)
	return core.ValidateAndApplyJSONSchema(schema, merged)
}

func mergeConfigOverlay(base, override map[string]any) map[string]any {
	out := make(map[string]any, len(base)+len(override))
	for k, v := range base {
		out[k] = cloneJSONValue(v)
	}
	for k, v := range override {
		if ovMap, ok := v.(map[string]any); ok {
			if baseMap, bOK := out[k].(map[string]any); bOK {
				out[k] = mergeConfigOverlay(baseMap, ovMap)
				continue
			}
		}
		out[k] = cloneJSONValue(v)
	}
	return out
}

func cloneConfigMap(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = cloneJSONValue(v)
	}
	return out
}

func cloneJSONValue(v any) any {
	switch tv := v.(type) {
	case map[string]any:
		return cloneConfigMap(tv)
	case []any:
		cp := make([]any, len(tv))
		for i, item := range tv {
			cp[i] = cloneJSONValue(item)
		}
		return cp
	default:
		return v
	}
}

func parseManifestAllowedFields(raw map[string][]string) (map[core.HookID][]sdk.FieldID, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make(map[core.HookID][]sdk.FieldID, len(raw))
	for rawHook, rawFields := range raw {
		hk, ok := sdk.NormalizeHook(strings.TrimSpace(rawHook))
		if !ok {
			return nil, fmt.Errorf("unknown hook %q in manifest allowed_fields", rawHook)
		}
		fids, err := sdk.ParseFieldIDs(rawFields)
		if err != nil {
			return nil, fmt.Errorf("manifest allowed_fields[%s]: %w", hk, err)
		}
		legal, _ := sdk.HookLegalMask(hk)
		for _, f := range fids {
			if !legal.Has(f) {
				return nil, fmt.Errorf("manifest allowed_fields[%s] includes illegal hook field %q", hk, f)
			}
		}
		out[core.HookID(hk)] = fids
	}
	return out, nil
}

func verifyChecksumsManifest(csRaw []byte, files map[string][]byte) (map[string]bool, error) {
	covered := make(map[string]bool, len(files))
	lines := strings.Split(string(csRaw), "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return nil, fmt.Errorf("invalid checksums.sha256 line %q", line)
		}
		wantHex := strings.ToLower(strings.TrimSpace(fields[0]))
		relPath := strings.TrimPrefix(path.Clean(strings.TrimPrefix(fields[1], "*")), "./")
		data, ok := files[relPath]
		if !ok {
			return nil, fmt.Errorf("checksums.sha256 references missing file %q", relPath)
		}
		sum := sha256.Sum256(data)
		if hex.EncodeToString(sum[:]) != wantHex {
			return nil, fmt.Errorf("checksum mismatch for %q in checksums.sha256", relPath)
		}
		covered[relPath] = true
	}
	return covered, nil
}

func makeTreeWritable(dir string) error {
	return filepath.Walk(dir, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return nil
		}
		if info.IsDir() {
			_ = os.Chmod(p, 0o700)
		} else {
			_ = os.Chmod(p, 0o600)
		}
		return nil
	})
}
