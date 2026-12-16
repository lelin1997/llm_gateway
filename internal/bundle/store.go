package bundle

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"

	"llm-gateway/internal/core"
	"llm-gateway/internal/kernel"
	"llm-gateway/internal/worker"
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
	ID               string         `json:"id"`
	Version          string         `json:"version"`
	PackageDigest    string         `json:"package_digest"`
	EntrypointDigest string         `json:"entrypoint_digest,omitempty"`
	Status           PackageStatus  `json:"status"`
	Manifest         Manifest       `json:"manifest"`
	JSONSchema       map[string]any `json:"json_schema"`
	ZipPath          string         `json:"zip_path"`
	InstallDir       string         `json:"install_dir,omitempty"`
	EntrypointPath   string         `json:"entrypoint_path,omitempty"`
	UploadedAt       time.Time      `json:"uploaded_at"`
	UploadedBy       string         `json:"uploaded_by"`
	ApprovedAt       *time.Time     `json:"approved_at,omitempty"`
	ApprovedBy       string         `json:"approved_by,omitempty"`
	InstalledAt      *time.Time     `json:"installed_at,omitempty"`
	InstalledBy      string         `json:"installed_by,omitempty"`
	LastError        string         `json:"last_error,omitempty"`
	// DefaultConfig is an optional instance config template validated against JSONSchema; used as the
	// starting point when mounting new instances. It never contains secrets (only x-secret-ref names).
	DefaultConfig map[string]any `json:"default_config,omitempty"`
}

func PackageKey(id, version string) string {
	return id + "@" + version
}

// ArtifactSyncHook is called when a package changes state (used to sync artifacts to PostgreSQL in multi-replica mode).
type ArtifactSyncHook func(ctx context.Context, rec PackageRecord, rawZip []byte) error

type Store struct {
	baseDir  string
	reg      *kernel.Registry
	sup      *worker.Supervisor
	syncHook ArtifactSyncHook

	mu       sync.Mutex
	packages map[string]PackageRecord // keyed by id + "@" + version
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
		rec.DefaultConfig = cfg
	}
	s.packages[key] = rec
	if err := s.saveIndexLocked(); err != nil {
		return PackageRecord{}, err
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

// UploadZIP strictly validates the untrusted ZIP archive (traversal, symlink, zip-bomb, duplicates, manifest,
// platform/protocol, JSON Schema) WITHOUT executing anything inside it, and stores it in uploaded state.
func (s *Store) UploadZIP(rawZip []byte, actor string) (PackageRecord, error) {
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
	if err := manifest.Validate(); err != nil {
		return PackageRecord{}, err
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

	epBytes, ok := files[manifest.Entrypoint]
	if !ok || len(epBytes) == 0 {
		return PackageRecord{}, fmt.Errorf("declared entrypoint binary %q missing or empty in zip", manifest.Entrypoint)
	}
	epSum := sha256.Sum256(epBytes)
	epDigest := hex.EncodeToString(epSum[:])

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
		ID:               manifest.ID,
		Version:          manifest.Version,
		PackageDigest:    pkgDigest,
		EntrypointDigest: epDigest,
		Status:           StatusUploaded,
		Manifest:         manifest,
		JSONSchema:       jsonSchema,
		ZipPath:          zipDest,
		UploadedAt:       time.Now().UTC(),
		UploadedBy:       actor,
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

	installDir := filepath.Join(s.baseDir, "installed", rec.ID, rec.Version+"-"+rec.PackageDigest[:12])
	if err := extractVerifiedZip(rawZip, installDir, rec.Manifest.Entrypoint); err != nil {
		return PackageRecord{}, err
	}
	entrypointPath := filepath.Join(installDir, filepath.FromSlash(rec.Manifest.Entrypoint))
	actualEPDigest, err := worker.FileSHA256(entrypointPath)
	if err != nil || actualEPDigest != rec.EntrypointDigest {
		return PackageRecord{}, fmt.Errorf("extracted entrypoint digest mismatch for %s: got=%s want=%s err=%v", key, actualEPDigest, rec.EntrypointDigest, err)
	}

	hooks, err := rec.Manifest.NormalizedHooks()
	if err != nil {
		return PackageRecord{}, err
	}

	wSpec := worker.WorkerSpec{
		ComponentID:      rec.ID,
		Version:          rec.Version,
		Digest:           rec.EntrypointDigest,
		BinaryPath:       entrypointPath,
		DeclaredHooks:    hooks,
		DeclaredServices: append([]string(nil), rec.Manifest.Services...),
		RequiresBefore:   append([]string(nil), rec.Manifest.RequiresBefore...),
		Schema:           rec.JSONSchema,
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

func extractVerifiedZip(rawZip []byte, destDir, entrypoint string) error {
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
		if clean == entrypoint {
			perm = 0o500
		}
		if err := os.WriteFile(target, data, perm); err != nil {
			return err
		}
	}
	return nil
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
