package replica

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	_ "github.com/lib/pq"
)

var (
	ErrImmutableArtifactConflict = errors.New("immutable artifact conflict: same id@version with different package_digest")
	ErrRevisionConflict          = errors.New("desired revision conflict: baseline revision changed")
)

type DesiredRevision struct {
	Revision   int64     `json:"revision"`
	Version    string    `json:"version"`
	ConfigJSON string    `json:"config_json"`
	UpdatedAt  time.Time `json:"updated_at"`
	UpdatedBy  string    `json:"updated_by"`
}

type ArtifactBlob struct {
	PackageID         string    `json:"package_id"`
	Version           string    `json:"version"`
	PackageDigest     string    `json:"package_digest"`
	Status            string    `json:"status"`
	ZipBytes          []byte    `json:"-"`
	DefaultConfigJSON string    `json:"default_config_json,omitempty"`
	ApprovedBy        string    `json:"approved_by,omitempty"`
	UpdatedAt         time.Time `json:"updated_at"`
}

type ReplicaStatus struct {
	ReplicaID       string    `json:"replica_id"`
	DesiredRevision int64     `json:"desired_revision"`
	DesiredVersion  string    `json:"desired_version"`
	ActiveVersion   string    `json:"active_version"`
	Ready           bool      `json:"ready"`
	WorkerCount     int       `json:"worker_count"`
	LastError       string    `json:"last_error,omitempty"`
	UpdatedAt       time.Time `json:"updated_at"`
}

// StateStore abstracts shared Control Plane revisions, approved ZIP artifacts, and Replica statuses.
type StateStore interface {
	PublishDesiredRevision(ctx context.Context, version, configJSON, actor string) (DesiredRevision, error)
	PublishDesiredRevisionCAS(ctx context.Context, expectedRev int64, version, configJSON, actor string) (DesiredRevision, error)
	GetDesiredRevision(ctx context.Context) (DesiredRevision, bool, error)
	PutArtifact(ctx context.Context, a ArtifactBlob) error
	GetArtifact(ctx context.Context, pkgID, version string) (ArtifactBlob, bool, error)
	ReportReplicaStatus(ctx context.Context, st ReplicaStatus) error
	ListReplicaStatuses(ctx context.Context) ([]ReplicaStatus, error)
	Close() error
}

// MemoryStateStore implements StateStore in memory for single-node runs and fast unit tests.
type MemoryStateStore struct {
	mu        sync.RWMutex
	revSeq    int64
	desired   *DesiredRevision
	artifacts map[string]ArtifactBlob
	replicas  map[string]ReplicaStatus
}

func NewMemoryStateStore() *MemoryStateStore {
	return &MemoryStateStore{
		artifacts: make(map[string]ArtifactBlob),
		replicas:  make(map[string]ReplicaStatus),
	}
}

func (m *MemoryStateStore) PublishDesiredRevision(_ context.Context, version, configJSON, actor string) (DesiredRevision, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.revSeq++
	dr := DesiredRevision{
		Revision:   m.revSeq,
		Version:    version,
		ConfigJSON: configJSON,
		UpdatedAt:  time.Now().UTC(),
		UpdatedBy:  actor,
	}
	m.desired = &dr
	return dr, nil
}

func (m *MemoryStateStore) PublishDesiredRevisionCAS(_ context.Context, expectedRev int64, version, configJSON, actor string) (DesiredRevision, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var curRev int64
	if m.desired != nil {
		curRev = m.desired.Revision
	}
	if curRev != expectedRev {
		return DesiredRevision{}, fmt.Errorf("%w: expected=%d current=%d", ErrRevisionConflict, expectedRev, curRev)
	}
	m.revSeq++
	dr := DesiredRevision{
		Revision:   m.revSeq,
		Version:    version,
		ConfigJSON: configJSON,
		UpdatedAt:  time.Now().UTC(),
		UpdatedBy:  actor,
	}
	m.desired = &dr
	return dr, nil
}

func (m *MemoryStateStore) GetDesiredRevision(_ context.Context) (DesiredRevision, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.desired == nil {
		return DesiredRevision{}, false, nil
	}
	return *m.desired, true, nil
}

func (m *MemoryStateStore) PutArtifact(_ context.Context, a ArtifactBlob) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := a.PackageID + "@" + a.Version
	if prev, exists := m.artifacts[key]; exists {
		if prev.PackageDigest != "" && a.PackageDigest != "" && prev.PackageDigest != a.PackageDigest {
			return fmt.Errorf("%w: %s stored=%s incoming=%s", ErrImmutableArtifactConflict, key, prev.PackageDigest, a.PackageDigest)
		}
		if len(a.ZipBytes) == 0 {
			a.ZipBytes = prev.ZipBytes
		}
	}
	a.ZipBytes = append([]byte(nil), a.ZipBytes...)
	a.UpdatedAt = time.Now().UTC()
	m.artifacts[key] = a
	return nil
}

func (m *MemoryStateStore) GetArtifact(_ context.Context, pkgID, version string) (ArtifactBlob, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	a, ok := m.artifacts[pkgID+"@"+version]
	if !ok {
		return ArtifactBlob{}, false, nil
	}
	a.ZipBytes = append([]byte(nil), a.ZipBytes...)
	return a, true, nil
}

func (m *MemoryStateStore) ReportReplicaStatus(_ context.Context, st ReplicaStatus) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	st.UpdatedAt = time.Now().UTC()
	m.replicas[st.ReplicaID] = st
	return nil
}

func (m *MemoryStateStore) ListReplicaStatuses(_ context.Context) ([]ReplicaStatus, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]ReplicaStatus, 0, len(m.replicas))
	for _, r := range m.replicas {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ReplicaID < out[j].ReplicaID })
	return out, nil
}

func (m *MemoryStateStore) Close() error { return nil }

// PGStateStore persists desired revisions, approved ZIP artifacts, and replica statuses in PostgreSQL.
type PGStateStore struct {
	db *sql.DB
}

func NewPGStateStore(ctx context.Context, dsn string) (*PGStateStore, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("open pg replica store: %w", err)
	}
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(5 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping pg replica store: %w", err)
	}
	s := &PGStateStore{db: db}
	if err := s.EnsureSchema(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// SetPoolLimits configures PostgreSQL connection pool bounds dynamically.
func (p *PGStateStore) SetPoolLimits(maxOpen, maxIdle int) {
	if p == nil || p.db == nil {
		return
	}
	if maxOpen > 0 {
		p.db.SetMaxOpenConns(maxOpen)
		if maxIdle > maxOpen {
			maxIdle = maxOpen
		}
	}
	if maxIdle > 0 {
		p.db.SetMaxIdleConns(maxIdle)
	}
}

func (p *PGStateStore) Close() error {
	if p != nil && p.db != nil {
		return p.db.Close()
	}
	return nil
}

func (p *PGStateStore) EnsureSchema(ctx context.Context) error {
	conn, err := p.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `SELECT pg_advisory_lock(784122)`); err != nil {
		return err
	}
	defer func() {
		_, _ = conn.ExecContext(context.Background(), `SELECT pg_advisory_unlock(784122)`)
	}()

	stmts := []string{
		`CREATE TABLE IF NOT EXISTS gateway_desired_revisions (
			revision BIGSERIAL PRIMARY KEY,
			version TEXT NOT NULL,
			config_json TEXT NOT NULL,
			updated_by TEXT NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE TABLE IF NOT EXISTS gateway_bundle_artifacts (
			package_id TEXT NOT NULL,
			version TEXT NOT NULL,
			package_digest TEXT NOT NULL,
			status TEXT NOT NULL,
			zip_bytes BYTEA NOT NULL,
			default_config_json TEXT NOT NULL DEFAULT '',
			approved_by TEXT NOT NULL DEFAULT '',
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			PRIMARY KEY (package_id, version)
		)`,
		`ALTER TABLE gateway_bundle_artifacts ADD COLUMN IF NOT EXISTS default_config_json TEXT NOT NULL DEFAULT ''`,
		`CREATE TABLE IF NOT EXISTS gateway_replica_status (
			replica_id TEXT PRIMARY KEY,
			desired_revision BIGINT NOT NULL,
			desired_version TEXT NOT NULL,
			active_version TEXT NOT NULL,
			ready BOOLEAN NOT NULL,
			worker_count INT NOT NULL,
			last_error TEXT NOT NULL DEFAULT '',
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
	}
	for _, st := range stmts {
		if _, err := conn.ExecContext(ctx, st); err != nil {
			return err
		}
	}
	return nil
}

func (p *PGStateStore) PublishDesiredRevision(ctx context.Context, version, configJSON, actor string) (DesiredRevision, error) {
	var dr DesiredRevision
	err := p.db.QueryRowContext(ctx, `
		INSERT INTO gateway_desired_revisions (version, config_json, updated_by, updated_at)
		VALUES ($1, $2, $3, NOW())
		RETURNING revision, version, config_json, updated_at, updated_by
	`, version, configJSON, actor).Scan(&dr.Revision, &dr.Version, &dr.ConfigJSON, &dr.UpdatedAt, &dr.UpdatedBy)
	return dr, err
}

func (p *PGStateStore) PublishDesiredRevisionCAS(ctx context.Context, expectedRev int64, version, configJSON, actor string) (DesiredRevision, error) {
	conn, err := p.db.Conn(ctx)
	if err != nil {
		return DesiredRevision{}, err
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `SELECT pg_advisory_lock(784123)`); err != nil {
		return DesiredRevision{}, err
	}
	defer func() {
		_, _ = conn.ExecContext(context.Background(), `SELECT pg_advisory_unlock(784123)`)
	}()

	var curRev int64
	err = conn.QueryRowContext(ctx, `SELECT COALESCE(MAX(revision), 0) FROM gateway_desired_revisions`).Scan(&curRev)
	if err != nil {
		return DesiredRevision{}, err
	}
	if curRev != expectedRev {
		return DesiredRevision{}, fmt.Errorf("%w: expected=%d current=%d", ErrRevisionConflict, expectedRev, curRev)
	}
	var dr DesiredRevision
	err = conn.QueryRowContext(ctx, `
		INSERT INTO gateway_desired_revisions (version, config_json, updated_by, updated_at)
		VALUES ($1, $2, $3, NOW())
		RETURNING revision, version, config_json, updated_at, updated_by
	`, version, configJSON, actor).Scan(&dr.Revision, &dr.Version, &dr.ConfigJSON, &dr.UpdatedAt, &dr.UpdatedBy)
	return dr, err
}

func (p *PGStateStore) GetDesiredRevision(ctx context.Context) (DesiredRevision, bool, error) {
	var dr DesiredRevision
	err := p.db.QueryRowContext(ctx, `
		SELECT revision, version, config_json, updated_at, updated_by
		FROM gateway_desired_revisions
		ORDER BY revision DESC
		LIMIT 1
	`).Scan(&dr.Revision, &dr.Version, &dr.ConfigJSON, &dr.UpdatedAt, &dr.UpdatedBy)
	if err == sql.ErrNoRows {
		return DesiredRevision{}, false, nil
	}
	if err != nil {
		return DesiredRevision{}, false, err
	}
	return dr, true, nil
}

func (p *PGStateStore) PutArtifact(ctx context.Context, a ArtifactBlob) error {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var existingDigest string
	qerr := tx.QueryRowContext(ctx, `
		SELECT package_digest FROM gateway_bundle_artifacts
		WHERE package_id = $1 AND version = $2 FOR UPDATE
	`, a.PackageID, a.Version).Scan(&existingDigest)
	if qerr != nil && qerr != sql.ErrNoRows {
		return qerr
	}
	if qerr == nil && existingDigest != "" && a.PackageDigest != "" && existingDigest != a.PackageDigest {
		return fmt.Errorf("%w: %s@%s stored=%s incoming=%s", ErrImmutableArtifactConflict, a.PackageID, a.Version, existingDigest, a.PackageDigest)
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO gateway_bundle_artifacts (package_id, version, package_digest, status, zip_bytes, default_config_json, approved_by, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())
		ON CONFLICT (package_id, version) DO UPDATE SET
			status = EXCLUDED.status,
			default_config_json = EXCLUDED.default_config_json,
			approved_by = EXCLUDED.approved_by,
			updated_at = NOW()
	`, a.PackageID, a.Version, a.PackageDigest, a.Status, a.ZipBytes, a.DefaultConfigJSON, a.ApprovedBy); err != nil {
		return err
	}
	return tx.Commit()
}

func (p *PGStateStore) GetArtifact(ctx context.Context, pkgID, version string) (ArtifactBlob, bool, error) {
	var a ArtifactBlob
	err := p.db.QueryRowContext(ctx, `
		SELECT package_id, version, package_digest, status, zip_bytes, default_config_json, approved_by, updated_at
		FROM gateway_bundle_artifacts
		WHERE package_id = $1 AND version = $2
	`, pkgID, version).Scan(&a.PackageID, &a.Version, &a.PackageDigest, &a.Status, &a.ZipBytes, &a.DefaultConfigJSON, &a.ApprovedBy, &a.UpdatedAt)
	if err == sql.ErrNoRows {
		return ArtifactBlob{}, false, nil
	}
	if err != nil {
		return ArtifactBlob{}, false, err
	}
	return a, true, nil
}

func (p *PGStateStore) ReportReplicaStatus(ctx context.Context, st ReplicaStatus) error {
	_, err := p.db.ExecContext(ctx, `
		INSERT INTO gateway_replica_status (replica_id, desired_revision, desired_version, active_version, ready, worker_count, last_error, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())
		ON CONFLICT (replica_id) DO UPDATE SET
			desired_revision = EXCLUDED.desired_revision,
			desired_version = EXCLUDED.desired_version,
			active_version = EXCLUDED.active_version,
			ready = EXCLUDED.ready,
			worker_count = EXCLUDED.worker_count,
			last_error = EXCLUDED.last_error,
			updated_at = NOW()
	`, st.ReplicaID, st.DesiredRevision, st.DesiredVersion, st.ActiveVersion, st.Ready, st.WorkerCount, st.LastError)
	return err
}

func (p *PGStateStore) ListReplicaStatuses(ctx context.Context) ([]ReplicaStatus, error) {
	rows, err := p.db.QueryContext(ctx, `
		SELECT replica_id, desired_revision, desired_version, active_version, ready, worker_count, last_error, updated_at
		FROM gateway_replica_status
		ORDER BY replica_id ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ReplicaStatus
	for rows.Next() {
		var st ReplicaStatus
		if err := rows.Scan(&st.ReplicaID, &st.DesiredRevision, &st.DesiredVersion, &st.ActiveVersion, &st.Ready, &st.WorkerCount, &st.LastError, &st.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, rows.Err()
}
