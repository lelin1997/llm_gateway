package rollout

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	_ "github.com/lib/pq"
)

var (
	ErrNotFound         = errors.New("rollout not found")
	ErrRevisionConflict = errors.New("rollout revision conflict")
	ErrAlreadyExists    = errors.New("rollout already exists")
)

const pgRolloutAdvisoryLockID int64 = 8842301

// Store persists Route B Canary Rollout state machines with optimistic CAS revisions.
type Store interface {
	EnsureSchema(ctx context.Context) error
	Close() error

	Create(ctx context.Context, rec RolloutRecord) (RolloutRecord, error)
	Get(ctx context.Context, id string) (RolloutRecord, bool, error)
	List(ctx context.Context, pipelineID, instanceID string) ([]RolloutRecord, error)
	UpdateCAS(ctx context.Context, expectedRev int64, rec RolloutRecord) (RolloutRecord, error)

	AppendEvent(ctx context.Context, ev RolloutEvent) error
	ListEvents(ctx context.Context, rolloutID string, limit int) ([]RolloutEvent, error)
}

func cloneRecord(rec RolloutRecord) RolloutRecord {
	cp := rec
	cp.Steps = append([]RolloutStep(nil), rec.Steps...)
	return cp
}

// MemoryStore is a concurrency-safe in-memory Store for local/unit execution.
type MemoryStore struct {
	mu       sync.RWMutex
	rollouts map[string]RolloutRecord
	events   map[string][]RolloutEvent
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		rollouts: make(map[string]RolloutRecord),
		events:   make(map[string][]RolloutEvent),
	}
}

func (m *MemoryStore) EnsureSchema(context.Context) error { return nil }
func (m *MemoryStore) Close() error                       { return nil }

func (m *MemoryStore) Create(_ context.Context, rec RolloutRecord) (RolloutRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.rollouts[rec.ID]; exists {
		return RolloutRecord{}, ErrAlreadyExists
	}
	now := time.Now().UTC()
	cp := cloneRecord(rec)
	cp.Revision = 1
	if cp.CreatedAt.IsZero() {
		cp.CreatedAt = now
	}
	cp.UpdatedAt = now
	m.rollouts[cp.ID] = cp
	return cloneRecord(cp), nil
}

func (m *MemoryStore) Get(_ context.Context, id string) (RolloutRecord, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	r, ok := m.rollouts[id]
	if !ok {
		return RolloutRecord{}, false, nil
	}
	return cloneRecord(r), true, nil
}

func (m *MemoryStore) List(_ context.Context, pipelineID, instanceID string) ([]RolloutRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]RolloutRecord, 0, len(m.rollouts))
	for _, r := range m.rollouts {
		if pipelineID != "" && r.PipelineID != pipelineID {
			continue
		}
		if instanceID != "" && r.InstanceID != instanceID {
			continue
		}
		out = append(out, cloneRecord(r))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].UpdatedAt.After(out[j].UpdatedAt)
	})
	return out, nil
}

func (m *MemoryStore) UpdateCAS(_ context.Context, expectedRev int64, rec RolloutRecord) (RolloutRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.rollouts[rec.ID]
	if !ok {
		return RolloutRecord{}, ErrNotFound
	}
	if cur.Revision != expectedRev {
		return RolloutRecord{}, ErrRevisionConflict
	}
	cp := cloneRecord(rec)
	cp.Revision = cur.Revision + 1
	cp.CreatedAt = cur.CreatedAt
	cp.UpdatedAt = time.Now().UTC()
	m.rollouts[cp.ID] = cp
	return cloneRecord(cp), nil
}

func (m *MemoryStore) AppendEvent(_ context.Context, ev RolloutEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ev.CreatedAt.IsZero() {
		ev.CreatedAt = time.Now().UTC()
	}
	m.events[ev.RolloutID] = append(m.events[ev.RolloutID], ev)
	if len(m.events[ev.RolloutID]) > 500 {
		m.events[ev.RolloutID] = m.events[ev.RolloutID][len(m.events[ev.RolloutID])-500:]
	}
	return nil
}

func (m *MemoryStore) ListEvents(_ context.Context, rolloutID string, limit int) ([]RolloutEvent, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	evs := m.events[rolloutID]
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	out := make([]RolloutEvent, 0, minInt(limit, len(evs)))
	for i := len(evs) - 1; i >= 0 && len(out) < limit; i-- {
		out = append(out, evs[i])
	}
	return out, nil
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// PGStore persists rollouts and events in PostgreSQL using a small bounded pool.
type PGStore struct {
	db *sql.DB
}

func NewPGStore(ctx context.Context, dsn string) (*PGStore, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(5 * time.Minute)
	pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := db.PingContext(pctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	st := &PGStore{db: db}
	if err := st.EnsureSchema(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return st, nil
}

// SetPoolLimits configures PostgreSQL connection pool bounds dynamically.
func (p *PGStore) SetPoolLimits(maxOpen, maxIdle int) {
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

func (p *PGStore) Close() error { return p.db.Close() }

func (p *PGStore) EnsureSchema(ctx context.Context) error {
	qctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, err := p.db.Conn(qctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := conn.ExecContext(qctx, `SELECT pg_advisory_lock($1)`, pgRolloutAdvisoryLockID); err != nil {
		return err
	}
	defer func() {
		_, _ = conn.ExecContext(context.Background(), `SELECT pg_advisory_unlock($1)`, pgRolloutAdvisoryLockID)
	}()

	stmts := []string{
		`CREATE TABLE IF NOT EXISTS gateway_canary_rollouts (
			id TEXT PRIMARY KEY,
			pipeline_id TEXT NOT NULL,
			instance_id TEXT NOT NULL,
			component_id TEXT NOT NULL,
			rule_id TEXT NOT NULL DEFAULT '',
			source_model TEXT NOT NULL DEFAULT '',
			release_id TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL,
			current_step INTEGER NOT NULL DEFAULT 0,
			current_percent DOUBLE PRECISION NOT NULL DEFAULT 0,
			steps_json TEXT NOT NULL,
			guardrails_json TEXT NOT NULL,
			failure_streak INTEGER NOT NULL DEFAULT 0,
			last_eval_summary TEXT NOT NULL DEFAULT '',
			last_reason TEXT NOT NULL DEFAULT '',
			revision BIGINT NOT NULL DEFAULT 1,
			step_started_at TIMESTAMPTZ NOT NULL,
			created_by TEXT NOT NULL DEFAULT '',
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`ALTER TABLE gateway_canary_rollouts ADD COLUMN IF NOT EXISTS rule_id TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE gateway_canary_rollouts ADD COLUMN IF NOT EXISTS source_model TEXT NOT NULL DEFAULT ''`,
		`CREATE INDEX IF NOT EXISTS idx_rollouts_pipe_inst ON gateway_canary_rollouts(pipeline_id, instance_id, updated_at DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_rollouts_pipe_inst_rule ON gateway_canary_rollouts(pipeline_id, instance_id, rule_id, updated_at DESC)`,
		`CREATE TABLE IF NOT EXISTS gateway_canary_events (
			id TEXT PRIMARY KEY,
			rollout_id TEXT NOT NULL,
			action TEXT NOT NULL,
			actor TEXT NOT NULL,
			from_step INTEGER NOT NULL,
			to_step INTEGER NOT NULL,
			from_percent DOUBLE PRECISION NOT NULL,
			to_percent DOUBLE PRECISION NOT NULL,
			reason TEXT NOT NULL DEFAULT '',
			replica_id TEXT NOT NULL DEFAULT '',
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE INDEX IF NOT EXISTS idx_rollout_events_rid ON gateway_canary_events(rollout_id, created_at DESC)`,
	}
	for _, s := range stmts {
		if _, err := conn.ExecContext(qctx, s); err != nil {
			return fmt.Errorf("rollout schema: %w", err)
		}
	}
	return nil
}

func (p *PGStore) Create(ctx context.Context, rec RolloutRecord) (RolloutRecord, error) {
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	stepsB, _ := json.Marshal(rec.Steps)
	guardB, _ := json.Marshal(rec.Guardrails)
	now := time.Now().UTC()
	cp := cloneRecord(rec)
	cp.Revision = 1
	if cp.CreatedAt.IsZero() {
		cp.CreatedAt = now
	}
	if cp.StepStartedAt.IsZero() {
		cp.StepStartedAt = now
	}
	cp.UpdatedAt = now
	res, err := p.db.ExecContext(qctx, `
INSERT INTO gateway_canary_rollouts(
	id, pipeline_id, instance_id, component_id, rule_id, source_model, release_id, status, current_step, current_percent,
	steps_json, guardrails_json, failure_streak, last_eval_summary, last_reason, revision,
	step_started_at, created_by, created_at, updated_at
) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,1,$16,$17,$18,$19)
ON CONFLICT(id) DO NOTHING`,
		cp.ID, cp.PipelineID, cp.InstanceID, cp.ComponentID, cp.RuleID, cp.SourceModel, cp.ReleaseID, string(cp.Status),
		cp.CurrentStep, cp.CurrentPercent, string(stepsB), string(guardB), cp.FailureStreak,
		cp.LastEvalSummary, cp.LastReason, cp.StepStartedAt.UTC(), cp.CreatedBy, cp.CreatedAt.UTC(), cp.UpdatedAt.UTC(),
	)
	if err != nil {
		return RolloutRecord{}, err
	}
	aff, _ := res.RowsAffected()
	if aff == 0 {
		return RolloutRecord{}, ErrAlreadyExists
	}
	return cp, nil
}

func (p *PGStore) Get(ctx context.Context, id string) (RolloutRecord, bool, error) {
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	row := p.db.QueryRowContext(qctx, `
SELECT id, pipeline_id, instance_id, component_id, rule_id, source_model, release_id, status, current_step, current_percent,
       steps_json, guardrails_json, failure_streak, last_eval_summary, last_reason, revision,
       step_started_at, created_by, created_at, updated_at
FROM gateway_canary_rollouts WHERE id=$1`, id)
	rec, err := scanRolloutRow(row)
	if err == sql.ErrNoRows {
		return RolloutRecord{}, false, nil
	}
	if err != nil {
		return RolloutRecord{}, false, err
	}
	return rec, true, nil
}

func (p *PGStore) List(ctx context.Context, pipelineID, instanceID string) ([]RolloutRecord, error) {
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, err := p.db.QueryContext(qctx, `
SELECT id, pipeline_id, instance_id, component_id, rule_id, source_model, release_id, status, current_step, current_percent,
       steps_json, guardrails_json, failure_streak, last_eval_summary, last_reason, revision,
       step_started_at, created_by, created_at, updated_at
FROM gateway_canary_rollouts
WHERE ($1='' OR pipeline_id=$1) AND ($2='' OR instance_id=$2)
ORDER BY updated_at DESC LIMIT 100`, pipelineID, instanceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RolloutRecord
	for rows.Next() {
		rec, err := scanRolloutRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

func (p *PGStore) UpdateCAS(ctx context.Context, expectedRev int64, rec RolloutRecord) (RolloutRecord, error) {
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	stepsB, _ := json.Marshal(rec.Steps)
	guardB, _ := json.Marshal(rec.Guardrails)
	now := time.Now().UTC()
	var newRev int64
	err := p.db.QueryRowContext(qctx, `
UPDATE gateway_canary_rollouts
SET status=$3, current_step=$4, current_percent=$5, steps_json=$6, guardrails_json=$7,
    failure_streak=$8, last_eval_summary=$9, last_reason=$10, step_started_at=$11,
    release_id=$12, revision=revision+1, updated_at=$13
WHERE id=$1 AND revision=$2
RETURNING revision`,
		rec.ID, expectedRev, string(rec.Status), rec.CurrentStep, rec.CurrentPercent, string(stepsB), string(guardB),
		rec.FailureStreak, rec.LastEvalSummary, rec.LastReason, rec.StepStartedAt.UTC(), rec.ReleaseID, now,
	).Scan(&newRev)
	if err == sql.ErrNoRows {
		var exists int
		if qerr := p.db.QueryRowContext(qctx, `SELECT 1 FROM gateway_canary_rollouts WHERE id=$1`, rec.ID).Scan(&exists); qerr == sql.ErrNoRows {
			return RolloutRecord{}, ErrNotFound
		}
		return RolloutRecord{}, ErrRevisionConflict
	}
	if err != nil {
		return RolloutRecord{}, err
	}
	cp := cloneRecord(rec)
	cp.Revision = newRev
	cp.UpdatedAt = now
	return cp, nil
}

func (p *PGStore) AppendEvent(ctx context.Context, ev RolloutEvent) error {
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ts := ev.CreatedAt
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	_, err := p.db.ExecContext(qctx, `
INSERT INTO gateway_canary_events(id, rollout_id, action, actor, from_step, to_step, from_percent, to_percent, reason, replica_id, created_at)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
ON CONFLICT(id) DO NOTHING`,
		ev.ID, ev.RolloutID, ev.Action, ev.Actor, ev.FromStep, ev.ToStep, ev.FromPct, ev.ToPct, ev.Reason, ev.ReplicaID, ts.UTC(),
	)
	return err
}

func (p *PGStore) ListEvents(ctx context.Context, rolloutID string, limit int) ([]RolloutEvent, error) {
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	rows, err := p.db.QueryContext(qctx, `
SELECT id, rollout_id, action, actor, from_step, to_step, from_percent, to_percent, reason, replica_id, created_at
FROM gateway_canary_events WHERE rollout_id=$1 ORDER BY created_at DESC LIMIT $2`, rolloutID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RolloutEvent
	for rows.Next() {
		var ev RolloutEvent
		if err := rows.Scan(&ev.ID, &ev.RolloutID, &ev.Action, &ev.Actor, &ev.FromStep, &ev.ToStep, &ev.FromPct, &ev.ToPct, &ev.Reason, &ev.ReplicaID, &ev.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanRolloutRow(s rowScanner) (RolloutRecord, error) {
	var rec RolloutRecord
	var stStr, stepsJSON, guardJSON string
	err := s.Scan(
		&rec.ID, &rec.PipelineID, &rec.InstanceID, &rec.ComponentID, &rec.RuleID, &rec.SourceModel, &rec.ReleaseID,
		&stStr, &rec.CurrentStep, &rec.CurrentPercent, &stepsJSON, &guardJSON,
		&rec.FailureStreak, &rec.LastEvalSummary, &rec.LastReason, &rec.Revision,
		&rec.StepStartedAt, &rec.CreatedBy, &rec.CreatedAt, &rec.UpdatedAt,
	)
	if err != nil {
		return RolloutRecord{}, err
	}
	rec.Status = RolloutStatus(stStr)
	_ = json.Unmarshal([]byte(stepsJSON), &rec.Steps)
	_ = json.Unmarshal([]byte(guardJSON), &rec.Guardrails)
	return rec, nil
}
