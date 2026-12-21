package metering

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	_ "github.com/lib/pq"

	"github.com/lelin1997/llm_gateway/internal/core"
)

// PGLedger implements core.AttemptLedger backed by PostgreSQL with strictly parameterized SQL.
type PGLedger struct {
	db          *sql.DB
	mu          sync.Mutex
	injectedErr error
}

// NewPGLedger opens a PostgreSQL connection pool and verifies connectivity.
func NewPGLedger(ctx context.Context, dsn string) (*PGLedger, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &PGLedger{db: db}, nil
}

// SetPoolLimits configures PostgreSQL connection pool bounds dynamically.
func (p *PGLedger) SetPoolLimits(maxOpen, maxIdle int) {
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

func (p *PGLedger) Close() error {
	if p != nil && p.db != nil {
		return p.db.Close()
	}
	return nil
}

// InjectIntentError configures a deterministic error for RecordIntent fault-injection tests.
func (p *PGLedger) InjectIntentError(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.injectedErr = err
}

// EnsureSchema creates the attempt_ledger table and indexes idempotently across concurrent replicas.
func (p *PGLedger) EnsureSchema(ctx context.Context) error {
	// Acquire a session-level advisory lock on a single connection so concurrent Pods do not race on CREATE TABLE IF NOT EXISTS.
	conn, err := p.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire pg conn for schema: %w", err)
	}
	defer conn.Close()

	const lockID int64 = 8842101
	if _, err := conn.ExecContext(ctx, "SELECT pg_advisory_lock($1)", lockID); err != nil {
		return fmt.Errorf("acquire schema advisory lock: %w", err)
	}
	defer func() {
		_, _ = conn.ExecContext(context.Background(), "SELECT pg_advisory_unlock($1)", lockID)
	}()

	const ddl = `
CREATE TABLE IF NOT EXISTS attempt_ledger (
	attempt_id TEXT PRIMARY KEY,
	request_id TEXT NOT NULL,
	attempt_index INTEGER NOT NULL,
	tenant_id TEXT NOT NULL,
	api_key_id TEXT NOT NULL,
	logical_model TEXT NOT NULL,
	model TEXT NOT NULL,
	channel TEXT NOT NULL,
	provider TEXT NOT NULL,
	status TEXT NOT NULL,
	outcome TEXT NOT NULL DEFAULT '',
	status_code INTEGER NOT NULL DEFAULT 0,
	error_code TEXT NOT NULL DEFAULT '',
	prompt_tokens INTEGER NOT NULL DEFAULT 0,
	completion_tokens INTEGER NOT NULL DEFAULT 0,
	total_tokens INTEGER NOT NULL DEFAULT 0,
	cached_tokens INTEGER NOT NULL DEFAULT 0,
	usage_estimated BOOLEAN NOT NULL DEFAULT FALSE,
	usage_unknown BOOLEAN NOT NULL DEFAULT FALSE,
	uncertain BOOLEAN NOT NULL DEFAULT FALSE,
	reason TEXT NOT NULL DEFAULT '',
	created_at TIMESTAMPTZ NOT NULL,
	settled_at TIMESTAMPTZ,
	updated_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_attempt_ledger_tenant_status ON attempt_ledger (tenant_id, status);
`
	if _, err := conn.ExecContext(ctx, ddl); err != nil {
		return fmt.Errorf("ensure attempt_ledger schema: %w", err)
	}
	return nil
}

func (p *PGLedger) RecordIntent(ctx context.Context, intent core.AttemptIntent) error {
	p.mu.Lock()
	inj := p.injectedErr
	p.mu.Unlock()
	if inj != nil {
		return inj
	}
	if intent.AttemptID == "" {
		return fmt.Errorf("attempt_id is required")
	}
	now := intent.CreatedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}

	const q = `
INSERT INTO attempt_ledger (
	attempt_id, request_id, attempt_index, tenant_id, api_key_id,
	logical_model, model, channel, provider, status, created_at, updated_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
ON CONFLICT (attempt_id) DO NOTHING
`
	_, err := p.db.ExecContext(ctx, q,
		intent.AttemptID, intent.RequestID, intent.AttemptIndex, intent.TenantID, intent.APIKeyID,
		intent.LogicalModel, intent.Model, intent.Channel, intent.Provider,
		string(core.AttemptStatusPending), now, now,
	)
	if err != nil {
		return fmt.Errorf("insert attempt intent: %w", err)
	}
	return nil
}

func (p *PGLedger) SettleAttempt(ctx context.Context, s core.AttemptSettlement) error {
	if s.AttemptID == "" {
		return fmt.Errorf("attempt_id is required")
	}
	now := s.SettledAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	targetStatus := core.AttemptStatusSettled
	if s.Uncertain {
		targetStatus = core.AttemptStatusPendingReconcile
	}

	// Idempotent settlement: never overwrites an already settled row.
	const q = `
UPDATE attempt_ledger
SET status = $2,
    outcome = $3,
    status_code = $4,
    error_code = $5,
    prompt_tokens = $6,
    completion_tokens = $7,
    total_tokens = $8,
    cached_tokens = $9,
    usage_estimated = $10,
    usage_unknown = $11,
    uncertain = $12,
    reason = $13,
    settled_at = $14,
    updated_at = $14
WHERE attempt_id = $1 AND status <> 'settled'
`
	_, err := p.db.ExecContext(ctx, q,
		s.AttemptID, string(targetStatus), string(s.Outcome), s.StatusCode, string(s.ErrorCode),
		s.Usage.PromptTokens, s.Usage.CompletionTokens, s.Usage.TotalTokens, s.Usage.CachedTokens,
		s.Usage.Estimated, s.Usage.Unknown, s.Uncertain, s.Reason, now,
	)
	if err != nil {
		return fmt.Errorf("settle attempt: %w", err)
	}
	return nil
}

func (p *PGLedger) MarkPendingReconcile(ctx context.Context, attemptID string, reason string) error {
	now := time.Now().UTC()
	const q = `
UPDATE attempt_ledger
SET status = 'pending_reconcile',
    usage_unknown = TRUE,
    uncertain = TRUE,
    reason = $2,
    updated_at = $3
WHERE attempt_id = $1 AND status <> 'settled'
`
	_, err := p.db.ExecContext(ctx, q, attemptID, reason, now)
	if err != nil {
		return fmt.Errorf("mark pending_reconcile: %w", err)
	}
	return nil
}

// RecoverOnStartup transitions stale pending intents into pending_reconcile with usage_unknown=TRUE.
func (p *PGLedger) RecoverOnStartup(ctx context.Context) (int, error) {
	now := time.Now().UTC()
	const q = `
UPDATE attempt_ledger
SET status = 'pending_reconcile',
    outcome = 'failed',
    usage_unknown = TRUE,
    uncertain = TRUE,
    reason = 'recovered_pending_intent_after_restart',
    updated_at = $1
WHERE status = 'pending'
`
	res, err := p.db.ExecContext(ctx, q, now)
	if err != nil {
		return 0, fmt.Errorf("recover pending intents: %w", err)
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}

// Reconcile resolves a pending_reconcile record to settled idempotently.
func (p *PGLedger) Reconcile(ctx context.Context, attemptID string, usage core.Usage, reason string) error {
	now := time.Now().UTC()
	const q = `
UPDATE attempt_ledger
SET status = 'settled',
    prompt_tokens = $2,
    completion_tokens = $3,
    total_tokens = $4,
    cached_tokens = $5,
    usage_estimated = $6,
    usage_unknown = $7,
    uncertain = FALSE,
    reason = $8,
    settled_at = $9,
    updated_at = $9
WHERE attempt_id = $1 AND status = 'pending_reconcile'
`
	_, err := p.db.ExecContext(ctx, q,
		attemptID, usage.PromptTokens, usage.CompletionTokens, usage.TotalTokens, usage.CachedTokens,
		usage.Estimated, usage.Unknown, reason, now,
	)
	if err != nil {
		return fmt.Errorf("reconcile attempt: %w", err)
	}
	return nil
}

func (p *PGLedger) ListRecords(ctx context.Context, tenantID string, status string) ([]core.AttemptRecord, error) {
	const q = `
SELECT attempt_id, request_id, attempt_index, tenant_id, api_key_id,
       logical_model, model, channel, provider, status,
       outcome, status_code, error_code,
       prompt_tokens, completion_tokens, total_tokens, cached_tokens,
       usage_estimated, usage_unknown, uncertain, reason,
       created_at, settled_at, updated_at
FROM attempt_ledger
WHERE ($1 = '' OR tenant_id = $1)
  AND ($2 = '' OR status = $2)
ORDER BY created_at ASC
`
	rows, err := p.db.QueryContext(ctx, q, tenantID, status)
	if err != nil {
		return nil, fmt.Errorf("query attempt_ledger: %w", err)
	}
	defer rows.Close()

	var out []core.AttemptRecord
	for rows.Next() {
		var rec core.AttemptRecord
		var statusStr, outcomeStr, errCodeStr, reason string
		var statusCode int
		var usage core.Usage
		var uncertain bool
		var settledAt sql.NullTime

		if err := rows.Scan(
			&rec.Intent.AttemptID, &rec.Intent.RequestID, &rec.Intent.AttemptIndex, &rec.Intent.TenantID, &rec.Intent.APIKeyID,
			&rec.Intent.LogicalModel, &rec.Intent.Model, &rec.Intent.Channel, &rec.Intent.Provider, &statusStr,
			&outcomeStr, &statusCode, &errCodeStr,
			&usage.PromptTokens, &usage.CompletionTokens, &usage.TotalTokens, &usage.CachedTokens,
			&usage.Estimated, &usage.Unknown, &uncertain, &reason,
			&rec.Intent.CreatedAt, &settledAt, &rec.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan attempt_ledger: %w", err)
		}
		rec.Status = core.AttemptStatus(statusStr)
		if settledAt.Valid || outcomeStr != "" || uncertain {
			st := time.Time{}
			if settledAt.Valid {
				st = settledAt.Time
			}
			rec.Settlement = &core.AttemptSettlement{
				AttemptID:  rec.Intent.AttemptID,
				Outcome:    core.AttemptOutcome(outcomeStr),
				StatusCode: statusCode,
				ErrorCode:  core.ErrorCode(errCodeStr),
				Usage:      usage,
				SettledAt:  st,
				Uncertain:  uncertain,
				Reason:     reason,
			}
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}
