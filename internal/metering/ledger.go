package metering

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
)

type ledgerEventKind string

const (
	eventIntent    ledgerEventKind = "intent"
	eventSettle    ledgerEventKind = "settle"
	eventReconcile ledgerEventKind = "reconcile"
)

type ledgerEntry struct {
	Kind       ledgerEventKind         `json:"kind"`
	Timestamp  time.Time               `json:"timestamp"`
	Intent     *core.AttemptIntent     `json:"intent,omitempty"`
	Settlement *core.AttemptSettlement `json:"settlement,omitempty"`
	AttemptID  string                  `json:"attempt_id,omitempty"`
	Reason     string                  `json:"reason,omitempty"`
}

// FileLedger implements core.AttemptLedger with fsync-backed JSONL persistence and crash recovery.
type FileLedger struct {
	mu          sync.Mutex
	path        string
	records     map[string]core.AttemptRecord
	injectedErr error
}

// NewFileLedger opens or creates a durable JSONL ledger file and replays existing records.
func NewFileLedger(path string) (*FileLedger, error) {
	if path == "" {
		return nil, fmt.Errorf("ledger path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return nil, fmt.Errorf("create ledger dir: %w", err)
	}
	fl := &FileLedger{
		path:    path,
		records: make(map[string]core.AttemptRecord),
	}
	if err := fl.replay(); err != nil {
		return nil, err
	}
	return fl, nil
}

// InjectIntentError configures a deterministic error for RecordIntent (fault-injection testing).
func (l *FileLedger) InjectIntentError(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.injectedErr = err
}

func (l *FileLedger) replay() error {
	f, err := os.OpenFile(l.path, os.O_CREATE|os.O_RDONLY, 0o600)
	if err != nil {
		return fmt.Errorf("open ledger for replay: %w", err)
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var ent ledgerEntry
		if err := json.Unmarshal(line, &ent); err != nil {
			// Ignore trailing partial line after an abrupt crash; preserve valid committed lines.
			continue
		}
		l.applyEntryLocked(ent)
	}
	return sc.Err()
}

func (l *FileLedger) applyEntryLocked(ent ledgerEntry) {
	switch ent.Kind {
	case eventIntent:
		if ent.Intent == nil {
			return
		}
		if _, exists := l.records[ent.Intent.AttemptID]; exists {
			return
		}
		l.records[ent.Intent.AttemptID] = core.AttemptRecord{
			Intent:    *ent.Intent,
			Status:    core.AttemptStatusPending,
			UpdatedAt: ent.Timestamp,
		}
	case eventSettle:
		if ent.Settlement == nil {
			return
		}
		rec, ok := l.records[ent.Settlement.AttemptID]
		if !ok {
			return
		}
		// Idempotent: once settled, never overwrite or double-count.
		if rec.Status == core.AttemptStatusSettled {
			return
		}
		sCopy := *ent.Settlement
		rec.Settlement = &sCopy
		if sCopy.Uncertain {
			rec.Status = core.AttemptStatusPendingReconcile
		} else {
			rec.Status = core.AttemptStatusSettled
		}
		rec.UpdatedAt = ent.Timestamp
		l.records[ent.Settlement.AttemptID] = rec
	case eventReconcile:
		rec, ok := l.records[ent.AttemptID]
		if !ok || rec.Status == core.AttemptStatusSettled {
			return
		}
		rec.Status = core.AttemptStatusPendingReconcile
		if rec.Settlement == nil {
			rec.Settlement = &core.AttemptSettlement{
				AttemptID: ent.AttemptID,
				Outcome:   core.AttemptFailed,
				Usage:     core.Usage{Unknown: true},
				SettledAt: ent.Timestamp,
				Uncertain: true,
				Reason:    ent.Reason,
			}
		} else {
			rec.Settlement.Uncertain = true
			rec.Settlement.Usage.Unknown = true
			rec.Settlement.Reason = ent.Reason
		}
		rec.UpdatedAt = ent.Timestamp
		l.records[ent.AttemptID] = rec
	}
}

func (l *FileLedger) appendLocked(ent ledgerEntry) error {
	b, err := json.Marshal(ent)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(l.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()

	if _, err := f.Write(append(b, '\n')); err != nil {
		return err
	}
	return f.Sync()
}

func (l *FileLedger) RecordIntent(ctx context.Context, intent core.AttemptIntent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.injectedErr != nil {
		return l.injectedErr
	}
	if intent.AttemptID == "" {
		return fmt.Errorf("attempt_id is required")
	}
	if _, exists := l.records[intent.AttemptID]; exists {
		return nil // idempotent
	}
	if intent.CreatedAt.IsZero() {
		intent.CreatedAt = time.Now().UTC()
	}
	ent := ledgerEntry{
		Kind:      eventIntent,
		Timestamp: intent.CreatedAt,
		Intent:    &intent,
	}
	if err := l.appendLocked(ent); err != nil {
		return err
	}
	l.applyEntryLocked(ent)
	return nil
}

func (l *FileLedger) SettleAttempt(_ context.Context, s core.AttemptSettlement) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	rec, ok := l.records[s.AttemptID]
	if !ok {
		return fmt.Errorf("cannot settle unknown attempt %q", s.AttemptID)
	}
	if rec.Status == core.AttemptStatusSettled {
		return nil // idempotent
	}
	if s.SettledAt.IsZero() {
		s.SettledAt = time.Now().UTC()
	}
	ent := ledgerEntry{
		Kind:       eventSettle,
		Timestamp:  s.SettledAt,
		Settlement: &s,
	}
	if err := l.appendLocked(ent); err != nil {
		return err
	}
	l.applyEntryLocked(ent)
	return nil
}

func (l *FileLedger) MarkPendingReconcile(_ context.Context, attemptID string, reason string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	rec, ok := l.records[attemptID]
	if !ok {
		return fmt.Errorf("unknown attempt %q", attemptID)
	}
	if rec.Status == core.AttemptStatusSettled {
		return nil
	}
	ent := ledgerEntry{
		Kind:      eventReconcile,
		Timestamp: time.Now().UTC(),
		AttemptID: attemptID,
		Reason:    reason,
	}
	if err := l.appendLocked(ent); err != nil {
		return err
	}
	l.applyEntryLocked(ent)
	return nil
}

func (l *FileLedger) ListRecords(_ context.Context, tenantID string, status string) ([]core.AttemptRecord, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]core.AttemptRecord, 0, len(l.records))
	for _, rec := range l.records {
		if tenantID != "" && rec.Intent.TenantID != tenantID {
			continue
		}
		if status != "" && string(rec.Status) != status {
			continue
		}
		out = append(out, rec)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Intent.CreatedAt.Before(out[j].Intent.CreatedAt)
	})
	return out, nil
}

// RecoverOnStartup transitions any pre-crash pending attempts into pending_reconcile without zeroing unknown usage.
func (l *FileLedger) RecoverOnStartup(_ context.Context) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	recovered := 0
	for id, rec := range l.records {
		if rec.Status == core.AttemptStatusPending {
			ent := ledgerEntry{
				Kind:      eventReconcile,
				Timestamp: time.Now().UTC(),
				AttemptID: id,
				Reason:    "recovered_pending_intent_after_restart",
			}
			if err := l.appendLocked(ent); err != nil {
				return recovered, err
			}
			l.applyEntryLocked(ent)
			recovered++
		}
	}
	return recovered, nil
}
