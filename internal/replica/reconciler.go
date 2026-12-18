package replica

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lelin1997/llm_gateway/internal/bundle"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	"github.com/lelin1997/llm_gateway/internal/worker"
)

// Reconciler keeps a single Gateway node converged with the latest desired config revision
// and pulls approved immutable component ZIP artifacts into local Workers without global locks.
type Reconciler struct {
	replicaID string
	store     StateStore
	bundles   *bundle.Store
	reg       *kernel.Registry
	sup       *worker.Supervisor
	mgr       *kernel.SnapshotManager
	onApplied func(kernel.GatewayConfig)

	mu        sync.Mutex
	lastRev   int64
	lastErr   string
	faultHook func(ctx context.Context) error
	ready     atomic.Bool
}

func NewReconciler(
	replicaID string,
	store StateStore,
	bundles *bundle.Store,
	reg *kernel.Registry,
	sup *worker.Supervisor,
	mgr *kernel.SnapshotManager,
) *Reconciler {
	return &Reconciler{
		replicaID: replicaID,
		store:     store,
		bundles:   bundles,
		reg:       reg,
		sup:       sup,
		mgr:       mgr,
	}
}

func (r *Reconciler) SetOnApplied(fn func(kernel.GatewayConfig)) {
	r.mu.Lock()
	r.onApplied = fn
	r.mu.Unlock()
}

// SetFaultHook injects an optional failure/delay in tests (A12-07 slow/failing replica).
func (r *Reconciler) SetFaultHook(fn func(ctx context.Context) error) {
	r.mu.Lock()
	r.faultHook = fn
	r.mu.Unlock()
}

func (r *Reconciler) MarkReady(ready bool) {
	r.ready.Store(ready)
}

func (r *Reconciler) IsReady() bool {
	return r.ready.Load()
}

func (r *Reconciler) Start(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 1 * time.Second
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = r.ReconcileOnce(ctx)
			}
		}
	}()
}

// ReconcileOnce pulls latest desired revision & approved ZIP packages, installs local Workers, and atomically reloads Snapshot.
func (r *Reconciler) ReconcileOnce(ctx context.Context) error {
	if r.store == nil || r.mgr == nil {
		return nil
	}
	desired, ok, err := r.store.GetDesiredRevision(ctx)
	if err != nil {
		r.recordErr(err.Error())
		return err
	}
	if !ok {
		r.ready.Store(true)
		return r.reportStatus(ctx, 0, "", r.mgr.Current().Version, true, "")
	}

	r.mu.Lock()
	faultFn := r.faultHook
	lastRev := r.lastRev
	r.mu.Unlock()

	curSnap := r.mgr.Current()
	if desired.Revision == lastRev && curSnap != nil && curSnap.Version == desired.Version {
		r.ready.Store(true)
		return r.reportStatus(ctx, desired.Revision, desired.Version, curSnap.Version, true, "")
	}

	if faultFn != nil {
		if ferr := faultFn(ctx); ferr != nil {
			r.recordErr(ferr.Error())
			activeVer := ""
			if curSnap != nil {
				activeVer = curSnap.Version
			}
			_ = r.reportStatus(ctx, desired.Revision, desired.Version, activeVer, false, ferr.Error())
			return ferr
		}
	}

	var cfg kernel.GatewayConfig
	if err := json.Unmarshal([]byte(desired.ConfigJSON), &cfg); err != nil {
		r.recordErr(err.Error())
		_ = r.reportStatus(ctx, desired.Revision, desired.Version, curSnap.Version, false, err.Error())
		return err
	}

	// Ensure all referenced Worker packages exist locally by pulling from shared StateStore.
	if err := r.ensurePackages(ctx, cfg); err != nil {
		r.recordErr(err.Error())
		_ = r.reportStatus(ctx, desired.Revision, desired.Version, curSnap.Version, false, err.Error())
		return err
	}

	if err := r.mgr.Reload(ctx, cfg, 2*time.Second); err != nil {
		r.recordErr(err.Error())
		_ = r.reportStatus(ctx, desired.Revision, desired.Version, curSnap.Version, false, err.Error())
		return err
	}

	r.mu.Lock()
	r.lastRev = desired.Revision
	r.lastErr = ""
	onApp := r.onApplied
	r.mu.Unlock()

	if onApp != nil {
		onApp(cfg)
	}
	r.ready.Store(true)
	return r.reportStatus(ctx, desired.Revision, desired.Version, r.mgr.Current().Version, true, "")
}

func (r *Reconciler) ensurePackages(ctx context.Context, cfg kernel.GatewayConfig) error {
	if r.bundles == nil {
		return nil
	}
	needed := make(map[string]kernel.ComponentInstanceConfig)
	for _, inst := range cfg.ComponentInstances {
		if inst.IsEnabled() {
			needed[inst.Type+"@"+inst.Version] = inst
		}
	}
	for _, p := range cfg.Pipelines {
		for _, inst := range p.Components {
			if inst.IsEnabled() {
				needed[inst.Type+"@"+inst.Version] = inst
			}
		}
	}

	for _, inst := range needed {
		// Built-in components require no bundle pull.
		if r.reg != nil {
			if d, ok := r.reg.Descriptor(inst.Type); ok && d.Source == "builtin" {
				continue
			}
		}
		if inst.Version == "" {
			// Check if any installed version exists locally.
			if r.reg != nil {
				if _, ok := r.reg.Descriptor(inst.Type); ok {
					continue
				}
			}
		} else if existing, ok := r.bundles.Get(inst.Type, inst.Version); ok && existing.Status == bundle.StatusInstalled {
			// Also sync latest approved DefaultConfigJSON if present in shared store without re-extracting ZIP.
			if art, found, aerr := r.store.GetArtifact(ctx, inst.Type, inst.Version); aerr == nil && found && art.DefaultConfigJSON != "" {
				var defCfg map[string]any
				if json.Unmarshal([]byte(art.DefaultConfigJSON), &defCfg) == nil {
					_, _ = r.bundles.SetDefaultConfig(recIDOrType(existing.ID, inst.Type), inst.Version, defCfg)
				}
			}
			continue
		}

		art, found, err := r.store.GetArtifact(ctx, inst.Type, inst.Version)
		if err != nil {
			return fmt.Errorf("fetch artifact %s@%s: %w", inst.Type, inst.Version, err)
		}
		if !found {
			if r.reg != nil {
				if _, ok := r.reg.DescriptorVersion(inst.Type, inst.Version); ok {
					continue
				}
			}
			return fmt.Errorf("required package artifact %s@%s not found in shared store", inst.Type, inst.Version)
		}
		if art.Status != string(bundle.StatusApproved) && art.Status != string(bundle.StatusInstalled) {
			return fmt.Errorf("artifact %s@%s is not approved (status=%s)", inst.Type, inst.Version, art.Status)
		}
		rec, err := r.bundles.UploadZIP(art.ZipBytes, "replica-sync")
		if err != nil {
			return err
		}
		if art.DefaultConfigJSON != "" {
			var defCfg map[string]any
			if err := json.Unmarshal([]byte(art.DefaultConfigJSON), &defCfg); err != nil {
				return fmt.Errorf("invalid synced default_config for %s@%s: %w", rec.ID, rec.Version, err)
			}
			if _, err := r.bundles.SetDefaultConfig(rec.ID, rec.Version, defCfg); err != nil {
				return err
			}
		}
		if _, err := r.bundles.Approve(rec.ID, rec.Version, art.ApprovedBy); err != nil {
			return err
		}
		if _, err := r.bundles.Install(ctx, rec.ID, rec.Version, "replica-sync"); err != nil {
			return err
		}
	}
	return nil
}

func recIDOrType(id, typ string) string {
	if id != "" {
		return id
	}
	return typ
}

func (r *Reconciler) recordErr(msg string) {
	r.mu.Lock()
	r.lastErr = msg
	r.mu.Unlock()
}

func (r *Reconciler) reportStatus(ctx context.Context, desRev int64, desVer, actVer string, ready bool, lastErr string) error {
	workers := 0
	if r.sup != nil {
		workers = len(r.sup.Statuses())
	}
	return r.store.ReportReplicaStatus(ctx, ReplicaStatus{
		ReplicaID:       r.replicaID,
		DesiredRevision: desRev,
		DesiredVersion:  desVer,
		ActiveVersion:   actVer,
		Ready:           ready,
		WorkerCount:     workers,
		LastError:       lastErr,
	})
}
