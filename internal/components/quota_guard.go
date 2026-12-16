package components

import (
	"context"
	"fmt"
	"time"

	"llm-gateway/internal/core"
	"llm-gateway/internal/kernel"
)

const QuotaGuardType = "quota_guard"

// QuotaGuard enforces shared atomic RPM, TPM reserve/settle, concurrency leases, channel RPM, and daily budget.
// It fails closed on quota exhaustion OR backing store failure.
type QuotaGuard struct {
	id                 string
	rpmLimit           int64
	tpmLimit           int64
	concurrencyLimit   int64
	channelRPMLimit    int64
	dailyBudgetMicro   int64
	leaseTTL           time.Duration
	defaultEstTokens   int64
	costPer1KMicroUSD  int64
	deps               kernel.ComponentDeps
}

func QuotaGuardDescriptor() core.ComponentDescriptor {
	return core.ComponentDescriptor{
		Type:           QuotaGuardType,
		Version:        "1.0.0",
		Description:    "Distributed atomic RPM, TPM reserve/settle, concurrency lease, and daily budget guard (fail-closed)",
		RequiresBefore: []string{RouterBasicType + "|" + RouterCatalogType},
		Schema: core.ConfigSchema{
			Fields: []core.FieldSchema{
				{Name: "rpm_limit", Type: core.FieldInt, Default: 60, Min: core.PtrFloat64(0), Max: core.PtrFloat64(10000000)},
				{Name: "tpm_limit", Type: core.FieldInt, Default: 100000, Min: core.PtrFloat64(0), Max: core.PtrFloat64(1000000000)},
				{Name: "concurrency_limit", Type: core.FieldInt, Default: 10, Min: core.PtrFloat64(0), Max: core.PtrFloat64(100000)},
				{Name: "channel_rpm_limit", Type: core.FieldInt, Default: 1000, Min: core.PtrFloat64(0), Max: core.PtrFloat64(10000000)},
				{Name: "daily_budget_usd", Type: core.FieldFloat, Default: 100.0, Min: core.PtrFloat64(0), Max: core.PtrFloat64(1000000)},
				{Name: "lease_ttl_ms", Type: core.FieldInt, Default: 30000, Min: core.PtrFloat64(50), Max: core.PtrFloat64(600000)},
				{Name: "default_estimated_tokens", Type: core.FieldInt, Default: 256, Min: core.PtrFloat64(1), Max: core.PtrFloat64(1000000)},
				{Name: "cost_per_1k_tokens_usd", Type: core.FieldFloat, Default: 0.002, Min: core.PtrFloat64(0), Max: core.PtrFloat64(1000)},
			},
		},
		MountedHooks: []core.HookID{
			core.H03BeforeUpstreamAttempt,
			core.H06OnUpstreamAttemptEnd,
			core.H10OnRequestComplete,
		},
	}
}

func NewQuotaGuard(id string, cfg map[string]any, deps kernel.ComponentDeps) (kernel.Component, error) {
	rpm, _ := cfg["rpm_limit"].(int)
	tpm, _ := cfg["tpm_limit"].(int)
	conc, _ := cfg["concurrency_limit"].(int)
	chRpm, _ := cfg["channel_rpm_limit"].(int)
	budgetUSD, _ := cfg["daily_budget_usd"].(float64)
	ttlMs, _ := cfg["lease_ttl_ms"].(int)
	defTok, _ := cfg["default_estimated_tokens"].(int)
	costPer1K, _ := cfg["cost_per_1k_tokens_usd"].(float64)

	return &QuotaGuard{
		id:                id,
		rpmLimit:          int64(rpm),
		tpmLimit:          int64(tpm),
		concurrencyLimit:  int64(conc),
		channelRPMLimit:   int64(chRpm),
		dailyBudgetMicro:  int64(budgetUSD * 1_000_000),
		leaseTTL:          time.Duration(ttlMs) * time.Millisecond,
		defaultEstTokens:  int64(defTok),
		costPer1KMicroUSD: int64(costPer1K * 1_000_000),
		deps:              deps,
	}, nil
}

func (q *QuotaGuard) Descriptor() core.ComponentDescriptor {
	return QuotaGuardDescriptor()
}

func (q *QuotaGuard) Register(r kernel.Registrar) {
	r.BeforeUpstreamAttempt(q.beforeAttempt)
	r.OnUpstreamAttemptEnd(q.onAttemptEnd)
	r.OnRequestComplete(q.onRequestComplete)
}

type quotaLeaseState struct {
	leaseID           string
	tenantID          string
	model             string
	channel           string
	reservedTokens    int64
	reservedCostMicro int64
	reservedAt        time.Time
	settled           bool
}

func (q *QuotaGuard) beforeAttempt(actx *kernel.AttemptContext) kernel.Action {
	target, ok := actx.Target()
	if !ok || target.Model == "" || target.Channel == "" {
		return kernel.Reject(core.NewError(core.CodeTargetMissing, core.SourceComponent, "quota_guard requires selected target (fail closed)", false))
	}
	if q.deps.Quota == nil {
		return kernel.Reject(core.NewError(core.CodeServiceUnavailable, core.SourceComponent, "quota service unavailable (fail closed)", false))
	}

	req := actx.Request().LogicalRequest()
	estTokens := q.defaultEstTokens
	if req != nil {
		charLen := 0
		for _, m := range req.Messages {
			charLen += len(fmt.Sprintf("%v", m.Content))
		}
		inEst := int64((charLen + 3) / 4)
		outEst := int64(req.MaxTokens)
		if outEst <= 0 {
			outEst = q.defaultEstTokens
		}
		estTokens = inEst + outEst
	}
	estCostMicro := (estTokens * q.costPer1KMicroUSD) / 1000
	if estTokens > 0 && q.costPer1KMicroUSD > 0 && estCostMicro == 0 {
		estCostMicro = 1
	}

	id := actx.Request().Identity()
	leaseID := fmt.Sprintf("%s:%d", actx.Request().RequestID(), actx.AttemptIndex())
	now := time.Now().UTC()

	err := q.deps.Quota.Reserve(actx.Request().Context(), core.QuotaReserveRequest{
		LeaseID:               leaseID,
		TenantID:              id.TenantID,
		Model:                 target.Model,
		Channel:               target.Channel,
		EstimatedTokens:       estTokens,
		EstimatedCostMicroUSD: estCostMicro,
		RPMLimit:              q.rpmLimit,
		TPMLimit:              q.tpmLimit,
		ConcurrencyLimit:      q.concurrencyLimit,
		ChannelRPMLimit:       q.channelRPMLimit,
		DailyBudgetMicroUSD:   q.dailyBudgetMicro,
		LeaseTTL:              q.leaseTTL,
	})
	if err != nil {
		if gwe, ok := err.(*core.GatewayError); ok {
			return kernel.Reject(gwe)
		}
		return kernel.Reject(core.NewError(core.CodeServiceUnavailable, core.SourceComponent, "quota reservation failed (fail closed)", false).WithCause(err))
	}

	st := actx.Request().ComponentState(q.id)
	st[fmt.Sprintf("lease_%d", actx.AttemptIndex())] = &quotaLeaseState{
		leaseID:           leaseID,
		tenantID:          id.TenantID,
		model:             target.Model,
		channel:           target.Channel,
		reservedTokens:    estTokens,
		reservedCostMicro: estCostMicro,
		reservedAt:        now,
	}
	st["last_lease_key"] = fmt.Sprintf("lease_%d", actx.AttemptIndex())

	actx.MarkQuotaReserved()
	return kernel.Continue()
}

func (q *QuotaGuard) onAttemptEnd(actx *kernel.AttemptContext) kernel.Action {
	if q.deps.Quota == nil {
		return kernel.Continue()
	}
	st := actx.Request().ComponentState(q.id)
	key := fmt.Sprintf("lease_%d", actx.AttemptIndex())
	ls, ok := st[key].(*quotaLeaseState)
	if !ok || ls == nil || ls.settled {
		return kernel.Continue()
	}

	u := actx.AttemptUsage()
	actualTokens := int64(u.TotalTokens)
	actualCostMicro := (actualTokens * q.costPer1KMicroUSD) / 1000
	uncertain := actx.Outcome() == core.AttemptCanceled ||
		(actx.SentToWire() && actx.Outcome() != core.AttemptSuccess && u.TotalTokens == 0 && actx.Error() != nil && actx.Error().Code == core.CodeUpstreamTimeout)
	if !actx.SentToWire() {
		// Attempt never left gateway -> safe to release full reservation.
		actualTokens = 0
		actualCostMicro = 0
		uncertain = false
	}

	_ = q.deps.Quota.Settle(context.Background(), core.QuotaSettleRequest{
		LeaseID:           ls.leaseID,
		TenantID:          ls.tenantID,
		Model:             ls.model,
		Channel:           ls.channel,
		ReservedTokens:    ls.reservedTokens,
		ActualTokens:      actualTokens,
		ReservedCostMicro: ls.reservedCostMicro,
		ActualCostMicro:   actualCostMicro,
		Uncertain:         uncertain,
		ReservedAt:        ls.reservedAt,
	})
	ls.settled = true
	return kernel.Continue()
}

func (q *QuotaGuard) onRequestComplete(rctx *kernel.RequestContext) kernel.Action {
	if q.deps.Quota == nil {
		return kernel.Continue()
	}
	st := rctx.ComponentState(q.id)
	for _, v := range st {
		if ls, ok := v.(*quotaLeaseState); ok && ls != nil && !ls.settled {
			_ = q.deps.Quota.ReleaseLease(context.Background(), ls.leaseID, ls.tenantID, ls.model)
			ls.settled = true
		}
	}
	return kernel.Continue()
}
