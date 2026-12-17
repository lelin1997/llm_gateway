package rollout

import "time"

type RolloutStatus string

const (
	StatusDraft      RolloutStatus = "draft"
	StatusRunning    RolloutStatus = "running"
	StatusPaused     RolloutStatus = "paused"
	StatusCompleted  RolloutStatus = "completed"
	StatusRolledBack RolloutStatus = "rolled_back"
)

// RolloutStep defines one progressive canary stage with soak time, minimum samples, and optional manual gate.
type RolloutStep struct {
	Percent     float64 `json:"percent"`      // 0..100 (supports 0.01% basis points)
	SoakSeconds int     `json:"soak_seconds"` // minimum soak duration before evaluating auto-promotion
	MinSamples  int64   `json:"min_samples"`  // minimum canary upstream attempts required in this step
	ManualGate  bool    `json:"manual_gate,omitempty"`
}

// GuardrailPolicy defines SLA & LLM safety thresholds comparing canary against baseline.
type GuardrailPolicy struct {
	MaxErrorRate           float64 `json:"max_error_rate,omitempty"`            // absolute canary error ratio 0..1 (e.g. 0.05 = 5%)
	MaxErrorRateMultiplier float64 `json:"max_error_rate_multiplier,omitempty"` // relative to baseline when baseline > 0 (e.g. 2.0x)
	MaxP99LatencyMs        float64 `json:"max_p99_latency_ms,omitempty"`        // approximate canary H06 P99 upper bound
	MaxAvgCompletionTokens float64 `json:"max_avg_completion_tokens,omitempty"` // LLM runaway token protection
	ConsecutiveFailures    int     `json:"consecutive_failures,omitempty"`      // breach cycles before auto-rollback (default 1)
}

type RolloutEvent struct {
	ID         string    `json:"id"`
	RolloutID  string    `json:"rollout_id"`
	Action     string    `json:"action"` // create | start | step_advance | pause | resume | promote | rollback | weight | guardrail_breach
	Actor      string    `json:"actor"`
	FromStep   int       `json:"from_step"`
	ToStep     int       `json:"to_step"`
	FromPct    float64   `json:"from_percent"`
	ToPct      float64   `json:"to_percent"`
	Reason     string    `json:"reason,omitempty"`
	ReplicaID  string    `json:"replica_id,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
}

type RolloutRecord struct {
	ID              string          `json:"id"`
	PipelineID      string          `json:"pipeline_id"`
	InstanceID      string          `json:"instance_id"`
	ComponentID     string          `json:"component_id"`
	RuleID          string          `json:"rule_id,omitempty"`
	SourceModel     string          `json:"source_model,omitempty"`
	ReleaseID       string          `json:"release_id,omitempty"`
	Status          RolloutStatus   `json:"status"`
	CurrentStep     int             `json:"current_step"`
	CurrentPercent  float64         `json:"current_percent"`
	Steps           []RolloutStep   `json:"steps"`
	Guardrails      GuardrailPolicy `json:"guardrails"`
	FailureStreak   int             `json:"failure_streak"`
	LastEvalSummary string          `json:"last_eval_summary,omitempty"`
	LastReason      string          `json:"last_reason,omitempty"`
	Revision        int64           `json:"revision"`
	StepStartedAt   time.Time       `json:"step_started_at"`
	CreatedBy       string          `json:"created_by,omitempty"`
	CreatedAt       time.Time       `json:"created_at"`
	UpdatedAt       time.Time       `json:"updated_at"`
}
