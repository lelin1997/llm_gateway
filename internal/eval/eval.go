package eval

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
)

// EvalCase defines a reproducible evaluation scenario.
type EvalCase struct {
	ID            string            `json:"id"`
	Category      string            `json:"category"`
	APIKey        string            `json:"-"`
	Headers       map[string]string `json:"headers,omitempty"`
	RequestBody   string            `json:"request_body"`
	ExpectedCode  int               `json:"expected_status"`
	ExpectedModel string            `json:"expected_model,omitempty"`
	MustContain   string            `json:"must_contain,omitempty"`
}

// EvalResult records deterministic execution trace and outcome for one case.
type EvalResult struct {
	ID            string                       `json:"id"`
	Category      string                       `json:"category"`
	Passed        bool                         `json:"passed"`
	Status        int                          `json:"status"`
	SelectedModel string                       `json:"selected_model,omitempty"`
	LatencyMs     float64                      `json:"latency_ms"`
	HookTrace     []kernel.HookExecutionRecord `json:"hook_trace,omitempty"`
	Error         string                       `json:"error,omitempty"`
}

// EvalReport summarizes an entire reproducible Eval run.
type EvalReport struct {
	SuiteName   string       `json:"suite_name"`
	GeneratedAt time.Time    `json:"generated_at"`
	Total       int          `json:"total"`
	Passed      int          `json:"passed"`
	Failed      int          `json:"failed"`
	PassRate    float64      `json:"pass_rate"`
	Results     []EvalResult `json:"results"`
}

// RunSuite executes all EvalCase items sequentially through kernel.Engine and collects structured results.
func RunSuite(ctx context.Context, suiteName string, eng *kernel.Engine, cases []EvalCase) EvalReport {
	report := EvalReport{
		SuiteName:   suiteName,
		GeneratedAt: time.Now().UTC(),
		Total:       len(cases),
		Results:     make([]EvalResult, 0, len(cases)),
	}

	for _, tc := range cases {
		start := time.Now()
		hdrs := make(http.Header)
		if tc.APIKey != "" {
			hdrs.Set("Authorization", "Bearer "+tc.APIKey)
		}
		for k, v := range tc.Headers {
			hdrs.Set(k, v)
		}
		sink := &evalSink{}
		rctx := eng.HandleChatCompletion(ctx, hdrs, strings.NewReader(tc.RequestBody), sink)
		lat := float64(time.Since(start).Microseconds()) / 1000.0

		res := EvalResult{
			ID:        tc.ID,
			Category:  tc.Category,
			Status:    sink.status,
			LatencyMs: lat,
		}
		bodyStr := sink.body.String()
		if rctx != nil {
			res.HookTrace = rctx.HookTrace()
			if lr := rctx.LogicalRequest(); lr != nil {
				res.SelectedModel = lr.Model
			}
			// Extract response model if JSON returned
			var respObj struct {
				Model string `json:"model"`
			}
			if json.Unmarshal([]byte(bodyStr), &respObj) == nil && respObj.Model != "" {
				res.SelectedModel = respObj.Model
			}
		}

		passed := true
		if sink.status != tc.ExpectedCode {
			passed = false
			res.Error = "status mismatch"
		}
		if passed && tc.ExpectedModel != "" && res.SelectedModel != tc.ExpectedModel {
			passed = false
			res.Error = "model mismatch: got " + res.SelectedModel + " want " + tc.ExpectedModel
		}
		if passed && tc.MustContain != "" && !strings.Contains(bodyStr, tc.MustContain) {
			passed = false
			res.Error = "body missing expected substring"
		}

		res.Passed = passed
		if passed {
			report.Passed++
		} else {
			report.Failed++
		}
		report.Results = append(report.Results, res)
	}

	if report.Total > 0 {
		report.PassRate = float64(report.Passed) / float64(report.Total)
	}
	return report
}

type evalSink struct {
	status int
	body   bytes.Buffer
}

func (s *evalSink) WriteHeaders(status int, _ http.Header) { s.status = status }
func (s *evalSink) WriteChunk(b []byte) error            { s.body.Write(b); return nil }
func (s *evalSink) Flush()                               {}

// Ensure unused core import doesn't break if extended.
var _ = core.CodeInternalError
