package main

import (
	sdk "llm-gateway/pkg/componentsdk"
)

// noopFieldMode controls compile-time Handler declaration mode for ablation benchmarks:
// "meta" (default, minimal projection), "body" (declares FieldLogicalRequestBody), or "legacy" (no declarations).
var noopFieldMode = "meta"

type noopBenchWorker struct {
	instanceID string
}

func (n *noopBenchWorker) Register(r sdk.Registrar) {
	switch noopFieldMode {
	case "legacy":
		r.OnRequestHeaders(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() })
		r.OnRequestReady(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() })
		r.BeforeUpstreamAttempt(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() })
		r.OnResponseHeaders(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() })
		r.OnRequestComplete(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() })
	case "body":
		r.OnRequestHeadersWith(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() })
		r.OnRequestReadyWith(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() }, sdk.WithFields(sdk.FieldLogicalModel, sdk.FieldLogicalRequestBody))
		r.BeforeUpstreamAttemptWith(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() }, sdk.WithFields(sdk.FieldLogicalModel, sdk.FieldTarget))
		r.OnResponseHeadersWith(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() })
		r.OnRequestCompleteWith(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() })
	default: // "meta": minimal projection without request body serialization
		r.OnRequestHeadersWith(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() })
		r.OnRequestReadyWith(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() }, sdk.WithFields(sdk.FieldLogicalModel))
		r.BeforeUpstreamAttemptWith(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() }, sdk.WithFields(sdk.FieldLogicalModel, sdk.FieldTarget))
		r.OnResponseHeadersWith(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() })
		r.OnRequestCompleteWith(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() })
	}
}

func main() {
	schema := map[string]any{
		"type":                 "object",
		"properties":           map[string]any{},
		"additionalProperties": false,
	}
	sdk.Serve(sdk.ComponentSpec{
		ID:          "noop_bench_worker",
		Version:     "1.0.0",
		Description: "Lightweight multi-hook Worker for IPC scaling, D70 projection & D71 framing benchmarking",
		Schema:      schema,
		Factory: func(instanceID string, _ map[string]any) (sdk.Component, error) {
			return &noopBenchWorker{instanceID: instanceID}, nil
		},
	})
}
