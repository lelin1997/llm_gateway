package main

import (
	sdk "llm-gateway/pkg/componentsdk"
)

type noopBenchWorker struct {
	instanceID string
}

func (n *noopBenchWorker) Register(r sdk.Registrar) {
	r.OnRequestHeaders(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() })
	r.OnRequestReady(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() })
	r.BeforeUpstreamAttempt(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() })
	r.OnResponseHeaders(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() })
	r.OnRequestComplete(func(_ *sdk.HookContext) sdk.Action { return sdk.Continue() })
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
		Description: "Lightweight multi-hook Worker for IPC scaling & latency benchmarking",
		Schema:      schema,
		Factory: func(instanceID string, _ map[string]any) (sdk.Component, error) {
			return &noopBenchWorker{instanceID: instanceID}, nil
		},
	})
}
