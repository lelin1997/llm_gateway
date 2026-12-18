package worker

import (
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/kernel"
	sdk "github.com/lelin1997/llm_gateway/pkg/componentsdk"
)

func TestHandlerFieldProjectionA13_04(t *testing.T) {
	// 1. Unknown required field rejected
	if _, _, err := verifyHandshakeAgainstSpec(sdk.HandshakeResp{
		ProtocolVersion: sdk.SDKProtocolVersion,
		Hooks:           []sdk.HookID{sdk.H02OnRequestReady},
		HandlerSpecs: []sdk.HandlerFieldDecl{
			{Hook: sdk.H02OnRequestReady, RequiredFields: []sdk.FieldID{"nonexistent_field"}},
		},
	}, WorkerSpec{}); err == nil {
		t.Fatal("expected unknown required field to be rejected")
	}

	// 2. Hook-illegal required field rejected (FieldAttemptOutcome is illegal on H02)
	if _, _, err := verifyHandshakeAgainstSpec(sdk.HandshakeResp{
		ProtocolVersion: sdk.SDKProtocolVersion,
		Hooks:           []sdk.HookID{sdk.H02OnRequestReady},
		HandlerSpecs: []sdk.HandlerFieldDecl{
			{Hook: sdk.H02OnRequestReady, RequiredFields: []sdk.FieldID{sdk.FieldAttemptOutcome}},
		},
	}, WorkerSpec{}); err == nil {
		t.Fatal("expected hook-illegal required field on H02 to be rejected")
	}

	// 3. Manifest AllowedFields denies required field -> rejected at compile/handshake time
	if _, _, err := verifyHandshakeAgainstSpec(sdk.HandshakeResp{
		ProtocolVersion: sdk.SDKProtocolVersion,
		Hooks:           []sdk.HookID{sdk.H02OnRequestReady},
		HandlerSpecs: []sdk.HandlerFieldDecl{
			{Hook: sdk.H02OnRequestReady, RequiredFields: []sdk.FieldID{sdk.FieldLogicalRequestBody}},
		},
	}, WorkerSpec{
		AllowedFields: map[core.HookID][]sdk.FieldID{
			core.H02OnRequestReady: {sdk.FieldLogicalModel},
		},
	}); err == nil {
		t.Fatal("expected manifest-disallowed required field to be rejected")
	}

	// 4. Optional field disallowed by manifest -> allowed, bit stripped gracefully
	masks, usedLegacy, err := verifyHandshakeAgainstSpec(sdk.HandshakeResp{
		ProtocolVersion: sdk.SDKProtocolVersion,
		Hooks:           []sdk.HookID{sdk.H02OnRequestReady},
		HandlerSpecs: []sdk.HandlerFieldDecl{
			{
				Hook:           sdk.H02OnRequestReady,
				RequiredFields: []sdk.FieldID{sdk.FieldLogicalModel},
				OptionalFields: []sdk.FieldID{sdk.FieldLogicalRequestBody},
			},
		},
	}, WorkerSpec{
		AllowedFields: map[core.HookID][]sdk.FieldID{
			core.H02OnRequestReady: {sdk.FieldLogicalModel},
		},
	})
	if err != nil {
		t.Fatalf("optional field stripped cleanly should pass: %v", err)
	}
	if usedLegacy {
		t.Fatal("explicit HandlerSpecs should not be marked legacy")
	}
	m := masks[core.H02OnRequestReady]
	if !m.Has(sdk.FieldLogicalModel) || m.Has(sdk.FieldLogicalRequestBody) {
		t.Fatalf("unexpected compiled mask: %b", m)
	}

	// 5. Legacy worker without HandlerSpecs -> falls back to LegacyHookMask & sets usedLegacy
	legMasks, usedLegacy, err := verifyHandshakeAgainstSpec(sdk.HandshakeResp{
		ProtocolVersion: sdk.SDKProtocolVersion,
		Hooks:           []sdk.HookID{sdk.H02OnRequestReady},
	}, WorkerSpec{})
	if err != nil || !usedLegacy || !legMasks[core.H02OnRequestReady].Has(sdk.FieldLogicalRequestBody) {
		t.Fatalf("legacy fallback mismatch: usedLegacy=%v mask=%b err=%v", usedLegacy, legMasks[core.H02OnRequestReady], err)
	}

	// 6. Wire-level byte inspection over IPC: metadata-only vs body-declared handler
	captureFrameBytes := func(hooks []sdk.HandlerFieldDecl) (reqPayload []byte, ssePayload []byte) {
		c1, c2 := net.Pipe()
		defer c1.Close()
		defer c2.Close()

		var frames [][]byte
		done := make(chan struct{})
		go func() {
			defer close(done)
			for i := 0; i < 2; i++ {
				f, rerr := sdk.ReadFrame(c2)
				if rerr != nil {
					return
				}
				frames = append(frames, append([]byte(nil), f.Payload...))
				respB, _ := sdk.MarshalPayload(sdk.InvokeHookResp{Action: sdk.Continue()})
				_ = sdk.WriteFrame(c2, sdk.Frame{Type: sdk.FrameHookResp, CallID: f.CallID, Payload: respB})
			}
		}()

		cl := NewIPCClient(c1, nil, ServiceDeps{}, 8)
		defer cl.Close()

		hsMasks, _, err := verifyHandshakeAgainstSpec(sdk.HandshakeResp{
			ProtocolVersion: sdk.SDKProtocolVersion,
			Hooks:           []sdk.HookID{sdk.H02OnRequestReady, sdk.H08OnResponseData},
			HandlerSpecs:    hooks,
		}, WorkerSpec{})
		if err != nil {
			t.Fatalf("verifyHandshakeAgainstSpec: %v", err)
		}

		mw := &ManagedWorker{
			spec:       WorkerSpec{ComponentID: "proj-test", Version: "1.0.0"},
			client:     cl,
			fieldMasks: hsMasks,
		}
		handle := &InstanceHandle{
			worker:     mw,
			instanceID: "inst-1",
			generation: 1,
		}
		wc := NewWorkerComponent("inst-1", mw.spec, nil, core.ComponentDescriptor{Type: "proj-test"}, nil)
		wc.handle = handle

		lr := &core.LogicalRequest{
			Model:       "gpt-meta",
			Stream:      true,
			Temperature: ptrFloat64(0.2),
			Messages: []core.Message{
				{Role: "user", Content: "SUPER_SECRET_USER_PROMPT_SHOULD_NOT_LEAK"},
			},
		}
		rctx := kernel.NewTestRequestContext(context.Background(), "req-p1", "pipe-p1", core.Identity{TenantID: "t1"}, http.Header{"Authorization": {"Bearer secret"}, "X-Trace-Id": {"tr-99"}}, lr)
		if act := wc.invokeReq(rctx, core.H02OnRequestReady); act.Kind != kernel.ActionContinue {
			t.Fatalf("invokeReq failed: %+v", act)
		}

		sctx := kernel.NewTestStreamContext(rctx, http.StatusOK, http.Header{})
		ev := &core.StreamEvent{
			EventType: "delta",
			Content:   "delta-text",
			RawData:   []byte("RAW_SSE_PAYLOAD_BYTES"),
		}
		if _, act := wc.invokeStreamData(sctx, core.H08OnResponseData, ev); act.Kind != kernel.ActionContinue {
			t.Fatalf("invokeStreamData failed: %+v", act)
		}

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for captured frames")
		}
		if len(frames) != 2 {
			t.Fatalf("expected 2 captured frames, got %d", len(frames))
		}
		return frames[0], frames[1]
	}

	metaReqFrame, metaSSEFrame := captureFrameBytes([]sdk.HandlerFieldDecl{
		{Hook: sdk.H02OnRequestReady, RequiredFields: []sdk.FieldID{sdk.FieldLogicalModel}},
		{Hook: sdk.H08OnResponseData, RequiredFields: []sdk.FieldID{sdk.FieldResponseEventMeta}},
	})
	if !strings.Contains(string(metaReqFrame), `"logical_model":"gpt-meta"`) {
		t.Fatalf("expected logical_model in metadata-only frame: %s", string(metaReqFrame))
	}
	if strings.Contains(string(metaReqFrame), "SUPER_SECRET_USER_PROMPT") {
		t.Fatalf("metadata-only H02 frame must NOT contain request body/messages! got: %s", string(metaReqFrame))
	}
	if !strings.Contains(string(metaSSEFrame), `"content":"delta-text"`) {
		t.Fatalf("expected content in meta-only SSE frame: %s", string(metaSSEFrame))
	}
	if strings.Contains(string(metaSSEFrame), `"raw_data"`) {
		t.Fatalf("meta-only H08 frame must NOT contain raw_data field! got: %s", string(metaSSEFrame))
	}

	fullReqFrame, fullSSEFrame := captureFrameBytes([]sdk.HandlerFieldDecl{
		{Hook: sdk.H02OnRequestReady, RequiredFields: []sdk.FieldID{sdk.FieldLogicalModel, sdk.FieldLogicalRequestBody}},
		{Hook: sdk.H08OnResponseData, RequiredFields: []sdk.FieldID{sdk.FieldResponseEventMeta, sdk.FieldResponseEventRaw}},
	})
	if !strings.Contains(string(fullReqFrame), "SUPER_SECRET_USER_PROMPT") {
		t.Fatalf("full-body H02 frame must contain request body: %s", string(fullReqFrame))
	}
	if !strings.Contains(string(fullSSEFrame), `"raw_data"`) {
		t.Fatalf("raw-declared H08 frame must contain raw_data: %s", string(fullSSEFrame))
	}
}

func ptrFloat64(v float64) *float64 { return &v }

func TestV2HybridBinaryFramingAndFaultInjectionA13_05(t *testing.T) {
	// Construct binary payload containing EVERY possible byte 0x00..0xff (strict non-UTF-8 + NUL bytes)
	rawBin := make([]byte, 32*1024)
	for i := range rawBin {
		rawBin[i] = byte(i % 256)
	}

	// 1. Verify InvokeHookReq v2 round-trip (NativeRequest.Body & StreamEvent.RawData + LogicalRequest)
	req := sdk.InvokeHookReq{
		CallID:     42,
		Hook:       sdk.H11OnUpstreamRequestReady,
		InstanceID: "inst-bin",
		Generation: 2,
		RequestID:  "req-bin-1",
		NativeRequest: &sdk.NativeRequestView{
			Method: "POST",
			URL:    "https://example.test/v1",
			Body:   rawBin,
		},
		UpstreamEvent: &sdk.StreamEvent{
			EventType: "delta",
			Content:   "hi",
			RawData:   append([]byte{0x00, 0xff, 0x80, 0xfe}, rawBin[:128]...),
		},
	}
	wireBytes, err := sdk.EncodeInvokeHookReq(sdk.WireVersion2, req)
	if err != nil {
		t.Fatalf("EncodeInvokeHookReq v2: %v", err)
	}
	// Assert zero Base64 inflation: raw wire payload size is barely larger than raw binary size
	maxExpected := len(rawBin) + 128 + 4 + 512
	if len(wireBytes) >= maxExpected {
		t.Fatalf("expected compact v2 raw binary encoding (< %d bytes), got %d", maxExpected, len(wireBytes))
	}
	decReq, err := sdk.DecodeInvokeHookReq(sdk.WireVersion2, wireBytes)
	if err != nil {
		t.Fatalf("DecodeInvokeHookReq v2: %v", err)
	}
	if !bytes.Equal(decReq.NativeRequest.Body, rawBin) {
		t.Fatalf("decoded NativeRequest.Body mismatch: len=%d want=%d", len(decReq.NativeRequest.Body), len(rawBin))
	}
	if !bytes.Equal(decReq.UpstreamEvent.RawData, req.UpstreamEvent.RawData) {
		t.Fatalf("decoded UpstreamEvent.RawData mismatch")
	}

	// 2. Verify InvokeHookResp v2 round-trip (Patch.NativeBody + Patch.LogicalRequest)
	resp := sdk.InvokeHookResp{
		Action: sdk.Continue(),
		Patch: &sdk.HookPatch{
			LogicalRequest: &sdk.LogicalRequest{Model: "gpt-rewritten", Messages: []sdk.Message{{Role: "user", Content: "m"}}},
			NativeBody:     rawBin,
		},
	}
	respWire, err := sdk.EncodeInvokeHookResp(sdk.WireVersion2, resp)
	if err != nil {
		t.Fatalf("EncodeInvokeHookResp v2: %v", err)
	}
	if len(respWire) >= len(rawBin)+512 {
		t.Fatalf("expected compact v2 InvokeHookResp without Base64 inflation, got %d", len(respWire))
	}
	decResp, err := sdk.DecodeInvokeHookResp(sdk.WireVersion2, respWire)
	if err != nil {
		t.Fatalf("DecodeInvokeHookResp v2: %v", err)
	}
	if !bytes.Equal(decResp.Patch.NativeBody, rawBin) || decResp.Patch.LogicalRequest.Model != "gpt-rewritten" {
		t.Fatalf("decoded InvokeHookResp patch mismatch")
	}

	// 3. Verify ServiceCallReq / ServiceCallResp v2 round-trip (Reverse RPC Body zero Base64)
	sreqWire, err := sdk.EncodeServiceCallReq(sdk.WireVersion2, sdk.ServiceCallReq{
		Service: "approved_detector_call", InstanceID: "sg-1", RequestID: "req-bin-1", Body: rawBin,
	})
	if err != nil || len(sreqWire) >= len(rawBin)+512 {
		t.Fatalf("EncodeServiceCallReq v2 issue: len=%d err=%v", len(sreqWire), err)
	}
	sreqDec, err := sdk.DecodeServiceCallReq(sdk.WireVersion2, sreqWire)
	if err != nil || !bytes.Equal(sreqDec.Body, rawBin) {
		t.Fatalf("DecodeServiceCallReq v2 mismatch: err=%v", err)
	}
	srespWire, err := sdk.EncodeServiceCallResp(sdk.WireVersion2, sdk.ServiceCallResp{OK: true, StatusCode: 200, Body: rawBin[:2048]})
	if err != nil {
		t.Fatalf("EncodeServiceCallResp v2: %v", err)
	}
	srespDec, err := sdk.DecodeServiceCallResp(sdk.WireVersion2, srespWire)
	if err != nil || !bytes.Equal(srespDec.Body, rawBin[:2048]) {
		t.Fatalf("DecodeServiceCallResp v2 mismatch: err=%v", err)
	}

	// 4. Malformed / fuzzed v2 fault injection cases (all MUST fail cleanly without panic!)
	if _, _, err := sdk.DecodeV2Payload([]byte{1, 2, 3}); err == nil {
		t.Fatal("expected <4B truncated payload error")
	}
	zeroMeta := []byte{0, 0, 0, 0, '{', '}'}
	if _, _, err := sdk.DecodeV2Payload(zeroMeta); err == nil {
		t.Fatal("expected zero metadataLen error")
	}
	tooLargeMeta := make([]byte, 8)
	binary.BigEndian.PutUint32(tooLargeMeta[:4], 100)
	if _, _, err := sdk.DecodeV2Payload(tooLargeMeta); err == nil {
		t.Fatal("expected oversized metadataLen error")
	}
	// Truncated segment
	if _, err := sdk.SliceV2Segments([]byte("abc"), []sdk.BinarySegmentDesc{{Kind: sdk.SegNativeBody, Length: 10}}); err == nil {
		t.Fatal("expected truncated segment error")
	}
	// Trailing garbage bytes beyond segment sum
	if _, err := sdk.SliceV2Segments([]byte("abcdef"), []sdk.BinarySegmentDesc{{Kind: sdk.SegNativeBody, Length: 3}}); err == nil {
		t.Fatal("expected trailing garbage bytes error")
	}
	// Overflow uint32 segment sum
	if _, err := sdk.SliceV2Segments([]byte("abc"), []sdk.BinarySegmentDesc{
		{Kind: sdk.SegLogicalBody, Length: ^uint32(0)},
		{Kind: sdk.SegNativeBody, Length: 10},
	}); err == nil {
		t.Fatal("expected segment sum overflow error")
	}
	// Unknown segment kind
	if _, err := sdk.SliceV2Segments([]byte("abc"), []sdk.BinarySegmentDesc{{Kind: "evil_kind", Length: 3}}); err == nil {
		t.Fatal("expected unknown segment kind error")
	}
	// Duplicate segment kind
	if _, err := sdk.SliceV2Segments([]byte("abcdef"), []sdk.BinarySegmentDesc{
		{Kind: sdk.SegNativeBody, Length: 3},
		{Kind: sdk.SegNativeBody, Length: 3},
	}); err == nil {
		t.Fatal("expected duplicate segment kind error")
	}
	// Over 4MiB payload
	oversized := make([]byte, sdk.MaxFramePayloadBytes+1)
	if _, _, err := sdk.DecodeV2Payload(oversized); err == nil {
		t.Fatal("expected >4MiB v2 payload error")
	}
	// ReadFrame rejects unknown wire version 9
	var hdrBad bytes.Buffer
	_, _ = hdrBad.Write([]byte{'L', 'G', 9, byte(sdk.FrameHookReq), 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0})
	if _, err := sdk.ReadFrame(&hdrBad); err == nil {
		t.Fatal("expected invalid wire version 9 rejection")
	}
}

func TestRequestEncodeCacheReuseInvalidationAndIsolationA13_06(t *testing.T) {
	largeBody := strings.Repeat("token-reuse-chunk-", 4000)
	lr := &core.LogicalRequest{
		Model:    "gpt-cache",
		Messages: []core.Message{{Role: "user", Content: largeBody}},
	}
	rctx := kernel.NewTestRequestContext(context.Background(), "req-cache-1", "p1", core.Identity{TenantID: "tenant-A"}, http.Header{}, lr)

	// Run 4 sequential v2 body-reading Worker invocations over net.Pipe with Mock v2 Server
	sendHook := func(rc *kernel.RequestContext, expectedModel string) []byte {
		c1, c2 := net.Pipe()
		defer c1.Close()
		defer c2.Close()

		var captured []byte
		done := make(chan error, 1)
		go func() {
			f, err := sdk.ReadFrame(c2)
			if err != nil {
				done <- err
				return
			}
			captured = append([]byte(nil), f.Payload...)
			dreq, derr := sdk.DecodeInvokeHookReq(f.Version, f.Payload)
			if derr != nil {
				done <- derr
				return
			}
			if dreq.LogicalRequest == nil || dreq.LogicalRequest.Model != expectedModel {
				done <- context.DeadlineExceeded
				return
			}
			respB, _ := sdk.EncodeInvokeHookResp(sdk.WireVersion2, sdk.InvokeHookResp{Action: sdk.Continue()})
			_ = sdk.WriteFrame(c2, sdk.Frame{Type: sdk.FrameHookResp, Version: sdk.WireVersion2, CallID: f.CallID, Payload: respB})
			done <- nil
		}()

		cl := NewIPCClient(c1, nil, ServiceDeps{}, 8)
		cl.SetWireVersion(sdk.WireVersion2)
		defer cl.Close()

		hsMasks, _, err := verifyHandshakeAgainstSpec(sdk.HandshakeResp{
			ProtocolVersion: sdk.SDKProtocolV2,
			Hooks:           []sdk.HookID{sdk.H02OnRequestReady},
			HandlerSpecs: []sdk.HandlerFieldDecl{
				{Hook: sdk.H02OnRequestReady, RequiredFields: []sdk.FieldID{sdk.FieldLogicalModel, sdk.FieldLogicalRequestBody}},
			},
		}, WorkerSpec{})
		if err != nil {
			t.Fatalf("verifyHandshakeAgainstSpec: %v", err)
		}

		mw := &ManagedWorker{
			spec:       WorkerSpec{ComponentID: "cache-test", Version: "1.0.0"},
			client:     cl,
			fieldMasks: hsMasks,
		}
		handle := &InstanceHandle{worker: mw, instanceID: "inst-c", generation: 1}
		wc := NewWorkerComponent("inst-c", mw.spec, nil, core.ComponentDescriptor{Type: "cache-test"}, nil)
		wc.handle = handle

		if act := wc.invokeReq(rc, core.H02OnRequestReady); act.Kind != kernel.ActionContinue {
			t.Fatalf("invokeReq failed: %+v", act)
		}
		if err := <-done; err != nil {
			t.Fatalf("server decode/assert failed: %v", err)
		}
		return captured
	}

	for i := 0; i < 4; i++ {
		sendHook(rctx, "gpt-cache")
	}
	st1 := rctx.EncodeStats()
	if st1.MarshalCount != 1 || st1.CacheHits != 3 {
		t.Fatalf("4 readers expected MarshalCount=1 CacheHits=3, got %+v", st1)
	}

	// Mutate content via SetLogicalRequest (in H02) -> ContentRevision bumps -> old cache MUST NOT be served!
	// Use TestSetLogicalRequest via NewTestRequestContext swap helper: call SetLogicalRequest under simulated H02
	rctx.SetCurrentHookForTest(core.H02OnRequestReady)
	if gerr := rctx.SetLogicalRequest(&core.LogicalRequest{
		Model:    "gpt-cache-v2",
		Messages: []core.Message{{Role: "user", Content: "UPDATED_PROMPT"}},
	}); gerr != nil {
		t.Fatalf("SetLogicalRequest: %v", gerr)
	}
	capUpdated := sendHook(rctx, "gpt-cache-v2")
	if !strings.Contains(string(capUpdated), "UPDATED_PROMPT") {
		t.Fatalf("expected updated prompt after SetLogicalRequest cache invalidation")
	}
	st2 := rctx.EncodeStats()
	if st2.MarshalCount != 2 || st2.CacheHits != 3 {
		t.Fatalf("after mutation expected MarshalCount=2 CacheHits=3, got %+v", st2)
	}

	// ClearEncodeCache releases active bytes immediately
	rctx.ClearEncodeCache()
	if st3 := rctx.EncodeStats(); st3.ActiveBytes != 0 {
		t.Fatalf("expected ActiveBytes=0 after ClearEncodeCache, got %d", st3.ActiveBytes)
	}

	// Multi-tenant isolation under -race
	rA := kernel.NewTestRequestContext(context.Background(), "req-A", "p1", core.Identity{TenantID: "tenant-A"}, http.Header{}, &core.LogicalRequest{
		Model: "model-A", Messages: []core.Message{{Role: "user", Content: "TENANT_A_SECRET"}},
	})
	rB := kernel.NewTestRequestContext(context.Background(), "req-B", "p1", core.Identity{TenantID: "tenant-B"}, http.Header{}, &core.LogicalRequest{
		Model: "model-B", Messages: []core.Message{{Role: "user", Content: "TENANT_B_SECRET"}},
	})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 4; i++ {
			b := sendHook(rA, "model-A")
			if strings.Contains(string(b), "TENANT_B_SECRET") {
				t.Errorf("tenant A leaked tenant B data")
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 4; i++ {
			b := sendHook(rB, "model-B")
			if strings.Contains(string(b), "TENANT_A_SECRET") {
				t.Errorf("tenant B leaked tenant A data")
			}
		}
	}()
	wg.Wait()
}
