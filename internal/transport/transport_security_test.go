package transport_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"

	"github.com/lelin1997/llm_gateway/internal/core"
	"github.com/lelin1997/llm_gateway/internal/crypto"
	"github.com/lelin1997/llm_gateway/internal/transport"
)

func TestTransportCrossTenantCredentialIsolationAndSSRFHardening(t *testing.T) {
	creds, err := crypto.NewEncryptedCredentialStore(make([]byte, 32))
	if err != nil {
		t.Fatalf("NewEncryptedCredentialStore: %v", err)
	}
	_ = creds.SetForTenant("tenant-a", "cred-a", "sk-secret-a")
	_ = creds.SetForTenant("*", "cred-shared", "sk-secret-shared")

	tr := transport.NewSafeTransport(creds, transport.Config{})

	var gotHeader string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeader = r.Header.Get("X-Custom-Key")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	// 1. Cross-tenant credential access via Dispatch MUST be rejected with CodePolicyViolation
	reqCross := &core.UpstreamRequest{
		Method:  http.MethodPost,
		URL:     srv.URL + "/v1/chat/completions",
		Headers: http.Header{"Content-Type": []string{"application/json"}},
		Body:    []byte(`{}`),
		Target: core.Target{
			EndpointURL:            srv.URL,
			AllowPrivateAuthorized: true,
			CredentialRef:          "cred-a",
			AuthHeader:             "X-Custom-Key",
		},
	}
	sealedCross, err := tr.Seal(reqCross)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	_, dispErr := tr.Dispatch(transport.ContextWithTenant(context.Background(), "tenant-b"), sealedCross, reqCross)
	if gwe, ok := dispErr.(*core.GatewayError); !ok || gwe.Code != core.CodePolicyViolation {
		t.Fatalf("expected CodePolicyViolation on cross-tenant dispatch, got %v", dispErr)
	}
	if gotHeader != "" {
		t.Fatalf("upstream must not have been reached on cross-tenant denial")
	}

	// 2. Cross-tenant credential access via AuxClient.Do MUST also be rejected
	_, _, auxErr := tr.Do(context.Background(), core.AuxiliaryHTTPRequest{
		TenantID:               "tenant-b",
		Method:                 http.MethodPost,
		URL:                    srv.URL + "/check",
		CredentialRef:          "cred-a",
		AllowPrivateAuthorized: true,
	})
	if gwe, ok := auxErr.(*core.GatewayError); !ok || gwe.Code != core.CodePolicyViolation {
		t.Fatalf("expected CodePolicyViolation on cross-tenant AuxClient.Do, got %v", auxErr)
	}

	// 3. Same-tenant and platform "*" credentials MUST succeed
	sealedOwn, _ := tr.Seal(reqCross)
	respOwn, err := tr.Dispatch(transport.ContextWithTenant(context.Background(), "tenant-a"), sealedOwn, reqCross)
	if err != nil {
		t.Fatalf("same-tenant dispatch failed: %v", err)
	}
	respOwn.Body.Close()
	if gotHeader != "sk-secret-a" {
		t.Fatalf("expected injected X-Custom-Key sk-secret-a, got %q", gotHeader)
	}

	reqShared := &core.UpstreamRequest{
		Method:  http.MethodPost,
		URL:     srv.URL + "/v1/chat/completions",
		Headers: http.Header{"Content-Type": []string{"application/json"}},
		Body:    []byte(`{}`),
		Target: core.Target{
			EndpointURL:            srv.URL,
			AllowPrivateAuthorized: true,
			CredentialRef:          "cred-shared",
			AuthHeader:             "X-Custom-Key",
		},
	}
	sealedShared, _ := tr.Seal(reqShared)
	respShared, err := tr.Dispatch(transport.ContextWithTenant(context.Background(), "tenant-b"), sealedShared, reqShared)
	if err != nil {
		t.Fatalf("shared '*' credential dispatch failed: %v", err)
	}
	respShared.Body.Close()
	if gotHeader != "sk-secret-shared" {
		t.Fatalf("expected sk-secret-shared, got %q", gotHeader)
	}

	// 4. Cross-host redirect MUST strip custom AuthHeader
	var redirCustomHeader string
	finalSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirCustomHeader = r.Header.Get("X-Custom-Key")
		w.WriteHeader(http.StatusOK)
	}))
	defer finalSrv.Close()

	bounceSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, finalSrv.URL+"/landed", http.StatusFound)
	}))
	defer bounceSrv.Close()

	reqRedir := &core.UpstreamRequest{
		Method:  http.MethodPost,
		URL:     bounceSrv.URL + "/start",
		Headers: http.Header{"Content-Type": []string{"application/json"}},
		Body:    []byte(`{}`),
		Target: core.Target{
			EndpointURL:            bounceSrv.URL,
			AllowPrivateAuthorized: true,
			CredentialRef:          "cred-a",
			AuthHeader:             "X-Custom-Key",
		},
	}
	sealedRedir, _ := tr.Seal(reqRedir)
	respRedir, err := tr.Dispatch(transport.ContextWithTenant(context.Background(), "tenant-a"), sealedRedir, reqRedir)
	if err != nil {
		t.Fatalf("redirect test failed unexpectedly: %v", err)
	}
	respRedir.Body.Close()
	if redirCustomHeader != "" {
		t.Fatalf("expected custom AuthHeader stripped on cross-host redirect, got %q", redirCustomHeader)
	}

	// 5. Plaintext http:// to public IP MUST be blocked with CodeSSRFBlocked
	reqPlain := &core.UpstreamRequest{
		Method:  http.MethodPost,
		URL:     "http://1.1.1.1/v1/chat/completions",
		Headers: http.Header{"Content-Type": []string{"application/json"}},
		Body:    []byte(`{}`),
		Target:  core.Target{EndpointURL: "http://1.1.1.1", AllowPrivateAuthorized: false},
	}
	sealedPlain, _ := tr.Seal(reqPlain)
	_, plainErr := tr.Dispatch(context.Background(), sealedPlain, reqPlain)
	if gwe, ok := plainErr.(*core.GatewayError); !ok || gwe.Code != core.CodeSSRFBlocked {
		t.Fatalf("expected CodeSSRFBlocked for plaintext public HTTP, got %v", plainErr)
	}

	// 6. AllowedPrivateCIDRs restricts AllowPrivateAuthorized=true scope
	restrictedTr := transport.NewSafeTransport(creds, transport.Config{
		AllowedPrivateCIDRs: []netip.Prefix{netip.MustParsePrefix("10.20.0.0/16")},
	})
	reqLoop := &core.UpstreamRequest{
		Method:  http.MethodGet,
		URL:     srv.URL,
		Headers: make(http.Header),
		Target:  core.Target{EndpointURL: srv.URL, AllowPrivateAuthorized: true},
	}
	sealedLoop, _ := restrictedTr.Seal(reqLoop)
	_, loopErr := restrictedTr.Dispatch(context.Background(), sealedLoop, reqLoop)
	if gwe, ok := loopErr.(*core.GatewayError); !ok || gwe.Code != core.CodeSSRFBlocked {
		t.Fatalf("expected CodeSSRFBlocked for loopback outside AllowedPrivateCIDRs, got %v", loopErr)
	}
}
