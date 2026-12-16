package crypto_test

import (
	"crypto/rand"
	"encoding/hex"
	"strings"
	"testing"

	"llm-gateway/internal/core"
	"llm-gateway/internal/crypto"
)

func TestEncryptedCredentialStoreRoundTripAndTenantIsolation(t *testing.T) {
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	t.Setenv("GATEWAY_MASTER_KEY", hex.EncodeToString(key))

	store, err := crypto.NewEncryptedCredentialStoreFromEnv()
	if err != nil {
		t.Fatalf("NewEncryptedCredentialStoreFromEnv: %v", err)
	}

	secret := "sk-live-super-secret-value-123"
	if err := store.SetForTenant("tenant-a", "cred-a", secret); err != nil {
		t.Fatalf("SetForTenant: %v", err)
	}

	ctHex, ok := store.CiphertextHex("cred-a")
	if !ok || strings.Contains(ctHex, secret) {
		t.Fatalf("expected encrypted ciphertext without plaintext")
	}

	got, err := store.Resolve("cred-a")
	if err != nil || got != secret {
		t.Fatalf("Resolve failed: got=%q err=%v", got, err)
	}

	gotTenant, err := store.ResolveForTenant("tenant-a", "cred-a")
	if err != nil || gotTenant != secret {
		t.Fatalf("ResolveForTenant same tenant failed: %v", err)
	}

	if _, err := store.ResolveForTenant("tenant-b", "cred-a"); err == nil {
		t.Fatalf("expected cross-tenant credential access to be denied")
	} else if gwe, ok := err.(*core.GatewayError); !ok || gwe.Code != core.CodePolicyViolation {
		t.Fatalf("expected CodePolicyViolation, got %v", err)
	}

	_ = store.SetForTenant("tenant-b", "cred-b", "secret-b")
	listA := store.ListMetadata("tenant-a")
	if len(listA) != 1 || listA[0].Ref != "cred-a" || listA[0].TenantID != "tenant-a" {
		t.Fatalf("unexpected ListMetadata(tenant-a): %+v", listA)
	}
	listAll := store.ListMetadata("")
	if len(listAll) != 2 || listAll[0].Ref != "cred-a" || listAll[1].Ref != "cred-b" {
		t.Fatalf("unexpected sorted ListMetadata(\"\"): %+v", listAll)
	}
	if owner, ok := store.OwnerTenant("cred-a"); !ok || owner != "tenant-a" {
		t.Fatalf("unexpected OwnerTenant: %q %v", owner, ok)
	}

	if err := store.DeleteForTenant("tenant-b", "cred-a", false); err == nil {
		t.Fatalf("expected cross-tenant delete denied")
	}
	if err := store.DeleteForTenant("tenant-a", "cred-a", false); err != nil {
		t.Fatalf("owner delete failed: %v", err)
	}
	if _, ok := store.OwnerTenant("cred-a"); ok {
		t.Fatalf("expected cred-a deleted")
	}
	if err := store.DeleteForTenant("tenant-a", "cred-b", true); err != nil {
		t.Fatalf("platform admin delete failed: %v", err)
	}
}
