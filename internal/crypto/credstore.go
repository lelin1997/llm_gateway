package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"os"
	"sync"

	"llm-gateway/internal/core"
)

type encryptedEntry struct {
	TenantID   string
	Ciphertext []byte
}

// EncryptedCredentialStore stores upstream API credentials encrypted with AES-256-GCM
// and enforces tenant isolation on lookup.
type EncryptedCredentialStore struct {
	mu      sync.RWMutex
	aead    cipher.AEAD
	entries map[string]encryptedEntry
}

// NewEncryptedCredentialStoreFromEnv resolves a 32-byte master key from GATEWAY_MASTER_KEY
// (hex or base64), or falls back to a cryptographic random ephemeral key with a warning for local dev/test.
func NewEncryptedCredentialStoreFromEnv() (*EncryptedCredentialStore, error) {
	if raw := os.Getenv("GATEWAY_MASTER_KEY"); raw != "" {
		if b, err := hex.DecodeString(raw); err == nil && len(b) == 32 {
			return NewEncryptedCredentialStore(b)
		}
		if b, err := base64.StdEncoding.DecodeString(raw); err == nil && len(b) == 32 {
			return NewEncryptedCredentialStore(b)
		}
		return nil, fmt.Errorf("GATEWAY_MASTER_KEY must be 32 bytes (64 hex chars or base64)")
	}
	log.Printf("WARNING: GATEWAY_MASTER_KEY not set; generating ephemeral CSPRNG master key (instance-isolated)")
	key := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, key); err != nil {
		return nil, fmt.Errorf("generate master key: %w", err)
	}
	return NewEncryptedCredentialStore(key)
}

// NewEncryptedCredentialStore constructs an AES-256-GCM encrypted store from a 32-byte key.
func NewEncryptedCredentialStore(masterKey []byte) (*EncryptedCredentialStore, error) {
	if len(masterKey) != 32 {
		return nil, fmt.Errorf("master key must be 32 bytes, got %d", len(masterKey))
	}
	block, err := aes.NewCipher(masterKey)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &EncryptedCredentialStore{
		aead:    aead,
		entries: make(map[string]encryptedEntry),
	}, nil
}

// SetForTenant encrypts and stores a secret scoped to a tenant.
func (s *EncryptedCredentialStore) SetForTenant(tenantID, ref, plaintext string) error {
	if tenantID == "" || ref == "" {
		return fmt.Errorf("tenant_id and ref are required")
	}
	nonce := make([]byte, s.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return err
	}
	// Bind tenantID + ref as AAD so ciphertext cannot be moved across tenants/refs.
	aad := []byte(tenantID + ":" + ref)
	ct := s.aead.Seal(nonce, nonce, []byte(plaintext), aad)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries[ref] = encryptedEntry{
		TenantID:   tenantID,
		Ciphertext: ct,
	}
	return nil
}

// CiphertextHex returns the encrypted hex representation (proving plaintext is never stored raw).
func (s *EncryptedCredentialStore) CiphertextHex(ref string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ent, ok := s.entries[ref]
	if !ok {
		return "", false
	}
	return hex.EncodeToString(ent.Ciphertext), true
}

// Resolve decrypts the secret for Transport dispatch.
func (s *EncryptedCredentialStore) Resolve(ref string) (string, error) {
	s.mu.RLock()
	ent, ok := s.entries[ref]
	s.mu.RUnlock()
	if !ok {
		return "", core.NewError(core.CodeAuthFailed, core.SourceKernel, "credential reference not found", false)
	}
	return s.decrypt(ent.TenantID, ref, ent.Ciphertext)
}

// ResolveForTenant decrypts only if the credential belongs to the caller's tenant.
func (s *EncryptedCredentialStore) ResolveForTenant(tenantID, ref string) (string, error) {
	s.mu.RLock()
	ent, ok := s.entries[ref]
	s.mu.RUnlock()
	if !ok {
		return "", core.NewError(core.CodeAuthFailed, core.SourceKernel, "credential reference not found", false)
	}
	if ent.TenantID != tenantID {
		return "", core.NewError(core.CodePolicyViolation, core.SourceKernel, "cross-tenant credential access denied", false)
	}
	return s.decrypt(tenantID, ref, ent.Ciphertext)
}

func (s *EncryptedCredentialStore) decrypt(tenantID, ref string, ct []byte) (string, error) {
	ns := s.aead.NonceSize()
	if len(ct) < ns {
		return "", core.NewError(core.CodeInternalError, core.SourceKernel, "corrupted encrypted credential", false)
	}
	nonce, payload := ct[:ns], ct[ns:]
	aad := []byte(tenantID + ":" + ref)
	pt, err := s.aead.Open(nil, nonce, payload, aad)
	if err != nil {
		return "", core.NewError(core.CodeAuthFailed, core.SourceKernel, "failed to decrypt credential", false)
	}
	return string(pt), nil
}
