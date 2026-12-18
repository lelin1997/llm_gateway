package bundle

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"os"
	"strings"
)

const (
	ChecksumsFilename    = "checksums.sha256"
	ChecksumsSigFilename = "checksums.sha256.sig"
)

// GenerateEd25519Keypair generates a fresh Ed25519 signing keypair.
func GenerateEd25519Keypair() (ed25519.PublicKey, ed25519.PrivateKey, error) {
	return ed25519.GenerateKey(rand.Reader)
}

// ParseEd25519PublicKey parses an Ed25519 public key encoded as 64-char hex, base64, or PEM PKIX block.
func ParseEd25519PublicKey(raw string) (ed25519.PublicKey, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, fmt.Errorf("empty Ed25519 public key")
	}
	if strings.Contains(s, "-----BEGIN ") {
		block, _ := pem.Decode([]byte(s))
		if block == nil {
			return nil, fmt.Errorf("invalid PEM public key block")
		}
		pubAny, err := x509.ParsePKIXPublicKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("parse PEM public key: %w", err)
		}
		pub, ok := pubAny.(ed25519.PublicKey)
		if !ok || len(pub) != ed25519.PublicKeySize {
			return nil, fmt.Errorf("PEM public key is not Ed25519")
		}
		return pub, nil
	}
	if b, err := hex.DecodeString(s); err == nil && len(b) == ed25519.PublicKeySize {
		return ed25519.PublicKey(b), nil
	}
	if b, err := base64.StdEncoding.DecodeString(s); err == nil && len(b) == ed25519.PublicKeySize {
		return ed25519.PublicKey(b), nil
	}
	return nil, fmt.Errorf("unsupported Ed25519 public key format (expected 32-byte hex, base64, or PEM)")
}

// ParseEd25519PublicKeys parses a comma-separated key specification where items prefixed with '@' load from files.
func ParseEd25519PublicKeys(spec string) ([]ed25519.PublicKey, error) {
	parts := strings.Split(spec, ",")
	var out []ed25519.PublicKey
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if strings.HasPrefix(part, "@") {
			path := strings.TrimSpace(part[1:])
			data, err := os.ReadFile(path)
			if err != nil {
				return nil, fmt.Errorf("read public key file %s: %w", path, err)
			}
			content := strings.TrimSpace(string(data))
			if strings.Contains(content, "-----BEGIN ") {
				for len(content) > 0 {
					block, rest := pem.Decode([]byte(content))
					if block == nil {
						return nil, fmt.Errorf("invalid PEM public key in %s", path)
					}
					pubAny, err := x509.ParsePKIXPublicKey(block.Bytes)
					if err != nil {
						return nil, fmt.Errorf("parse PEM public key in %s: %w", path, err)
					}
					pub, ok := pubAny.(ed25519.PublicKey)
					if !ok || len(pub) != ed25519.PublicKeySize {
						return nil, fmt.Errorf("PEM public key in %s is not Ed25519", path)
					}
					out = append(out, pub)
					content = strings.TrimSpace(string(rest))
				}
				continue
			}
			for _, line := range strings.FieldsFunc(content, func(r rune) bool { return r == '\n' || r == '\r' || r == ',' }) {
				line = strings.TrimSpace(line)
				if line == "" || strings.HasPrefix(line, "#") {
					continue
				}
				pub, err := ParseEd25519PublicKey(line)
				if err != nil {
					return nil, fmt.Errorf("parse key in %s: %w", path, err)
				}
				out = append(out, pub)
			}
			continue
		}
		pub, err := ParseEd25519PublicKey(part)
		if err != nil {
			return nil, err
		}
		out = append(out, pub)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no valid Ed25519 public keys parsed")
	}
	return out, nil
}

// ParseEd25519PrivateKey parses a 32-byte seed or 64-byte private key encoded as hex, base64, or PEM PKCS8.
func ParseEd25519PrivateKey(raw []byte) (ed25519.PrivateKey, error) {
	s := strings.TrimSpace(string(raw))
	if s == "" {
		return nil, fmt.Errorf("empty Ed25519 private key")
	}
	if strings.Contains(s, "-----BEGIN ") {
		block, _ := pem.Decode([]byte(s))
		if block == nil {
			return nil, fmt.Errorf("invalid PEM private key block")
		}
		keyAny, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("parse PEM private key: %w", err)
		}
		priv, ok := keyAny.(ed25519.PrivateKey)
		if !ok || len(priv) != ed25519.PrivateKeySize {
			return nil, fmt.Errorf("PEM private key is not Ed25519")
		}
		return priv, nil
	}
	for _, b := range [][]byte{func() []byte { d, _ := hex.DecodeString(s); return d }(), func() []byte { d, _ := base64.StdEncoding.DecodeString(s); return d }()} {
		switch len(b) {
		case ed25519.SeedSize:
			return ed25519.NewKeyFromSeed(b), nil
		case ed25519.PrivateKeySize:
			return ed25519.PrivateKey(b), nil
		}
	}
	return nil, fmt.Errorf("unsupported Ed25519 private key format (expected 32/64-byte hex, base64, or PEM)")
}

// SignChecksums produces an Ed25519 signature over checksums.sha256 bytes formatted as hex.
func SignChecksums(priv ed25519.PrivateKey, checksumsRaw []byte) []byte {
	sig := ed25519.Sign(priv, checksumsRaw)
	return []byte(hex.EncodeToString(sig) + "\n")
}

// VerifyChecksumsSignature verifies checksums.sha256 against any trusted Ed25519 public key.
func VerifyChecksumsSignature(pubKeys []ed25519.PublicKey, checksumsRaw, sigRaw []byte) error {
	if len(pubKeys) == 0 {
		return fmt.Errorf("no trusted Ed25519 public keys configured")
	}
	s := strings.TrimSpace(string(sigRaw))
	if s == "" {
		return fmt.Errorf("empty %s", ChecksumsSigFilename)
	}
	var sig []byte
	if b, err := hex.DecodeString(s); err == nil && len(b) == ed25519.SignatureSize {
		sig = b
	} else if b, err := base64.StdEncoding.DecodeString(s); err == nil && len(b) == ed25519.SignatureSize {
		sig = b
	} else {
		return fmt.Errorf("invalid %s format (expected 64-byte hex or base64 Ed25519 signature)", ChecksumsSigFilename)
	}
	for _, pub := range pubKeys {
		if len(pub) == ed25519.PublicKeySize && ed25519.Verify(pub, checksumsRaw, sig) {
			return nil
		}
	}
	return fmt.Errorf("Ed25519 signature verification failed for %s", ChecksumsFilename)
}
