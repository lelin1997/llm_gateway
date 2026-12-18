package bundle_test

import (
	"archive/zip"
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/lelin1997/llm_gateway/internal/bundle"
	"github.com/lelin1997/llm_gateway/internal/components"
	"github.com/lelin1997/llm_gateway/internal/kernel"
)

func buildSignedZip(
	t *testing.T,
	manifest bundle.Manifest,
	schemaJSON string,
	binBytes []byte,
	priv ed25519.PrivateKey,
	extraUncovered map[string][]byte,
	omitSig bool,
) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)

	mBytes, _ := yaml.Marshal(&manifest)
	baseFiles := map[string][]byte{
		"manifest.yaml":     mBytes,
		manifest.SchemaFile: []byte(schemaJSON),
		manifest.Entrypoint: binBytes,
	}

	var csLines []string
	names := make([]string, 0, len(baseFiles))
	for n := range baseFiles {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		data := baseFiles[n]
		hdr := &zip.FileHeader{Name: n, Method: zip.Deflate}
		mode := os.FileMode(0o444)
		if n == manifest.Entrypoint {
			mode = 0o555
		}
		hdr.SetMode(mode)
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			t.Fatalf("create zip entry %s: %v", n, err)
		}
		_, _ = w.Write(data)
		sum := sha256.Sum256(data)
		csLines = append(csLines, fmt.Sprintf("%s  %s", hex.EncodeToString(sum[:]), n))
	}

	csBytes := []byte(strings.Join(csLines, "\n") + "\n")
	if w, err := zw.Create(bundle.ChecksumsFilename); err != nil {
		t.Fatalf("create checksums: %v", err)
	} else {
		_, _ = w.Write(csBytes)
	}

	if priv != nil && !omitSig {
		sigBytes := bundle.SignChecksums(priv, csBytes)
		if w, err := zw.Create(bundle.ChecksumsSigFilename); err != nil {
			t.Fatalf("create sig: %v", err)
		} else {
			_, _ = w.Write(sigBytes)
		}
	}

	for name, data := range extraUncovered {
		if w, err := zw.Create(name); err != nil {
			t.Fatalf("create extra %s: %v", name, err)
		} else {
			_, _ = w.Write(data)
		}
	}

	if err := zw.Close(); err != nil {
		t.Fatalf("close zip: %v", err)
	}
	return buf.Bytes()
}

func TestBundleEd25519SigningVerificationAndKeyRotation(t *testing.T) {
	reg := kernel.NewRegistry()
	_ = components.RegisterAll(reg)

	pub1, priv1, err := bundle.GenerateEd25519Keypair()
	if err != nil {
		t.Fatalf("GenerateEd25519Keypair 1: %v", err)
	}
	pub2, priv2, err := bundle.GenerateEd25519Keypair()
	if err != nil {
		t.Fatalf("GenerateEd25519Keypair 2: %v", err)
	}

	hostPlat := runtime.GOOS + "/" + runtime.GOARCH
	schema := `{"type":"object","properties":{"flag":{"type":"boolean","default":true}},"additionalProperties":false}`
	manifest := bundle.Manifest{
		ID:          "signed_comp",
		Version:     "1.0.0",
		SDKProtocol: "2",
		Platform:    hostPlat,
		Entrypoint:  "bin/signed_comp",
		Hooks:       []string{"OnRequestReady"},
		SchemaFile:  "config.schema.json",
	}

	newStore := func(keys ...ed25519.PublicKey) *bundle.Store {
		t.Helper()
		st, err := bundle.NewStore(t.TempDir(), reg, nil)
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		if len(keys) > 0 {
			st.SetTrustedPublicKeys(keys)
		}
		return st
	}

	// 1. Valid signed ZIP passes when pub1 is trusted
	signedZip1 := buildSignedZip(t, manifest, schema, []byte("fake-elf-1"), priv1, nil, false)
	rec, err := newStore(pub1).UploadZIP(signedZip1, "admin")
	if err != nil {
		t.Fatalf("valid signed ZIP failed: %v", err)
	}
	if !rec.SignatureVerified {
		t.Fatalf("expected SignatureVerified=true")
	}

	// 2. Unsigned ZIP rejected when pub1 is configured
	unsignedZip := buildSignedZip(t, manifest, schema, []byte("fake-elf-1"), nil, nil, true)
	if _, err := newStore(pub1).UploadZIP(unsignedZip, "admin"); err == nil {
		t.Fatalf("expected unsigned ZIP rejected when trusted pubkey set")
	}

	// 3. ZIP signed by untrusted priv2 rejected when only pub1 is trusted
	signedZip2 := buildSignedZip(t, manifest, schema, []byte("fake-elf-2"), priv2, nil, false)
	if _, err := newStore(pub1).UploadZIP(signedZip2, "admin"); err == nil {
		t.Fatalf("expected untrusted signer rejected")
	}

	// 4. Tampered binary inside signed ZIP (carrying original checksums.sha256 + sig) MUST be rejected
	tamperedBuf := new(bytes.Buffer)
	{
		zr, rerr := zip.NewReader(bytes.NewReader(signedZip1), int64(len(signedZip1)))
		if rerr != nil {
			t.Fatalf("read signedZip1: %v", rerr)
		}
		zw := zip.NewWriter(tamperedBuf)
		for _, f := range zr.File {
			rc, _ := f.Open()
			var content bytes.Buffer
			_, _ = content.ReadFrom(rc)
			_ = rc.Close()
			w, _ := zw.Create(f.Name)
			if f.Name == manifest.Entrypoint {
				_, _ = w.Write([]byte("hack-elf-1"))
			} else {
				_, _ = w.Write(content.Bytes())
			}
		}
		_ = zw.Close()
	}
	if _, err := newStore(pub1).UploadZIP(tamperedBuf.Bytes(), "admin"); err == nil {
		t.Fatalf("expected tampered ZIP rejected")
	}

	// 5. Extra uncovered file injected alongside valid checksums+sig MUST be rejected
	uncoveredZip := buildSignedZip(t, manifest, schema, []byte("fake-elf-1"), priv1, map[string][]byte{
		"sneaky.sh": []byte("#!/bin/sh\necho pwn"),
	}, false)
	if _, err := newStore(pub1).UploadZIP(uncoveredZip, "admin"); err == nil || !strings.Contains(err.Error(), "uncovered") {
		t.Fatalf("expected uncovered file rejection, got: %v", err)
	}

	// 6. Key rotation: trusting [pub1, pub2] accepts packages signed by either priv1 or priv2
	rotStore := newStore(pub1, pub2)
	if _, err := rotStore.UploadZIP(signedZip1, "admin"); err != nil {
		t.Fatalf("rotation store should accept key1 package: %v", err)
	}
	manifestV2 := manifest
	manifestV2.Version = "1.0.1"
	signedZip2V2 := buildSignedZip(t, manifestV2, schema, []byte("fake-elf-2"), priv2, nil, false)
	if rec2, err := rotStore.UploadZIP(signedZip2V2, "admin"); err != nil || !rec2.SignatureVerified {
		t.Fatalf("rotation store should accept key2 package: err=%v rec=%+v", err, rec2)
	}

	// 7. ParseEd25519PublicKeys supports hex, base64, PEM, and @file
	derBytes, err := x509.MarshalPKIXPublicKey(pub1)
	if err != nil {
		t.Fatalf("MarshalPKIXPublicKey: %v", err)
	}
	pemBlock := string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: derBytes}))
	pemFile := filepath.Join(t.TempDir(), "pub.pem")
	if err := os.WriteFile(pemFile, []byte(pemBlock), 0o600); err != nil {
		t.Fatalf("write pem: %v", err)
	}
	spec := strings.Join([]string{
		hex.EncodeToString(pub1),
		base64.StdEncoding.EncodeToString(pub2),
		"@" + pemFile,
	}, ",")
	parsedKeys, err := bundle.ParseEd25519PublicKeys(spec)
	if err != nil || len(parsedKeys) != 3 {
		t.Fatalf("ParseEd25519PublicKeys unexpected result: len=%d err=%v", len(parsedKeys), err)
	}
}
