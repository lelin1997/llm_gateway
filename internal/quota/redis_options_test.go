package quota_test

import (
	"crypto/tls"
	"testing"

	"github.com/lelin1997/llm_gateway/internal/quota"
)

func TestParseRedisOptions(t *testing.T) {
	// 1. Bare host:port + explicit overrides + forced TLS
	opts, prefix, err := quota.ParseRedisOptions(quota.RedisConfig{
		Addr:     "127.0.0.1:6379",
		Username: "acl-user",
		Password: "secret",
		DB:       4,
		TLS:      true,
	})
	if err != nil {
		t.Fatalf("ParseRedisOptions bare: %v", err)
	}
	if prefix != "llmgw" || opts.Addr != "127.0.0.1:6379" || opts.Username != "acl-user" || opts.Password != "secret" || opts.DB != 4 {
		t.Fatalf("unexpected bare options: %+v prefix=%s", opts, prefix)
	}
	if opts.TLSConfig == nil || opts.TLSConfig.MinVersion != tls.VersionTLS12 {
		t.Fatalf("expected TLS 1.2+ config when TLS=true")
	}

	// 2. rediss:// URL with embedded auth and DB
	optsURL, prefixURL, err := quota.ParseRedisOptions(quota.RedisConfig{
		URL:    "rediss://myuser:mypass@redis.example.com:6380/2",
		Prefix: "prodgw",
	})
	if err != nil {
		t.Fatalf("ParseRedisOptions URL: %v", err)
	}
	if prefixURL != "prodgw" || optsURL.Addr != "redis.example.com:6380" || optsURL.Username != "myuser" || optsURL.Password != "mypass" || optsURL.DB != 2 {
		t.Fatalf("unexpected URL options: %+v prefix=%s", optsURL, prefixURL)
	}
	if optsURL.TLSConfig == nil || optsURL.TLSConfig.MinVersion < tls.VersionTLS12 {
		t.Fatalf("expected TLS 1.2+ config from rediss:// URL")
	}

	// 3. Passing redis:// URL in legacy Addr field also works
	optsLegacy, _, err := quota.ParseRedisOptions(quota.RedisConfig{
		Addr: "redis://:legacy-pw@127.0.0.1:6381/1",
	})
	if err != nil {
		t.Fatalf("ParseRedisOptions legacy URL: %v", err)
	}
	if optsLegacy.Addr != "127.0.0.1:6381" || optsLegacy.Password != "legacy-pw" || optsLegacy.DB != 1 {
		t.Fatalf("unexpected legacy URL options: %+v", optsLegacy)
	}

	// 4. Empty URL & Addr returns error
	if _, _, err := quota.ParseRedisOptions(quota.RedisConfig{}); err == nil {
		t.Fatalf("expected error when both URL and Addr empty")
	}
}
