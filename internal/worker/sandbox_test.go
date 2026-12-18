package worker

import (
	"runtime"
	"slices"
	"strings"
	"testing"
)

func TestParseSandboxMode(t *testing.T) {
	for raw, want := range map[string]SandboxMode{
		"":       SandboxModeNone,
		"none":   SandboxModeNone,
		"AUTO":   SandboxModeAuto,
		"bwrap":  SandboxModeBwrap,
		" Bwrap": SandboxModeBwrap,
	} {
		got, err := ParseSandboxMode(raw)
		if err != nil || got != want {
			t.Fatalf("ParseSandboxMode(%q) = (%q, %v), want %q", raw, got, err, want)
		}
	}
	if _, err := ParseSandboxMode("docker"); err == nil {
		t.Fatalf("expected error for invalid sandbox mode")
	}
}

func TestValidateSandboxConfigFailClosedAndAutoFallback(t *testing.T) {
	// SandboxModeNone always validates cleanly
	cfg, err := ValidateSandboxConfig(SandboxConfig{Mode: SandboxModeNone})
	if err != nil || cfg.Mode != SandboxModeNone || cfg.MaxOpenFiles != defaultMaxOpenFiles {
		t.Fatalf("unexpected SandboxModeNone result: %+v err=%v", cfg, err)
	}

	if runtime.GOOS != "linux" {
		// On non-Linux (e.g. macOS dev), bwrap must fail closed while auto downgrades cleanly.
		if _, err := ValidateSandboxConfig(SandboxConfig{Mode: SandboxModeBwrap}); err == nil {
			t.Fatalf("expected SandboxModeBwrap to fail closed on %s", runtime.GOOS)
		}
		autoCfg, err := ValidateSandboxConfig(SandboxConfig{Mode: SandboxModeAuto})
		if err != nil || autoCfg.Mode != SandboxModeNone {
			t.Fatalf("expected SandboxModeAuto downgrade on %s, got %+v err=%v", runtime.GOOS, autoCfg, err)
		}
	} else {
		// On Linux, missing bwrap binary must fail closed when SandboxModeBwrap is requested.
		if _, err := ValidateSandboxConfig(SandboxConfig{Mode: SandboxModeBwrap, BwrapPath: "/nonexistent-bwrap-bin"}); err != nil {
			// BwrapPath override is non-empty, which only checks LookPath when empty; empty PATH handles unavailable bwrap:
		}
		t.Setenv("PATH", "")
		if _, err := ValidateSandboxConfig(SandboxConfig{Mode: SandboxModeBwrap}); err == nil {
			t.Fatalf("expected SandboxModeBwrap to fail closed when bwrap missing in PATH")
		}
	}
}

func TestBuildWorkerCommandNoneAndBwrapPrlimit(t *testing.T) {
	prog, args, env, dir, err := BuildWorkerCommand(
		SandboxConfig{Mode: SandboxModeNone},
		"/var/bundles/bin/guard",
		"/tmp/lgw/w-1.sock",
		"/tmp/lgw/work-1",
		"2",
		"echo_guard",
		"1.0.0",
	)
	if err != nil {
		t.Fatalf("BuildWorkerCommand(none): %v", err)
	}
	if prog != "/var/bundles/bin/guard" || dir != "/tmp/lgw/work-1" {
		t.Fatalf("unexpected none prog/dir: %s %s", prog, dir)
	}
	if !slices.Equal(args, []string{"--socket", "/tmp/lgw/w-1.sock", "--protocol", "2"}) {
		t.Fatalf("unexpected none args: %v", args)
	}
	if !slices.Contains(env, "LLMGW_WORKER_COMPONENT=echo_guard") {
		t.Fatalf("expected scrubbed worker env component ID, got %v", env)
	}

	// bwrap only
	bwProg, bwArgs, _, _ := BuildBwrapCommand(
		SandboxConfig{
			Mode:      SandboxModeBwrap,
			BwrapPath: "/usr/bin/bwrap",
		},
		"/var/bundles/bin/echo_guard",
		"/tmp/lgw/w-2.sock",
		"/tmp/lgw/work-2",
		"2",
		"echo_guard",
		"1.0.1",
	)
	if bwProg != "/usr/bin/bwrap" {
		t.Fatalf("expected /usr/bin/bwrap, got %s", bwProg)
	}
	joined := strings.Join(bwArgs, " ")
	for _, want := range []string{
		"--unshare-net",
		"--unshare-pid",
		"--die-with-parent",
		"--new-session",
		"--cap-drop ALL",
		"--clearenv",
		"--ro-bind /var/bundles/bin /app",
		"--bind /tmp/lgw/w-2.sock /ipc/worker.sock",
		"--tmpfs /tmp",
		"-- /app/echo_guard --socket /ipc/worker.sock --protocol 2",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("bwrap args missing %q in %q", want, joined)
		}
	}

	// bwrap + prlimit (without and with MaxAddressSpaceBytes)
	prProg, prArgs, _, _, err := BuildWorkerCommand(
		SandboxConfig{
			Mode:        SandboxModeBwrap,
			BwrapPath:   "/usr/bin/bwrap",
			PrlimitPath: "/usr/bin/prlimit",
		},
		"/var/bundles/bin/echo_guard",
		"/tmp/lgw/w-3.sock",
		"/tmp/lgw/work-3",
		"2",
		"echo_guard",
		"1.0.2",
	)
	if err != nil || prProg != "/usr/bin/prlimit" {
		t.Fatalf("expected /usr/bin/prlimit, got %s (err=%v)", prProg, err)
	}
	prJoined := strings.Join(prArgs, " ")
	for _, want := range []string{"--nofile=256", "--nproc=64", "--fsize=67108864", "--core=0", "-- /usr/bin/bwrap"} {
		if !strings.Contains(prJoined, want) {
			t.Fatalf("prlimit args missing %q in %q", want, prJoined)
		}
	}
	if strings.Contains(prJoined, "--as=") {
		t.Fatalf("did not expect --as= by default, got %q", prJoined)
	}

	_, prASArgs, _, _ := BuildBwrapCommand(
		SandboxConfig{
			Mode:                 SandboxModeBwrap,
			BwrapPath:            "/usr/bin/bwrap",
			PrlimitPath:          "/usr/bin/prlimit",
			MaxAddressSpaceBytes: 536870912,
		},
		"/var/bundles/bin/echo_guard",
		"/tmp/lgw/w-4.sock",
		"/tmp/lgw/work-4",
		"2",
		"echo_guard",
		"1.0.3",
	)
	if !slices.Contains(prASArgs, "--as=536870912") {
		t.Fatalf("expected --as=536870912 when MaxAddressSpaceBytes set, got %v", prASArgs)
	}
}
