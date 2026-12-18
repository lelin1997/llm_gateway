package worker

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

// SandboxMode controls OS-level isolation for external component Worker subprocesses.
type SandboxMode string

const (
	SandboxModeNone  SandboxMode = "none"
	SandboxModeAuto  SandboxMode = "auto"
	SandboxModeBwrap SandboxMode = "bwrap"
)

const (
	defaultMaxOpenFiles     uint64 = 256
	defaultMaxProcesses     uint64 = 64
	defaultMaxFileSizeBytes uint64 = 64 << 20 // 64 MiB
)

// SandboxConfig defines OS-level containment settings for Worker processes.
type SandboxConfig struct {
	Mode                 SandboxMode
	BwrapPath            string // optional override; resolved via PATH when empty
	PrlimitPath          string // optional override; resolved via PATH when empty
	MaxOpenFiles         uint64
	MaxProcesses         uint64
	MaxFileSizeBytes     uint64
	MaxAddressSpaceBytes uint64 // optional; 0 leaves RLIMIT_AS unset for Go virtual heap compatibility
}

// ParseSandboxMode validates a sandbox mode string ("none", "auto", "bwrap").
func ParseSandboxMode(raw string) (SandboxMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(SandboxModeNone):
		return SandboxModeNone, nil
	case string(SandboxModeAuto):
		return SandboxModeAuto, nil
	case string(SandboxModeBwrap):
		return SandboxModeBwrap, nil
	default:
		return "", fmt.Errorf("unsupported worker sandbox mode %q (expected none, auto, or bwrap)", raw)
	}
}

// ValidateSandboxConfig normalizes limits and resolves bwrap/prlimit binaries according to Mode.
func ValidateSandboxConfig(cfg SandboxConfig) (SandboxConfig, error) {
	if cfg.Mode == "" {
		cfg.Mode = SandboxModeNone
	}
	if cfg.MaxOpenFiles == 0 {
		cfg.MaxOpenFiles = defaultMaxOpenFiles
	}
	if cfg.MaxProcesses == 0 {
		cfg.MaxProcesses = defaultMaxProcesses
	}
	if cfg.MaxFileSizeBytes == 0 {
		cfg.MaxFileSizeBytes = defaultMaxFileSizeBytes
	}

	resolveBins := func() (string, string, error) {
		if runtime.GOOS != "linux" {
			return "", "", fmt.Errorf("bwrap worker sandbox requires Linux (current OS: %s)", runtime.GOOS)
		}
		bw := strings.TrimSpace(cfg.BwrapPath)
		if bw == "" {
			p, err := exec.LookPath("bwrap")
			if err != nil {
				return "", "", fmt.Errorf("bwrap binary not found in PATH: %w", err)
			}
			bw = p
		}
		pr := strings.TrimSpace(cfg.PrlimitPath)
		if pr == "" {
			if p, err := exec.LookPath("prlimit"); err == nil {
				pr = p
			}
		}
		return bw, pr, nil
	}

	switch cfg.Mode {
	case SandboxModeNone:
		return cfg, nil
	case SandboxModeBwrap:
		bw, pr, err := resolveBins()
		if err != nil {
			return SandboxConfig{}, err
		}
		cfg.BwrapPath = bw
		cfg.PrlimitPath = pr
		return cfg, nil
	case SandboxModeAuto:
		bw, pr, err := resolveBins()
		if err != nil {
			cfg.Mode = SandboxModeNone
			cfg.BwrapPath = ""
			cfg.PrlimitPath = ""
			return cfg, nil
		}
		cfg.Mode = SandboxModeBwrap
		cfg.BwrapPath = bw
		cfg.PrlimitPath = pr
		return cfg, nil
	default:
		return SandboxConfig{}, fmt.Errorf("unsupported worker sandbox mode %q", cfg.Mode)
	}
}

func scrubbedWorkerEnv(homeDir, tmpDir, compID, version string) []string {
	return []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + homeDir,
		"TMPDIR=" + tmpDir,
		"LLMGW_WORKER_COMPONENT=" + compID,
		"LLMGW_WORKER_VERSION=" + version,
	}
}

// BuildWorkerCommand constructs the command line, environment, and working directory for a Worker process.
func BuildWorkerCommand(cfg SandboxConfig, binPath, sockPath, workDir, prefProto, compID, version string) (string, []string, []string, string, error) {
	mode := cfg.Mode
	if mode == "" {
		mode = SandboxModeNone
	}
	switch mode {
	case SandboxModeNone:
		args := []string{"--socket", sockPath, "--protocol", prefProto}
		return binPath, args, scrubbedWorkerEnv(workDir, workDir, compID, version), workDir, nil
	case SandboxModeBwrap:
		if strings.TrimSpace(cfg.BwrapPath) == "" {
			return "", nil, nil, "", fmt.Errorf("bwrap path required for SandboxModeBwrap")
		}
		prog, args, env, dir := BuildBwrapCommand(cfg, binPath, sockPath, workDir, prefProto, compID, version)
		return prog, args, env, dir, nil
	default:
		return "", nil, nil, "", fmt.Errorf("sandbox config must be validated before starting worker (mode=%q)", mode)
	}
}

// BuildBwrapCommand constructs a Linux bubblewrap (+ optional prlimit) containment command.
// It isolates network/PID namespaces, drops capabilities, mounts only the worker binary read-only
// plus its single UDS socket file, and hides Master configs/ledgers/credentials.
func BuildBwrapCommand(cfg SandboxConfig, binPath, sockPath, workDir, prefProto, compID, version string) (string, []string, []string, string) {
	if cfg.MaxOpenFiles == 0 {
		cfg.MaxOpenFiles = defaultMaxOpenFiles
	}
	if cfg.MaxProcesses == 0 {
		cfg.MaxProcesses = defaultMaxProcesses
	}
	if cfg.MaxFileSizeBytes == 0 {
		cfg.MaxFileSizeBytes = defaultMaxFileSizeBytes
	}

	binDir := filepath.Dir(binPath)
	binBase := filepath.Base(binPath)
	insideBin := "/app/" + binBase
	insideSock := "/ipc/worker.sock"

	bwrapArgs := []string{
		"--unshare-net",
		"--unshare-pid",
		"--die-with-parent",
		"--new-session",
		"--cap-drop", "ALL",
		"--clearenv",
		"--setenv", "PATH", "/usr/bin:/bin",
		"--setenv", "HOME", "/tmp",
		"--setenv", "TMPDIR", "/tmp",
		"--setenv", "LLMGW_WORKER_COMPONENT", compID,
		"--setenv", "LLMGW_WORKER_VERSION", version,
		"--ro-bind-try", "/usr", "/usr",
		"--ro-bind-try", "/lib", "/lib",
		"--ro-bind-try", "/lib64", "/lib64",
		"--ro-bind", binDir, "/app",
		"--bind", sockPath, insideSock,
		"--tmpfs", "/tmp",
		"--chdir", "/tmp",
		"--",
		insideBin,
		"--socket", insideSock,
		"--protocol", prefProto,
	}

	hostEnv := []string{"PATH=" + os.Getenv("PATH")}
	if strings.TrimSpace(cfg.PrlimitPath) != "" {
		prArgs := []string{
			"--nofile=" + strconv.FormatUint(cfg.MaxOpenFiles, 10),
			"--nproc=" + strconv.FormatUint(cfg.MaxProcesses, 10),
			"--fsize=" + strconv.FormatUint(cfg.MaxFileSizeBytes, 10),
			"--core=0",
		}
		if cfg.MaxAddressSpaceBytes > 0 {
			prArgs = append(prArgs, "--as="+strconv.FormatUint(cfg.MaxAddressSpaceBytes, 10))
		}
		prArgs = append(prArgs, "--", cfg.BwrapPath)
		prArgs = append(prArgs, bwrapArgs...)
		return cfg.PrlimitPath, prArgs, hostEnv, workDir
	}
	return cfg.BwrapPath, bwrapArgs, hostEnv, workDir
}
