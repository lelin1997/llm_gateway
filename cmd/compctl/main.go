package main

import (
	"archive/zip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"

	"llm-gateway/internal/bundle"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	sub := os.Args[1]
	switch sub {
	case "pack":
		runPack(os.Args[2:])
	case "verify":
		runVerify(os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Println("compctl - LLM Gateway Component SDK packager")
	fmt.Println("Usage:")
	fmt.Println("  compctl pack -src <dir> [-platforms linux/amd64,linux/arm64,darwin/arm64] [-default-config <yaml>] [-protocol 1|2] -out <pkg.zip>")
	fmt.Println("  compctl verify [-cross] -zip <pkg.zip>")
}

func runPack(args []string) {
	fs := flag.NewFlagSet("pack", flag.ExitOnError)
	srcDir := fs.String("src", ".", "Go component source directory")
	manifestPath := fs.String("manifest", "", "Path to manifest.yaml (default <src>/manifest.yaml)")
	schemaPath := fs.String("schema", "", "Path to config.schema.json (default <src>/config.schema.json)")
	defaultCfgPath := fs.String("default-config", "", "Optional default_config.yaml/json (auto-detected if present)")
	readmePath := fs.String("readme", "", "Optional README.md")
	outZip := fs.String("out", "", "Output .zip package path")
	goos := fs.String("goos", runtime.GOOS, "Single target GOOS (used when -platforms is empty)")
	goarch := fs.String("goarch", runtime.GOARCH, "Single target GOARCH (used when -platforms is empty)")
	platformsFlag := fs.String("platforms", "", "Comma-separated multi-arch targets e.g. linux/amd64,linux/arm64,darwin/arm64")
	protocolFlag := fs.String("protocol", "", "Optional sdk_protocol override (\"1\" or \"2\")")
	ldflags := fs.String("ldflags", "", "Optional go build -ldflags")
	_ = fs.Parse(args)

	if *manifestPath == "" {
		*manifestPath = filepath.Join(*srcDir, "manifest.yaml")
	}
	if *schemaPath == "" {
		*schemaPath = filepath.Join(*srcDir, "config.schema.json")
	}

	mRaw, err := os.ReadFile(*manifestPath)
	if err != nil {
		log.Fatalf("read manifest %s: %v", *manifestPath, err)
	}
	var m bundle.Manifest
	if err := yaml.Unmarshal(mRaw, &m); err != nil {
		log.Fatalf("parse manifest: %v", err)
	}
	if *protocolFlag != "" {
		m.SDKProtocol = strings.TrimSpace(*protocolFlag)
	}
	if *defaultCfgPath == "" && m.DefaultConfigFile != "" {
		cand := filepath.Join(*srcDir, filepath.FromSlash(m.DefaultConfigFile))
		if _, err := os.Stat(cand); err == nil {
			*defaultCfgPath = cand
		}
	}
	if *defaultCfgPath != "" && m.DefaultConfigFile == "" {
		m.DefaultConfigFile = "default_config.yaml"
	}

	if strings.TrimSpace(*platformsFlag) != "" {
		parts := strings.Split(*platformsFlag, ",")
		m.Platforms = nil
		m.Platform = ""
		m.Entrypoint = ""
		for _, raw := range parts {
			pair := strings.Split(strings.TrimSpace(raw), "/")
			if len(pair) != 2 || pair[0] == "" || pair[1] == "" {
				log.Fatalf("invalid -platforms item %q (expected os/arch)", raw)
			}
			m.Platforms = append(m.Platforms, bundle.PlatformEntry{
				OS:         strings.TrimSpace(pair[0]),
				Arch:       strings.TrimSpace(pair[1]),
				Entrypoint: fmt.Sprintf("bin/%s-%s/%s", strings.TrimSpace(pair[0]), strings.TrimSpace(pair[1]), m.ID),
			})
		}
	} else if len(m.Platforms) == 0 && m.Platform == "" {
		m.Platform = *goos + "/" + *goarch
		if m.Entrypoint == "" {
			m.Entrypoint = "bin/" + m.ID
		}
	}

	if err := m.ValidateSyntax(); err != nil {
		log.Fatalf("invalid manifest: %v", err)
	}
	mRaw, err = yaml.Marshal(&m)
	if err != nil {
		log.Fatalf("marshal manifest: %v", err)
	}

	sRaw, err := os.ReadFile(*schemaPath)
	if err != nil {
		log.Fatalf("read schema %s: %v", *schemaPath, err)
	}
	var tmpSchema map[string]any
	if err := json.Unmarshal(sRaw, &tmpSchema); err != nil {
		log.Fatalf("invalid schema json: %v", err)
	}

	var defRaw []byte
	if *defaultCfgPath != "" {
		defRaw, err = os.ReadFile(*defaultCfgPath)
		if err != nil {
			log.Fatalf("read default_config %s: %v", *defaultCfgPath, err)
		}
	}

	if *outZip == "" {
		*outZip = fmt.Sprintf("%s-%s.zip", m.ID, m.Version)
	}

	tmpDir, err := os.MkdirTemp("", "compctl-build-*")
	if err != nil {
		log.Fatalf("mkdtemp: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	absSrc, err := filepath.Abs(*srcDir)
	if err != nil {
		log.Fatalf("abs src: %v", err)
	}

	plats, err := m.NormalizedPlatforms()
	if err != nil {
		log.Fatalf("platforms: %v", err)
	}
	builtBins := make(map[string][]byte, len(plats))
	for _, pe := range plats {
		binFile := filepath.Join(tmpDir, fmt.Sprintf("%s-%s.bin", pe.OS, pe.Arch))
		buildArgs := []string{"build", "-trimpath"}
		if *ldflags != "" {
			buildArgs = append(buildArgs, "-ldflags", *ldflags)
		}
		buildArgs = append(buildArgs, "-o", binFile, absSrc)
		cmd := exec.Command("go", buildArgs...)
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS="+pe.OS, "GOARCH="+pe.Arch)
		if out, err := cmd.CombinedOutput(); err != nil {
			log.Fatalf("go build (%s) failed: %v\n%s", pe.Key(), err, string(out))
		}
		binBytes, err := os.ReadFile(binFile)
		if err != nil {
			log.Fatalf("read built binary (%s): %v", pe.Key(), err)
		}
		builtBins[pe.Entrypoint] = binBytes
	}

	if err := os.MkdirAll(filepath.Dir(*outZip), 0o755); err != nil {
		log.Fatalf("mkdir out: %v", err)
	}
	f, err := os.Create(*outZip)
	if err != nil {
		log.Fatalf("create %s: %v", *outZip, err)
	}
	zw := zip.NewWriter(f)

	checksumLines := make([]string, 0, len(builtBins)+4)
	addFile := func(name string, data []byte, mode os.FileMode) {
		hdr := &zip.FileHeader{
			Name:   name,
			Method: zip.Deflate,
		}
		hdr.SetMode(mode)
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			log.Fatalf("zip create %s: %v", name, err)
		}
		if _, err := w.Write(data); err != nil {
			log.Fatalf("zip write %s: %v", name, err)
		}
		if name != "checksums.sha256" {
			sum := sha256.Sum256(data)
			checksumLines = append(checksumLines, fmt.Sprintf("%s  %s", hex.EncodeToString(sum[:]), name))
		}
	}

	addFile("manifest.yaml", mRaw, 0o444)
	addFile(m.SchemaFile, sRaw, 0o444)
	if len(defRaw) > 0 && m.DefaultConfigFile != "" {
		addFile(m.DefaultConfigFile, defRaw, 0o444)
	}
	epNames := make([]string, 0, len(builtBins))
	for ep := range builtBins {
		epNames = append(epNames, ep)
	}
	sort.Strings(epNames)
	for _, ep := range epNames {
		addFile(ep, builtBins[ep], 0o555)
	}
	if *readmePath != "" {
		if rRaw, err := os.ReadFile(*readmePath); err == nil {
			addFile("README.md", rRaw, 0o444)
		}
	}
	sort.Strings(checksumLines)
	addFile("checksums.sha256", []byte(strings.Join(checksumLines, "\n")+"\n"), 0o444)

	if err := zw.Close(); err != nil {
		log.Fatalf("close zip: %v", err)
	}
	if err := f.Close(); err != nil {
		log.Fatalf("close file: %v", err)
	}

	zipBytes, _ := os.ReadFile(*outZip)
	zSum := sha256.Sum256(zipBytes)
	fmt.Printf("packed %s@%s -> %s (zip_sha256=%s platforms=%d protocol=%s size=%d)\n",
		m.ID, m.Version, *outZip, hex.EncodeToString(zSum[:]), len(plats), m.SDKProtocol, len(zipBytes))
}

func runVerify(args []string) {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	zipPath := fs.String("zip", "", "Path to .zip package")
	cross := fs.Bool("cross", false, "Allow foreign-architecture ZIP verification without host OS/Arch match")
	_ = fs.Parse(args)
	if strings.TrimSpace(*zipPath) == "" {
		log.Fatalf("-zip is required")
	}
	raw, err := os.ReadFile(*zipPath)
	if err != nil {
		log.Fatalf("read %s: %v", *zipPath, err)
	}
	tmpDir, _ := os.MkdirTemp("", "compctl-verify-*")
	defer os.RemoveAll(tmpDir)
	st, err := bundle.NewStore(tmpDir, nil, nil)
	if err != nil {
		log.Fatalf("store: %v", err)
	}
	rec, err := st.UploadZIPWithOptions(raw, "compctl", *cross)
	if err != nil {
		log.Fatalf("package verification failed: %v", err)
	}
	fmt.Printf("verified %s@%s (package_sha256=%s platforms=%v protocol=%s hooks=%v)\n",
		rec.ID, rec.Version, rec.PackageDigest, rec.PlatformDigests, rec.Manifest.SDKProtocol, rec.Manifest.Hooks)
}
