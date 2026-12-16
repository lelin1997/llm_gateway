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
	fmt.Println("  compctl pack -src <dir> -manifest <manifest.yaml> -schema <config.schema.json> -out <pkg.zip>")
	fmt.Println("  compctl verify -zip <pkg.zip>")
}

func runPack(args []string) {
	fs := flag.NewFlagSet("pack", flag.ExitOnError)
	srcDir := fs.String("src", ".", "Go component source directory")
	manifestPath := fs.String("manifest", "", "Path to manifest.yaml (default <src>/manifest.yaml)")
	schemaPath := fs.String("schema", "", "Path to config.schema.json (default <src>/config.schema.json)")
	readmePath := fs.String("readme", "", "Optional README.md")
	outZip := fs.String("out", "", "Output .zip package path")
	goos := fs.String("goos", runtime.GOOS, "Target GOOS")
	goarch := fs.String("goarch", runtime.GOARCH, "Target GOARCH")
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
	if m.Platform == "" {
		m.Platform = *goos + "/" + *goarch
		mRaw, _ = yaml.Marshal(&m)
	}
	if err := m.Validate(); err != nil {
		log.Fatalf("invalid manifest: %v", err)
	}

	sRaw, err := os.ReadFile(*schemaPath)
	if err != nil {
		log.Fatalf("read schema %s: %v", *schemaPath, err)
	}
	var tmpSchema map[string]any
	if err := json.Unmarshal(sRaw, &tmpSchema); err != nil {
		log.Fatalf("invalid schema json: %v", err)
	}

	if *outZip == "" {
		*outZip = fmt.Sprintf("%s-%s.zip", m.ID, m.Version)
	}

	tmpDir, err := os.MkdirTemp("", "compctl-build-*")
	if err != nil {
		log.Fatalf("mkdtemp: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	binFile := filepath.Join(tmpDir, "component.bin")
	buildArgs := []string{"build"}
	if *ldflags != "" {
		buildArgs = append(buildArgs, "-ldflags", *ldflags)
	}
	absSrc, err := filepath.Abs(*srcDir)
	if err != nil {
		log.Fatalf("abs src: %v", err)
	}
	buildArgs = append(buildArgs, "-o", binFile, absSrc)
	cmd := exec.Command("go", buildArgs...)
	cmd.Env = append(os.Environ(), "GOOS="+*goos, "GOARCH="+*goarch)
	if out, err := cmd.CombinedOutput(); err != nil {
		log.Fatalf("go build failed: %v\n%s", err, string(out))
	}
	binBytes, err := os.ReadFile(binFile)
	if err != nil {
		log.Fatalf("read built binary: %v", err)
	}

	if err := os.MkdirAll(filepath.Dir(*outZip), 0o755); err != nil {
		log.Fatalf("mkdir out: %v", err)
	}
	f, err := os.Create(*outZip)
	if err != nil {
		log.Fatalf("create %s: %v", *outZip, err)
	}
	zw := zip.NewWriter(f)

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
	}

	addFile("manifest.yaml", mRaw, 0o444)
	addFile(m.SchemaFile, sRaw, 0o444)
	addFile(m.Entrypoint, binBytes, 0o555)
	if *readmePath != "" {
		if rRaw, err := os.ReadFile(*readmePath); err == nil {
			addFile("README.md", rRaw, 0o444)
		}
	}

	if err := zw.Close(); err != nil {
		log.Fatalf("close zip: %v", err)
	}
	if err := f.Close(); err != nil {
		log.Fatalf("close file: %v", err)
	}

	zipBytes, _ := os.ReadFile(*outZip)
	zSum := sha256.Sum256(zipBytes)
	bSum := sha256.Sum256(binBytes)
	fmt.Printf("packed %s@%s -> %s (zip_sha256=%s bin_sha256=%s size=%d)\n",
		m.ID, m.Version, *outZip, hex.EncodeToString(zSum[:]), hex.EncodeToString(bSum[:]), len(zipBytes))
}

func runVerify(args []string) {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	zipPath := fs.String("zip", "", "Path to .zip package")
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
	rec, err := st.UploadZIP(raw, "compctl")
	if err != nil {
		log.Fatalf("package verification failed: %v", err)
	}
	fmt.Printf("verified %s@%s (package_sha256=%s entrypoint_sha256=%s hooks=%v)\n",
		rec.ID, rec.Version, rec.PackageDigest, rec.EntrypointDigest, rec.Manifest.Hooks)
}
