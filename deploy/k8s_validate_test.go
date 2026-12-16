package deploy_test

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestKubernetesManifestsValidAndHardened(t *testing.T) {
	files, err := filepath.Glob("k8s/*.yaml")
	if err != nil || len(files) < 6 {
		t.Fatalf("expected k8s/*.yaml manifests, got %v err=%v", files, err)
	}

	var sawDataDeployment bool
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("read %s: %v", f, err)
		}
		dec := yaml.NewDecoder(bytes.NewReader(raw))
		docCount := 0
		for {
			var doc map[string]any
			err := dec.Decode(&doc)
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("invalid YAML in %s: %v", f, err)
			}
			if len(doc) == 0 {
				continue
			}
			docCount++
			kind, _ := doc["kind"].(string)
			if kind == "Deployment" {
				spec := doc["spec"].(map[string]any)
				meta := doc["metadata"].(map[string]any)
				name, _ := meta["name"].(string)
				tmpl := spec["template"].(map[string]any)
				podSpec := tmpl["spec"].(map[string]any)
				secCtx, _ := podSpec["securityContext"].(map[string]any)
				if secCtx == nil || secCtx["runAsNonRoot"] != true {
					t.Fatalf("%s (%s): pod must enforce runAsNonRoot: true", f, name)
				}
				grace, _ := podSpec["terminationGracePeriodSeconds"].(int)
				if grace < 30 {
					t.Fatalf("%s (%s): terminationGracePeriodSeconds=%d < 30", f, name, grace)
				}
				containers := podSpec["containers"].([]any)
				c0 := containers[0].(map[string]any)
				if c0["readinessProbe"] == nil || c0["livenessProbe"] == nil {
					t.Fatalf("%s (%s): missing readinessProbe/livenessProbe", f, name)
				}
				if name == "llm-gateway-data" {
					sawDataDeployment = true
					reps, _ := spec["replicas"].(int)
					if reps < 2 {
						t.Fatalf("data-plane deployment must specify replicas >= 2, got %d", reps)
					}
				}
			}
		}
		if docCount == 0 {
			t.Fatalf("empty YAML manifest %s", f)
		}
	}
	if !sawDataDeployment {
		t.Fatalf("missing llm-gateway-data deployment")
	}
}
