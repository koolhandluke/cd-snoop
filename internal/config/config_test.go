package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadStrictDefaults(t *testing.T) {
	base := "clusters:\n  kubeconfigDirectory: /secrets\nsources:\n  - name: spin\n    cluster: management\n    namespace: spinnaker\n    selector: app=clouddriver\n    parser: spinnaker\n"
	cases := []struct {
		name, extra string
		valid       bool
	}{
		{"valid", "", true}, {"unknown", "typo: 1\n", false}, {"duplicate", "sources: []\n", false}, {"bad duration", "watcher:\n  retryMin: nonsense\n", false}, {"negative", "watcher:\n  maxStreams: -1\n", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(p, []byte(base+tc.extra), 0600); err != nil {
				t.Fatal(err)
			}
			c, err := Load(p)
			if (err == nil) != tc.valid {
				t.Fatalf("valid=%v error=%v", tc.valid, err)
			}
			if tc.valid && c.Clusters.RescanInterval.Value() != 10*time.Minute {
				t.Fatal("missing default")
			}
		})
	}
}
func TestValidation(t *testing.T) {
	c := Defaults()
	c.Clusters.KubeconfigDirectory = "/secrets"
	c.Sources = []Source{{Name: "a", Cluster: "c", Namespace: "ns", Selector: "app=a", Parser: "argocd"}}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.Sources = append(c.Sources, c.Sources[0])
	if err := c.Validate(); err == nil {
		t.Fatal("duplicate source accepted")
	}
	c.Sources = c.Sources[:1]
	c.Sources[0].Selector = "app in ("
	if err := c.Validate(); err == nil {
		t.Fatal("invalid selector accepted")
	}
	c.Sources[0].Selector = "app=a"
	c.Clusters.Identities = map[string]Identity{"a": {Aliases: []string{"shared"}}, "b": {Aliases: []string{"shared"}}}
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "alias") {
		t.Fatal("ambiguous alias accepted")
	}
}

func TestExternalRulesAndValidation(t *testing.T) {
	dir := t.TempDir()
	base := "clusters:\n  kubeconfigDirectory: /secrets\nsources:\n- name: cd\n  cluster: management\n  namespace: cd\n  selector: app=cd\n  parser: argocd\nrulesFile: rules.yaml\n"
	cfg := filepath.Join(dir, "config.yaml")
	rules := filepath.Join(dir, "rules.yaml")
	os.WriteFile(cfg, []byte(base), 0600)
	os.WriteFile(rules, []byte("rules:\n- name: openapi\n  category: network\n  workflow: connectivity\n  matchAll: [/openapi/]\n  matchAny: [timeout]\n"), 0600)
	c, err := Load(cfg)
	if err != nil || len(c.Rules) != 1 {
		t.Fatalf("rules not loaded: %v", err)
	}
	for _, data := range []string{"rules:\n- name: x\n  category: network\n  workflow: connectivity\n  matchAny: ['']\n", "rules:\n- name: x\n  typo: true\n", "rules: ["} {
		os.WriteFile(rules, []byte(data), 0600)
		if _, err := Load(cfg); err == nil {
			t.Fatal("bad rules accepted")
		}
	}
}

func TestDiagnosticSettingsValidation(t *testing.T) {
	c := Defaults()
	c.Clusters.KubeconfigDirectory = "/secrets"
	c.Sources = []Source{{Name: "cd", Cluster: "source", Namespace: "cd", Selector: "app=cd", Parser: "argocd"}}
	c.Diagnostics.CheckWorkers = 0
	if c.Validate() == nil {
		t.Fatal("zero diagnostic workers accepted")
	}
	c.Diagnostics = Defaults().Diagnostics
	c.Diagnostics.PodSelector = "app in ("
	if c.Validate() == nil {
		t.Fatal("invalid collector selector accepted")
	}
	c.Diagnostics = Defaults().Diagnostics
	c.Diagnostics.Rancher = map[string]Rancher{"target": {ProxyCluster: "proxy", ClusterID: "../bad", ManagementCluster: "source", ServerNamespace: "cattle-system", ServerSelector: "app=rancher", AgentNamespace: "cattle-system", AgentSelector: "app=agent"}}
	if c.Validate() == nil {
		t.Fatal("invalid Rancher path identity accepted")
	}
}
