package cluster

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"cd-snoop/internal/config"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
)

func kubeconfig(host, token string) string {
	return fmt.Sprintf(`apiVersion: v1
kind: Config
current-context: default
clusters:
- name: cluster
  cluster:
    server: %q
contexts:
- name: default
  context:
    cluster: cluster
    user: user
users:
- name: user
  user:
    token: %q
`, host, token)
}
func put(t *testing.T, dir, name, data string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
}
func TestRegistryLifecycle(t *testing.T) {
	dir := t.TempDir()
	put(t, dir, "management.yaml", kubeconfig("https://management.invalid", "first"))
	put(t, dir, "target.conf", kubeconfig("https://target.invalid", "target"))
	calls := 0
	factory := func(rc *rest.Config) (kubernetes.Interface, error) {
		calls++
		if rc.UserAgent != "cd-snoop" {
			t.Fatal("missing user agent")
		}
		return fake.NewSimpleClientset(), nil
	}
	r := New(config.Clusters{KubeconfigDirectory: dir, Identities: map[string]config.Identity{"target": {Aliases: []string{"account", "https://target.invalid", "c-rancher"}, IndependentAccess: true}}}, factory)
	if err := r.Rescan(); err != nil {
		t.Fatal(err)
	}
	if len(r.Snapshot()) != 2 || calls != 2 {
		t.Fatal("expected two clients")
	}
	first, _ := r.Resolve("account")
	if first.ID != "target" || !first.IndependentAccess {
		t.Fatal("identity mapping failed")
	}
	if err := r.Rescan(); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatal("unchanged clients recreated")
	}
	put(t, dir, "target.conf", kubeconfig("https://target.invalid", "rotated"))
	if err := r.Rescan(); err != nil {
		t.Fatal(err)
	}
	second, _ := r.Resolve("c-rancher")
	if first.Revision == second.Revision || first.Client == second.Client {
		t.Fatal("rotation did not replace client")
	}
	put(t, dir, "new.yaml", kubeconfig("https://new.invalid", "new"))
	if err := r.Rescan(); err != nil {
		t.Fatal(err)
	}
	if _, ok := r.Resolve("new"); !ok {
		t.Fatal("addition missing")
	}
	put(t, dir, "target.conf", "broken: [")
	if err := r.Rescan(); err == nil {
		t.Fatal("invalid snapshot accepted")
	}
	after, _ := r.Resolve("target")
	if after.Revision != second.Revision {
		t.Fatal("good snapshot lost")
	}
	if err := os.Remove(filepath.Join(dir, "target.conf")); err != nil {
		t.Fatal(err)
	}
	if err := r.Rescan(); err != nil {
		t.Fatal(err)
	}
	if _, ok := r.Resolve("account"); ok {
		t.Fatal("removed alias resolves")
	}
	snapshot := r.Snapshot()
	delete(snapshot, "management")
	if _, ok := r.Resolve("management"); !ok {
		t.Fatal("snapshot exposes registry map")
	}
}
func TestRegistryRejectsUnsafeAndAmbiguousConfigs(t *testing.T) {
	for _, tc := range []struct {
		name, data string
		identities map[string]config.Identity
	}{
		{"plugin", strings.Replace(kubeconfig("https://a.invalid", "secret"), "token: \"secret\"", "exec:\n      apiVersion: client.authentication.k8s.io/v1\n      command: malicious", 1), nil},
		{"external token", strings.Replace(kubeconfig("https://a.invalid", "secret"), "token: \"secret\"", "tokenFile: /secret/token", 1), nil},
		{"http", kubeconfig("http://a.invalid", "secret"), nil},
		{"proxy independent", kubeconfig("https://rancher.invalid/k8s/clusters/c-one", "secret"), map[string]config.Identity{"a": {IndependentAccess: true}}},
		{"alias collision", kubeconfig("https://a.invalid", "secret"), map[string]config.Identity{"other": {Aliases: []string{"a"}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			put(t, dir, "a.yaml", tc.data)
			r := New(config.Clusters{KubeconfigDirectory: dir, Identities: tc.identities}, nil)
			err := r.Rescan()
			if err == nil {
				t.Fatal("unsafe config accepted")
			}
			if strings.Contains(err.Error(), "secret") {
				t.Fatal("credential leaked")
			}
		})
	}
	dir := t.TempDir()
	put(t, dir, "a.yaml", kubeconfig("https://a.invalid", "x"))
	put(t, dir, "a.conf", kubeconfig("https://b.invalid", "x"))
	if err := New(config.Clusters{KubeconfigDirectory: dir}, nil).Rescan(); err == nil {
		t.Fatal("duplicate canonical IDs accepted")
	}
}
func TestConcurrentRegistryReadsAndScans(t *testing.T) {
	dir := t.TempDir()
	put(t, dir, "a.yaml", kubeconfig("https://a.invalid", "x"))
	r := New(config.Clusters{KubeconfigDirectory: dir}, nil)
	if err := r.Rescan(); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				r.Resolve("a")
				r.Snapshot()
				if err := r.Rescan(); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
}
