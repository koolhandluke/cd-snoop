package watcher

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cd-snoop/internal/cluster"
	"cd-snoop/internal/config"
	"cd-snoop/internal/models"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
)

func TestManagerRegistryRotationAndReaddition(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "management.yaml")
	put := func(token string) {
		t.Helper()
		data := fmt.Sprintf(`apiVersion: v1
kind: Config
current-context: default
clusters:
- name: c
  cluster:
    server: https://api.invalid
contexts:
- name: default
  context:
    cluster: c
    user: u
users:
- name: u
  user:
    token: %s
`, token)
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	registry := cluster.New(config.Clusters{KubeconfigDirectory: dir}, func(rc *rest.Config) (kubernetes.Interface, error) {
		return fake.NewSimpleClientset(runningPod(rc.BearerToken, rc.BearerToken)), nil
	})
	// Start without a configured cluster, then discover it while the manager runs.
	if err := registry.Rescan(); err != nil {
		t.Fatal(err)
	}
	out := make(chan models.LogRecord, 16)
	w := config.Defaults().Watcher
	w.RetryMin = config.Duration(10 * time.Millisecond)
	m := Manager{Registry: registry, Sources: []config.Source{{Name: "cd", Cluster: "management", Namespace: "ns", Selector: "app=cd", Parser: "argocd", Containers: []string{"main"}}}, Limits: w, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Open: func(context.Context, kubernetes.Interface, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader("2026-12-13T12:00:00Z hello\n")), nil
	}, Sink: func(ctx context.Context, r models.LogRecord) error {
		select {
		case out <- r:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); m.Run(ctx) }()
	put("first")
	if err := registry.Rescan(); err != nil {
		t.Fatal(err)
	}
	awaitRecord(t, out, "first")
	put("rotated")
	if err := registry.Rescan(); err != nil {
		t.Fatal(err)
	}
	awaitRecord(t, out, "rotated")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := registry.Rescan(); err != nil {
		t.Fatal(err)
	}
	put("readded")
	if err := registry.Rescan(); err != nil {
		t.Fatal(err)
	}
	awaitRecord(t, out, "readded")
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("manager shutdown blocked")
	}
}
