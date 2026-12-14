package watcher

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"cd-snoop/internal/cluster"
	"cd-snoop/internal/config"
	"cd-snoop/internal/models"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
)

func runningPod(name, uid string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: types.UID(uid), Labels: map[string]string{"app": "cd"}}, Spec: corev1.PodSpec{NodeName: "node", Containers: []corev1.Container{{Name: "main"}, {Name: "sidecar"}}}, Status: corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "main", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}, {Name: "sidecar", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}}}
}
func awaitRecord(t *testing.T, ch <-chan models.LogRecord, pod string) models.LogRecord {
	t.Helper()
	timer := time.NewTimer(4 * time.Second)
	defer timer.Stop()
	for {
		select {
		case r := <-ch:
			if r.Pod == pod {
				return r
			}
		case <-timer.C:
			t.Fatalf("no record from %s", pod)
			return models.LogRecord{}
		}
	}
}
func TestSourceDiscoveryReplacementAndShutdown(t *testing.T) {
	for _, parser := range []string{"spinnaker", "argocd"} {
		t.Run(parser, func(t *testing.T) {
			client := fake.NewSimpleClientset(runningPod("old", "old-uid"))
			out := make(chan models.LogRecord, 16)
			open := func(ctx context.Context, _ kubernetes.Interface, ns, pod string, o *corev1.PodLogOptions) (io.ReadCloser, error) {
				if ns != "ns" || o.Container != "main" {
					t.Errorf("unexpected selection: %s %s", ns, o.Container)
				}
				return io.NopCloser(strings.NewReader("2026-12-13T12:00:00Z test\n")), nil
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			w := config.Defaults().Watcher
			w.RetryMin = config.Duration(10 * time.Millisecond)
			s := Source{Config: config.Source{Name: parser, Parser: parser, Namespace: "ns", Selector: "app=cd", Containers: []string{"main"}}, Limits: w, Entry: cluster.Entry{ID: "canonical", Client: client}, Open: open, Sink: func(ctx context.Context, r models.LogRecord) error {
				select {
				case out <- r:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
			go func() { done <- s.Run(ctx) }()
			r := awaitRecord(t, out, "old")
			if r.Cluster != "canonical" || r.Parser != parser || r.PodUID != "old-uid" || r.Node != "node" {
				t.Fatal("metadata lost")
			}
			if err := client.CoreV1().Pods("ns").Delete(ctx, "old", metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := client.CoreV1().Pods("ns").Create(ctx, runningPod("new", "new-uid"), metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			awaitRecord(t, out, "new")
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("shutdown blocked")
			}
		})
	}
}
func TestSourceStreamLimitAndContainerRestart(t *testing.T) {
	p := runningPod("first", "a")
	client := fake.NewSimpleClientset(p, runningPod("second", "b"))
	var mu sync.Mutex
	active, peak, opens := 0, 0, 0
	opened := make(chan struct{}, 16)
	open := func(ctx context.Context, _ kubernetes.Interface, _, _ string, _ *corev1.PodLogOptions) (io.ReadCloser, error) {
		reader, writer := io.Pipe()
		mu.Lock()
		active++
		opens++
		peak = max(peak, active)
		mu.Unlock()
		opened <- struct{}{}
		return &trackedReader{ReadCloser: reader, close: func() { mu.Lock(); active--; mu.Unlock(); writer.Close() }}, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	w := config.Defaults().Watcher
	w.MaxStreams = 1
	s := Source{Config: config.Source{Name: "cd", Namespace: "ns", Selector: "app=cd", Containers: []string{"main"}}, Limits: w, Entry: cluster.Entry{Client: client}, Open: open, Sink: func(context.Context, models.LogRecord) error { return nil }, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	go func() { done <- s.Run(ctx) }()
	select {
	case <-opened:
	case <-time.After(3 * time.Second):
		t.Fatal("no initial stream")
	}
	// Sorted UID keys choose first pod. A changed restart count must replace its stream.
	p.Status.ContainerStatuses[0].RestartCount++
	if _, err := client.CoreV1().Pods("ns").UpdateStatus(ctx, p, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-opened:
	case <-time.After(3 * time.Second):
		t.Fatal("container restart did not replace stream")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown blocked")
	}
	mu.Lock()
	defer mu.Unlock()
	if peak > 1 || opens != 2 {
		t.Fatalf("peak=%d opens=%d", peak, opens)
	}
}

// Account for resource closure synchronously, not a scheduled cancellation
// goroutine, so peak usage measures open streams rather than scheduler timing.
type trackedReader struct {
	io.ReadCloser
	once  sync.Once
	close func()
}

func (r *trackedReader) Close() error { r.once.Do(r.close); return r.ReadCloser.Close() }
