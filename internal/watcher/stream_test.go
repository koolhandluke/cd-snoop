package watcher

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cd-snoop/internal/config"
	"cd-snoop/internal/models"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func TestReplayPreservesRepeatedIdenticalLines(t *testing.T) {
	c := cursor{seen: map[[32]byte]int{}}
	w := config.Defaults().Watcher
	a := "2026-12-13T12:00:00.123Z same\n"
	b := "2026-12-13T12:00:00.456Z next\n"
	var got []string
	sink := func(_ context.Context, r models.LogRecord) error { got = append(got, r.Message); return nil }
	c.consume(context.Background(), strings.NewReader(a+a), models.LogRecord{}, w, sink, func(string) {})
	o := c.options("main", 100)
	if o.SinceTime == nil || o.TailLines != nil || !o.Timestamps || !o.Follow {
		t.Fatal("invalid replay options")
	}
	c.consume(context.Background(), strings.NewReader(a+a+a+b), models.LogRecord{}, w, sink, func(string) {})
	if strings.Join(got, ",") != "same,same,same,next" {
		t.Fatalf("replay changed multiplicity: %v", got)
	}
}
func TestOversizeAndMalformedLinesDoNotPoisonStream(t *testing.T) {
	w := config.Defaults().Watcher
	w.MaxLineBytes = 1024
	c := cursor{seen: map[[32]byte]int{}}
	var got int
	notices := map[string]int{}
	c.consume(context.Background(), strings.NewReader(strings.Repeat("x", 10000)+"\nbad\n2026-12-13T12:00:00Z good\n"), models.LogRecord{}, w, func(context.Context, models.LogRecord) error { got++; return nil }, func(s string) { notices[s]++ })
	if got != 1 || notices["oversize_line_discarded"] != 1 || notices["invalid_timestamp_discarded"] != 1 {
		t.Fatalf("got=%d notices=%v", got, notices)
	}
}
func TestReplayMemoryBound(t *testing.T) {
	w := config.Defaults().Watcher
	w.ReplayLimit = 1
	c := cursor{seen: map[[32]byte]int{}}
	var overflow bool
	c.consume(context.Background(), strings.NewReader("2026-12-13T12:00:00Z one\n2026-12-13T12:00:00Z two\n"), models.LogRecord{}, w, func(context.Context, models.LogRecord) error { return nil }, func(s string) {
		if s == "replay_capacity_exceeded" {
			overflow = true
		}
	})
	if len(c.seen) != 1 || !overflow {
		t.Fatal("replay bound not enforced")
	}
}
func TestRealLogTransportReconnectAndReplay(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/namespaces/ns/pods/pod/log" {
			t.Errorf("wrong path: %s", r.URL.Path)
		}
		if r.URL.Query().Get("timestamps") != "true" || r.URL.Query().Get("container") != "main" {
			t.Error("missing log options")
		}
		n := calls.Add(1)
		if n == 1 {
			if r.URL.Query().Get("tailLines") != "100" {
				t.Error("initial tail missing")
			}
			io.WriteString(w, "2026-12-13T12:00:00.1Z old\n")
			return
		}
		if r.URL.Query().Get("sinceTime") == "" {
			t.Error("replay cursor missing")
		}
		io.WriteString(w, "2026-12-13T12:00:00.1Z old\n2026-12-13T12:00:01Z new\n")
	}))
	defer srv.Close()
	client, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	w := config.Defaults().Watcher
	w.RetryMin = config.Duration(time.Millisecond)
	w.RetryMax = config.Duration(5 * time.Millisecond)
	var got []string
	tail(ctx, client, models.LogRecord{Namespace: "ns", Pod: "pod", Container: "main"}, w, KubernetesLogs, func(_ context.Context, r models.LogRecord) error {
		got = append(got, r.Message)
		if r.Message == "new" {
			cancel()
		}
		return nil
	}, func(string) {})
	if strings.Join(got, ",") != "old,new" || calls.Load() < 2 {
		t.Fatalf("got=%v calls=%d", got, calls.Load())
	}
}
func TestTailCancellationClosesBody(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	reader, writer := io.Pipe()
	defer writer.Close()
	opened := make(chan struct{})
	done := make(chan struct{})
	open := func(context.Context, kubernetes.Interface, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
		close(opened)
		return reader, nil
	}
	go func() {
		defer close(done)
		tail(ctx, nil, models.LogRecord{}, config.Defaults().Watcher, open, func(context.Context, models.LogRecord) error { return nil }, func(string) {})
	}()
	<-opened
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("stream blocked on cancelled read")
	}
}
