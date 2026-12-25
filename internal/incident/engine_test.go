package incident

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cd-snoop/internal/config"
	"cd-snoop/internal/matcher"
	"cd-snoop/internal/models"
	"cd-snoop/internal/parsing"
)

func event(id string) models.ParsedEvent {
	return models.ParsedEvent{DiagnosticEvent: models.DiagnosticEvent{ID: id, Source: "spinnaker", SourceCluster: "management", SourcePodUID: "pod", TargetCluster: "target", TargetEndpoint: "https://api.invalid/openapi/v2", ConnectionMode: "direct", Category: "network", Workflow: "connectivity"}}
}
func engine(t *testing.T, c config.Controller, f Investigator) *Engine {
	t.Helper()
	s, err := New(c, f)
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func start(t *testing.T, s *Engine) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	return func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(2 * time.Second):
			t.Error("scheduler shutdown blocked")
		}
	}
}
func wait(t *testing.T, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition not reached")
}
func TestLeadingEdgeAndHundredErrors(t *testing.T) {
	began := make(chan string, 1)
	release := make(chan struct{})
	var calls atomic.Int32
	s := engine(t, config.Defaults().Controller, func(ctx context.Context, i Incident) (Result, error) {
		calls.Add(1)
		began <- i.ID
		select {
		case <-release:
		case <-ctx.Done():
		}
		return Result{}, nil
	})
	stop := start(t, s)
	defer stop()
	id, err := s.Submit(event("first"))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-began:
		if got != id {
			t.Fatal("wrong incident")
		}
	case <-time.After(time.Second):
		t.Fatal("first event waited for correlation window")
	}
	var wg sync.WaitGroup
	for n := range 99 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e := event(fmt.Sprint(n))
			if n%2 == 0 {
				e.Source = "argocd"
			}
			got, err := s.Submit(e)
			if err != nil || got != id {
				t.Errorf("correlation failed %s %v", got, err)
			}
		}()
	}
	wg.Wait()
	update := event("first")
	update.Update = true
	update.Error = "expanded trace"
	s.Submit(update)
	snapshots := s.Snapshot()
	if len(snapshots) != 1 || snapshots[0].Count != 100 || calls.Load() != 1 {
		t.Fatalf("expected one run and 100 observations: %+v", snapshots)
	}
	close(release)
	wait(t, func() bool { return s.Snapshot()[0].State == "completed" })
	s.Submit(event("after-completion"))
	if calls.Load() != 1 {
		t.Fatal("correlated completed incident restarted")
	}
}
func TestWindowRetentionAndLateUpdates(t *testing.T) {
	c := config.Defaults().Controller
	now := time.Now()
	s := engine(t, c, func(context.Context, Incident) (Result, error) { return Result{}, nil })
	s.now = func() time.Time { return now }
	id, _ := s.Submit(event("one"))
	// Model finished work with a fake clock to test boundary policy deterministically.
	s.items[id].State = "completed"
	s.items[id].Finished = now
	now = now.Add(c.CorrelationWindow.Value())
	next, _ := s.Submit(event("two"))
	if next == id {
		t.Fatal("fixed window did not open a new incident")
	}
	e := event("one")
	e.Update = true
	got, _ := s.Submit(e)
	if got != id {
		t.Fatal("late evidence moved incident")
	}
	now = now.Add(c.IncidentRetention.Value())
	s.Expire(now)
	if _, err := s.Submit(e); !errors.Is(err, ErrUnknownUpdate) {
		t.Fatal("expired update created new investigation")
	}
	if len(s.Snapshot()) != 1 {
		t.Fatal("queued work expired")
	}
}
func TestCapacityAndKeys(t *testing.T) {
	c := config.Defaults().Controller
	c.QueueSize = 1
	c.MaxObservations = 1
	s := engine(t, c, func(context.Context, Incident) (Result, error) { return Result{}, nil })
	s.Submit(event("one"))
	if _, err := s.Submit(event("two")); !errors.Is(err, ErrCapacity) {
		t.Fatal("evidence cap not enforced")
	}
	other := event("other")
	other.TargetCluster = "another"
	if _, err := s.Submit(other); !errors.Is(err, ErrQueueFull) {
		t.Fatal("queue overflow not reported")
	}
	if len(s.Snapshot()) != 1 {
		t.Fatal("rejected job retained")
	}
	a, b := event("a"), event("b")
	b.ConnectionMode = "rancher-proxy"
	if correlationKey(a) == correlationKey(b) {
		t.Fatal("paths merged")
	}
	b = a
	b.Category = "tls"
	if correlationKey(a) == correlationKey(b) {
		t.Fatal("categories merged")
	}
	b = a
	b.TargetEndpoint = "https://api.invalid/openapi/v3"
	if correlationKey(a) != correlationKey(b) {
		t.Fatal("equivalent API paths separated")
	}
	a.TargetCluster = ""
	b = a
	b.Source = "argocd"
	if correlationKey(a) == correlationKey(b) {
		t.Fatal("unknown targets merged")
	}
}
func TestTimeoutReleasesWorkerAndKeepsPartialEvidence(t *testing.T) {
	c := config.Defaults().Controller
	c.Workers = 1
	c.InvestigationTimeout = config.Duration(20 * time.Millisecond)
	var active, peak atomic.Int32
	var calls atomic.Int32
	s := engine(t, c, func(ctx context.Context, i Incident) (Result, error) {
		n := active.Add(1)
		defer active.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		calls.Add(1)
		<-ctx.Done()
		return Result{Checks: []Check{{Name: "partial", Outcome: "pass", Detail: "token=secret"}}}, ctx.Err()
	})
	for n := range 3 {
		e := event(fmt.Sprint(n))
		e.TargetCluster = fmt.Sprint(n)
		if _, err := s.Submit(e); err != nil {
			t.Fatal(err)
		}
	}
	stop := start(t, s)
	defer stop()
	wait(t, func() bool {
		items := s.Snapshot()
		for _, i := range items {
			if i.State != "partial" {
				return false
			}
		}
		return true
	})
	if calls.Load() != 3 || peak.Load() != 1 {
		t.Fatal("worker capacity not respected/released")
	}
	for _, i := range s.Snapshot() {
		if i.Result.Reason != "timeout" || len(i.Result.Checks) != 1 || i.Result.Checks[0].Detail == "token=secret" {
			t.Fatal("partial evidence missing or unsafe")
		}
	}
}
func TestShutdownPanicAndCheckDeadline(t *testing.T) {
	c := config.Defaults().Controller
	c.Workers = 1
	began := make(chan struct{})
	s := engine(t, c, func(ctx context.Context, _ Incident) (Result, error) {
		close(began)
		<-ctx.Done()
		return Result{}, ctx.Err()
	})
	s.Submit(event("one"))
	e := event("two")
	e.TargetCluster = "two"
	s.Submit(e)
	stop := start(t, s)
	<-began
	stop()
	for _, i := range s.Snapshot() {
		if i.State != "cancelled" {
			t.Fatal("unfinished work not cancelled")
		}
	}
	if _, err := s.Submit(event("late")); !errors.Is(err, ErrStopped) {
		t.Fatal("admitted after shutdown")
	}
	check := RunCheck(context.Background(), time.Millisecond, "dns", func(ctx context.Context) (Check, error) { <-ctx.Done(); return Check{}, ctx.Err() })
	if check.Outcome != "timeout" {
		t.Fatal("check deadline ignored")
	}
	p := engine(t, c, func(context.Context, Incident) (Result, error) { panic("secret") })
	stopP := start(t, p)
	defer stopP()
	p.Submit(event("panic"))
	wait(t, func() bool { return p.Snapshot()[0].State == "partial" })
	if p.Snapshot()[0].Result.Reason != "investigator_failed" {
		t.Fatal("panic not contained")
	}
}

func TestActiveIncidentOutlivesWindowAndSnapshotsAreOwned(t *testing.T) {
	c := config.Defaults().Controller
	now := time.Now()
	s := engine(t, c, func(context.Context, Incident) (Result, error) { return Result{}, nil })
	s.now = func() time.Time { return now }
	id, _ := s.Submit(event("first"))
	s.items[id].State = "investigating"
	now = now.Add(2 * c.CorrelationWindow.Value())
	next, err := s.Submit(event("later"))
	if err != nil || next != id {
		t.Fatal("active work was superseded")
	}
	copy := s.Snapshot()
	copy[0].Observations[0].Error = "changed"
	if s.Snapshot()[0].Observations[0].Error == "changed" {
		t.Fatal("snapshot exposed owned evidence")
	}
}

func TestParserToSchedulerForEitherPlatform(t *testing.T) {
	for _, platform := range []string{"spinnaker", "argocd"} {
		t.Run(platform, func(t *testing.T) {
			s := engine(t, config.Defaults().Controller, func(context.Context, Incident) (Result, error) {
				return Result{Partial: true, Reason: "not_implemented"}, nil
			})
			p := parsing.New(config.Defaults().Parsing, []matcher.Rule{{Name: "api", Category: "network", Workflow: "connectivity", MatchAll: []string{"/openapi/"}, MatchAny: []string{"timeout"}}}, nil, func(e models.ParsedEvent) {
				if _, err := s.Submit(e); err != nil {
					t.Error(err)
				}
			}, nil)
			r := models.LogRecord{Parser: platform, Source: platform, PodUID: "pod", Container: "main", Message: "ERROR GET https://api.invalid/openapi/v2 timeout"}
			if err := p.Push(context.Background(), r); err != nil {
				t.Fatal(err)
			}
			if len(s.Snapshot()) != 1 {
				t.Fatal("first match not admitted immediately")
			}
			r.Message = "  at client.call(Client.java:42)"
			p.Push(context.Background(), r)
			p.Flush()
			i := s.Snapshot()[0]
			if i.Count != 1 || len(i.Observations) != 1 || !i.Observations[0].Final {
				t.Fatal("multiline updates scheduled duplicate work")
			}
		})
	}
}
