// Package incident implements in-memory leading-edge correlation and scheduling.
package incident

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"cd-snoop/internal/config"
	"cd-snoop/internal/models"
	"cd-snoop/internal/parsing"
)

var (
	ErrCapacity      = errors.New("incident or observation capacity exceeded")
	ErrQueueFull     = errors.New("investigation queue full")
	ErrStopped       = errors.New("scheduler stopped")
	ErrUnknownUpdate = errors.New("observation update no longer retained")
)

type Check struct {
	PodUID                                                string
	Started, Finished                                     time.Time
	Name, Outcome, Detail                                 string
	Cluster, Namespace, Pod, Node, Container, Perspective string
	Stdout, Stderr                                        string
	StatusCode, ExitCode                                  int
	Bytes                                                 int64
	RemoteIP                                              string
	DNS, TCP, TLS, TTFB, Transfer                         time.Duration
	Duration                                              time.Duration
}
type Result struct {
	Partial        bool
	Reason         string
	Checks         []Check
	Classification string
	Limitations    []string
}
type Incident struct {
	ID                            string
	State                         string // queued, investigating, completed, partial, cancelled
	FirstSeen, LastSeen, Finished time.Time
	Count                         uint64
	Observations                  []models.ParsedEvent
	Result                        Result
}

// Investigator must honor cancellation/deadlines. A worker stays occupied until
// it returns; detached goroutines would break the bounded-concurrency guarantee.
type Investigator func(context.Context, Incident) (Result, error)
type key struct{ target, path, category, workflow string }
type entry struct {
	Incident
	key          key
	observations map[string]int
}
type reference struct {
	id    string
	index int
}
type Engine struct {
	mu                           sync.Mutex
	cfg                          config.Controller
	investigate                  Investigator
	queue                        chan string
	items                        map[string]*entry
	latest                       map[key]string
	observations                 map[string]reference
	seq                          uint64
	running, stopped             bool
	now                          func() time.Time
	observer                     func(Incident)
	startedTotal, completedTotal uint64
}

func New(cfg config.Controller, investigate Investigator, observer ...func(Incident)) (*Engine, error) {
	if cfg.Workers <= 0 || cfg.QueueSize <= 0 || cfg.MaxIncidents <= 0 || cfg.MaxObservations <= 0 || cfg.MaxEvidenceBytes <= 0 || cfg.CorrelationWindow <= 0 || cfg.IncidentRetention <= 0 || cfg.InvestigationTimeout <= 0 {
		return nil, errors.New("invalid incident settings")
	}
	if investigate == nil {
		return nil, errors.New("investigator required")
	}
	var notify func(Incident)
	if len(observer) > 0 {
		notify = observer[0]
	}
	return &Engine{observer: notify, cfg: cfg, investigate: investigate, queue: make(chan string, cfg.QueueSize), items: map[string]*entry{}, latest: map[key]string{}, observations: map[string]reference{}, now: time.Now}, nil
}
func correlationKey(e models.ParsedEvent) key {
	target := e.TargetCluster
	// Unknown identities must not collapse unrelated sources into one incident.
	if target == "" {
		target = "unknown:" + e.SourcePod + "/" + e.SourceCluster + "/" + e.Source + "/" + e.SourceNamespace + "/" + e.SourcePodUID + "/" + e.TargetAlias
	}
	path := parsing.SafeEndpoint(e.TargetEndpoint)
	if u, err := url.Parse(path); err == nil && u.Host != "" {
		// Preserve Rancher cluster proxy prefixes; strip only known API resources.
		for _, prefix := range []string{"/openapi/", "/readyz", "/version", "/apis/", "/api/"} {
			if i := strings.Index(u.Path, prefix); i >= 0 {
				u.Path = u.Path[:i]
				break
			}
		}
		path = u.String()
	}
	if path == "" {
		path = "unknown:" + e.SourceCluster + "/" + e.Source
	}
	return key{target, e.SourceCluster + "/" + e.ConnectionMode + "/" + path, e.Category, e.Workflow}
}
func (s *Engine) clean(e models.ParsedEvent) models.ParsedEvent {
	// Bound every retained string, not only the error body.
	bound := func(v string) string {
		v = parsing.Redact(v)
		if len(v) > s.cfg.MaxEvidenceBytes {
			return v[:s.cfg.MaxEvidenceBytes]
		}
		return v
	}
	e.Error = bound(e.Error)
	e.TargetEndpoint = parsing.SafeEndpoint(bound(e.TargetEndpoint))
	fields := []*string{&e.ID, &e.Source, &e.Component, &e.SourceCluster, &e.SourceNamespace, &e.SourcePod, &e.SourcePodUID, &e.SourceContainer, &e.SourceNode, &e.TargetCluster, &e.ConnectionMode, &e.Application, &e.ExecutionID, &e.Category, &e.Workflow, &e.Rule, &e.Level, &e.TargetAlias}
	for _, f := range fields {
		*f = bound(*f)
	}
	return e
}

// Submit never waits for a worker. Admission errors are explicit so overload is
// visible. Arrival time defines the fixed correlation window, not log timestamps.
func (s *Engine) Submit(e models.ParsedEvent) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return "", ErrStopped
	}
	if e.ID == "" {
		return "", errors.New("observation ID required")
	}
	s.expire(s.now())
	e = s.clean(e)
	if ref, ok := s.observations[e.ID]; ok {
		v := s.items[ref.id]
		v.Observations[ref.index] = e
		v.LastSeen = s.now()
		s.notify(v)
		return v.ID, nil
	}
	if e.Update {
		return "", ErrUnknownUpdate
	}
	now := s.now()
	s.expire(now)
	k := correlationKey(e)
	if v := s.items[s.latest[k]]; v != nil && (v.State == "queued" || v.State == "investigating" || now.Sub(v.FirstSeen) < s.cfg.CorrelationWindow.Value()) {
		if len(v.Observations) >= s.cfg.MaxObservations {
			return v.ID, ErrCapacity
		}
		s.add(v, e)
		v.LastSeen = now
		s.notify(v)
		return v.ID, nil
	}
	if len(s.items) >= s.cfg.MaxIncidents {
		return "", ErrCapacity
	}
	s.seq++
	id := fmt.Sprintf("CDS-%d", s.seq)
	v := &entry{Incident: Incident{ID: id, State: "queued", FirstSeen: now, LastSeen: now}, key: k, observations: map[string]int{}}
	// Publish under the same lock as admission; workers cannot see a half-built incident.
	select {
	case s.queue <- id:
	default:
		return "", ErrQueueFull
	}
	s.items[id] = v
	s.latest[k] = id
	s.add(v, e)
	return id, nil
}
func (s *Engine) add(v *entry, e models.ParsedEvent) {
	i := len(v.Observations)
	v.Observations = append(v.Observations, e)
	v.observations[e.ID] = i
	s.observations[e.ID] = reference{v.ID, i}
	v.Count++
}
func clone(v *entry) Incident {
	c := v.Incident
	c.Observations = append([]models.ParsedEvent(nil), c.Observations...)
	c.Result.Limitations = append([]string(nil), c.Result.Limitations...)
	c.Result.Checks = append([]Check(nil), c.Result.Checks...)
	return c
}
func (s *Engine) Snapshot() []Incident {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Incident, 0, len(s.items))
	for _, v := range s.items {
		out = append(out, clone(v))
	}
	return out
}
func (s *Engine) expire(now time.Time) {
	for id, v := range s.items {
		if !v.Finished.IsZero() && now.Sub(v.Finished) >= s.cfg.IncidentRetention.Value() {
			for obs := range v.observations {
				delete(s.observations, obs)
			}
			if s.latest[v.key] == id {
				delete(s.latest, v.key)
			}
			delete(s.items, id)
		}
	}
}
func (s *Engine) Expire(now time.Time) { s.mu.Lock(); defer s.mu.Unlock(); s.expire(now) }

// Run can be called once. Cancellation rejects new work, cancels active checks,
// waits for cooperative investigators and marks unstarted queued work cancelled.
func (s *Engine) Run(ctx context.Context) error {
	s.mu.Lock()
	if s.running || s.stopped {
		s.mu.Unlock()
		return errors.New("scheduler can only run once")
	}
	s.running = true
	s.mu.Unlock()
	var wg sync.WaitGroup
	for range s.cfg.Workers {
		wg.Add(1)
		go func() { defer wg.Done(); s.worker(ctx) }()
	}
	<-ctx.Done()
	s.mu.Lock()
	s.stopped = true
	s.mu.Unlock()
	wg.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, v := range s.items {
		if v.State == "queued" {
			v.State = "cancelled"
			v.Finished = s.now()
			v.Result = Result{Partial: true, Reason: "shutdown"}
			s.notify(v)
		}
	}
	return nil
}
func (s *Engine) worker(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case id := <-s.queue:
			s.mu.Lock()
			v := s.items[id]
			if ctx.Err() != nil {
				s.mu.Unlock()
				return
			}
			v.State = "investigating"
			s.startedTotal++
			input := clone(v)
			s.mu.Unlock()
			runCtx, cancel := context.WithTimeout(ctx, s.cfg.InvestigationTimeout.Value())
			result, err := s.invoke(runCtx, input)
			reason := ""
			if runCtx.Err() != nil {
				reason = "timeout"
				if ctx.Err() != nil {
					reason = "shutdown"
				}
			} else if err != nil {
				reason = "investigator_failed"
			}
			cancel()
			// Keep partial evidence; never retain arbitrary error strings or panic values.
			if len(result.Checks) > s.cfg.MaxObservations {
				result.Checks = result.Checks[:s.cfg.MaxObservations]
				result.Partial = true
			}
			for i := range result.Checks {
				c := &result.Checks[i]
				for _, field := range []*string{&c.PodUID, &c.Cluster, &c.Namespace, &c.Pod, &c.Node, &c.Container, &c.Perspective, &c.Stdout, &c.Stderr, &c.RemoteIP} {
					*field = parsing.Redact(*field)
					if len(*field) > s.cfg.MaxEvidenceBytes {
						*field = (*field)[:s.cfg.MaxEvidenceBytes]
					}
				}
				c.Name = parsing.Redact(c.Name)
				c.Detail = parsing.Redact(c.Detail)
				if len(c.Detail) > s.cfg.MaxEvidenceBytes {
					c.Detail = c.Detail[:s.cfg.MaxEvidenceBytes]
				}
				if len(c.Name) > 256 {
					c.Name = c.Name[:256]
				}
				switch c.Outcome {
				case "pass", "fail", "timeout", "unavailable", "unsupported", "skipped":
				default:
					c.Outcome = "unavailable"
					result.Partial = true
				}
			}
			if len(result.Limitations) > 32 {
				result.Limitations = result.Limitations[:32]
			}
			for i, v := range result.Limitations {
				v = parsing.Redact(v)
				if len(v) > 1024 {
					v = v[:1024]
				}
				result.Limitations[i] = v
			}
			result.Classification = parsing.Redact(result.Classification)
			if len(result.Classification) > 256 {
				result.Classification = result.Classification[:256]
			}
			if reason != "" {
				result.Partial = true
				result.Reason = reason
			} else {
				switch result.Reason {
				case "", "not_implemented", "limited_coverage":
				default:
					result.Reason = "incomplete"
				}
			}
			s.mu.Lock()
			v.Result = result
			v.State = "completed"
			if result.Partial {
				v.State = "partial"
			}
			if reason == "shutdown" {
				v.State = "cancelled"
			}
			v.Finished = s.now()
			s.completedTotal++
			s.notify(v)
			s.mu.Unlock()
		}
	}
}
func (s *Engine) invoke(ctx context.Context, i Incident) (r Result, err error) {
	defer func() {
		if recover() != nil {
			err = errors.New("investigator panic")
			r.Partial = true
		}
	}()
	return s.investigate(ctx, i)
}

// RunCheck enforces a cooperative per-check deadline inside the overall deadline.
func RunCheck(ctx context.Context, timeout time.Duration, name string, fn func(context.Context) (Check, error)) Check {
	started := time.Now()
	child, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	c, err := fn(child)
	c.Name = name
	c.Duration = time.Since(started)
	c.Started = started
	c.Finished = time.Now()
	if child.Err() != nil {
		c.Outcome = "timeout"
	} else if err != nil {
		c.Outcome = "fail"
		c.Detail = "check failed"
	}
	return c
}

// Observer runs under the incident lock; it must enqueue without waiting or
// reentering Engine. Only terminal snapshots are emitted, including late updates.
func (s *Engine) notify(v *entry) {
	if s.observer != nil && !v.Finished.IsZero() {
		s.observer(clone(v))
	}
}

type Stats struct {
	States             map[string]int
	Queue              int
	Started, Completed uint64
}

func (s *Engine) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := Stats{States: map[string]int{}, Queue: len(s.queue), Started: s.startedTotal, Completed: s.completedTotal}
	for _, e := range s.items {
		v.States[e.State]++
	}
	return v
}
