// Package parsing assembles bounded per-stream messages and applies shared rules.
package parsing

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"sync"
	"time"

	"cd-snoop/internal/adapters"
	"cd-snoop/internal/config"
	"cd-snoop/internal/matcher"
	"cd-snoop/internal/models"
)

type streamKey struct{ source, parser, cluster, namespace, pod, container, stream string }
type pending struct {
	base      models.LogRecord
	frame     adapters.Frame
	text      string
	lines     int
	truncated bool
	last      time.Time
	seq       uint64
	emitted   map[string]bool
}

// Processor owns all mutable assembly state. Emit and Notice run synchronously
// under its mutex to preserve first-observation/update ordering; they must not
// reenter Processor. Backpressure is intentional and memory remains bounded.
type Processor struct {
	mu      sync.Mutex
	limits  config.Parsing
	rules   []matcher.Rule
	streams map[streamKey]*pending
	seq     uint64
	resolve func(string) (string, bool)
	emit    func(models.ParsedEvent)
	notice  func(string)
}

func New(limits config.Parsing, rules []matcher.Rule, resolve func(string) (string, bool), emit func(models.ParsedEvent), notice func(string)) *Processor {
	copied := make([]matcher.Rule, len(rules))
	for i, r := range rules {
		r.MatchAll = append([]string(nil), r.MatchAll...)
		r.MatchAny = append([]string(nil), r.MatchAny...)
		copied[i] = r
	}
	if emit == nil {
		emit = func(models.ParsedEvent) {}
	}
	if notice == nil {
		notice = func(string) {}
	}
	return &Processor{limits: limits, rules: copied, streams: map[streamKey]*pending{}, resolve: resolve, emit: emit, notice: notice}
}
func (p *Processor) Push(ctx context.Context, r models.LogRecord) error {
	return p.PushAt(ctx, r, time.Now())
}

// PushAt permits deterministic idle-time tests without sleeping.
func (p *Processor) PushAt(ctx context.Context, r models.LogRecord, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.Parser != "spinnaker" && r.Parser != "argocd" {
		return fmt.Errorf("unsupported log parser")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	key := streamKey{r.Source, r.Parser, r.Cluster, r.Namespace, r.PodUID, r.Container, r.StreamID}
	if key.pod == "" {
		key.pod = r.Pod
	}
	f := adapters.Parse(r.Parser, r.Message)
	f.TargetEndpoint = SafeEndpoint(f.TargetEndpoint)
	f.TargetAlias = Redact(f.TargetAlias)
	f.Application = Redact(f.Application)
	f.ExecutionID = Redact(f.ExecutionID)
	current := p.streams[key]
	if current != nil && now.Sub(current.last) >= p.limits.IdleTimeout.Value() {
		p.publish(current, true)
		delete(p.streams, key)
		current = nil
	}
	if current == nil || !f.Continuation {
		if current != nil {
			p.publish(current, true)
		}
		if current == nil && len(p.streams) >= p.limits.MaxStreams {
			p.evict()
		}
		p.seq++
		r.Message = ""
		current = &pending{base: r, frame: f, last: now, seq: p.seq, emitted: map[string]bool{}}
		// Never retain the raw input in the frame after it has been sanitized below.
		current.frame.Message = ""
		p.streams[key] = current
	} else {
		if current.frame.TargetAlias == "" {
			current.frame.TargetAlias = f.TargetAlias
		}
		if current.frame.TargetEndpoint == "" {
			current.frame.TargetEndpoint = f.TargetEndpoint
		}
		if current.frame.Application == "" {
			current.frame.Application = f.Application
		}
		if current.frame.ExecutionID == "" {
			current.frame.ExecutionID = f.ExecutionID
		}
	}
	current.last = now
	if !current.truncated {
		clean := Redact(f.Message)
		parts := strings.Split(clean, "\n")
		for _, line := range parts {
			extra := len(line)
			if current.lines > 0 {
				extra++
			}
			if current.lines >= p.limits.MaxLines || len(current.text)+extra > p.limits.MaxBytes {
				room := p.limits.MaxBytes - len(current.text)
				if current.lines < p.limits.MaxLines && room > 0 {
					if current.lines > 0 {
						current.text += "\n"
						room--
					}
					if room > 0 {
						current.text += line[:min(room, len(line))]
					}
					current.lines++
				}
				current.truncated = true
				p.notice("multiline_truncated")
				break
			}
			if current.lines > 0 {
				current.text += "\n"
			}
			current.text += line
			current.lines++
		}
		p.publish(current, false)
	}
	return nil
}
func (p *Processor) evict() {
	var oldest streamKey
	var value *pending
	for key, v := range p.streams {
		if value == nil || v.last.Before(value.last) || (v.last.Equal(value.last) && v.seq < value.seq) {
			oldest = key
			value = v
		}
	}
	if value != nil {
		value.truncated = true
		p.publish(value, true)
		delete(p.streams, oldest)
		p.notice("multiline_stream_capacity_exceeded")
	}
}
func (p *Processor) publish(v *pending, final bool) {
	for _, rule := range p.rules {
		if !matcher.Match(rule, v.text+"\n"+v.frame.TargetEndpoint) {
			continue
		}
		endpoint := SafeEndpoint(v.frame.TargetEndpoint)
		if endpoint == "" {
			for _, candidate := range urls.FindAllString(v.text, -1) {
				if endpoint = SafeEndpoint(candidate); endpoint != "" {
					break
				}
			}
		}
		target := ""
		if p.resolve != nil {
			if v.frame.TargetAlias != "" {
				target, _ = p.resolve(v.frame.TargetAlias)
			}
			if endpoint != "" {
				endpointTarget, ok := p.resolve(endpoint)
				if !ok {
					for _, path := range []string{"/openapi/", "/readyz", "/version", "/apis/", "/api/"} {
						if i := strings.Index(endpoint, path); i > 0 {
							endpointTarget, ok = p.resolve(endpoint[:i])
							if ok {
								break
							}
						}
					}
				}
				if ok {
					if target != "" && target != endpointTarget {
						target = ""
						p.notice("ambiguous_target_identity")
					} else {
						target = endpointTarget
					}
				}
			}
		}
		mode := "unknown"
		if strings.Contains(endpoint, "/k8s/clusters/") {
			mode = "rancher-proxy"
		}
		component := "clouddriver"
		if v.base.Parser == "argocd" {
			component = "application-controller"
		}
		id := sha256.Sum256([]byte(fmt.Sprintf("%s/%s/%s/%s/%s/%d/%s", v.base.Source, v.base.Cluster, v.base.PodUID, v.base.Container, v.base.Timestamp.UTC().Format(time.RFC3339Nano), v.seq, rule.Name)))
		p.emit(models.ParsedEvent{DiagnosticEvent: models.DiagnosticEvent{
			ID: fmt.Sprintf("%x", id[:16]), Timestamp: v.base.Timestamp, Source: v.base.Source, Component: component, SourceCluster: v.base.Cluster, SourceNamespace: v.base.Namespace, SourcePod: v.base.Pod, SourcePodUID: v.base.PodUID, SourceContainer: v.base.Container, SourceNode: v.base.Node,
			TargetCluster: target, TargetEndpoint: endpoint, ConnectionMode: mode, Application: Redact(v.frame.Application), ExecutionID: Redact(v.frame.ExecutionID), Category: rule.Category, Error: v.text, Workflow: rule.Workflow,
		}, Rule: rule.Name, Level: v.frame.Level, TargetAlias: Redact(v.frame.TargetAlias), Lines: v.lines, Truncated: v.truncated, Final: final, Update: v.emitted[rule.Name]})
		v.emitted[rule.Name] = true
	}
}
func (p *Processor) Expire(now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for key, v := range p.streams {
		if now.Sub(v.last) >= p.limits.IdleTimeout.Value() {
			p.publish(v, true)
			delete(p.streams, key)
		}
	}
}
func (p *Processor) Flush() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for key, v := range p.streams {
		p.publish(v, true)
		delete(p.streams, key)
	}
}
