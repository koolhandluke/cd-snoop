// Package reporter publishes bounded, redacted terminal incident snapshots.
package reporter

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"cd-snoop/internal/config"
	"cd-snoop/internal/incident"
	"cd-snoop/internal/parsing"
)

type payload struct {
	json  []byte
	slack string
}
type Service struct {
	session               string
	mu                    sync.Mutex
	closed                bool
	jsonQueue, slackQueue chan payload
	metrics               *Metrics
	settings              config.Reporting
	out                   io.Writer
	webhook               string
	client                *http.Client
	ctx                   context.Context
	cancel                context.CancelFunc
	done                  chan struct{}
}

// New reads the webhook from a mounted Secret. Tests may substitute a client
// transport; no test or startup path sends real Slack messages.
func New(c config.Reporting, out io.Writer, m *Metrics) (*Service, error) {
	if c.QueueSize < 1 || c.MaxReportBytes < 1024 || c.DeliveryTimeout <= 0 {
		return nil, errors.New("invalid reporter settings")
	}
	if m == nil {
		m = &Metrics{}
	}
	sessionBytes := make([]byte, 16)
	if _, err := rand.Read(sessionBytes); err != nil {
		return nil, errors.New("cannot create report session")
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Service{session: hex.EncodeToString(sessionBytes), metrics: m, settings: c, out: out, ctx: ctx, cancel: cancel, done: make(chan struct{}), client: &http.Client{Timeout: c.DeliveryTimeout.Value(), CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	if c.Slack.Enabled {
		b, err := os.ReadFile(c.Slack.WebhookFile)
		if err != nil {
			cancel()
			return nil, errors.New("cannot read Slack webhook Secret")
		}
		s.webhook = strings.TrimSpace(string(b))
		u, err := url.Parse(s.webhook)
		if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.Fragment != "" {
			cancel()
			return nil, errors.New("invalid Slack webhook Secret")
		}
	}
	var wg sync.WaitGroup
	if c.JSON.Enabled {
		s.jsonQueue = make(chan payload, c.QueueSize)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for p := range s.jsonQueue {
				if s.ctx.Err() != nil {
					return
				}
				_, err := s.out.Write(append(p.json, '\n'))
				if err != nil {
					s.metrics.JSONFailed.Add(1)
				} else {
					s.metrics.JSONSent.Add(1)
				}
			}
		}()
	}
	if c.Slack.Enabled {
		s.slackQueue = make(chan payload, c.QueueSize)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for p := range s.slackQueue {
				if s.ctx.Err() != nil {
					return
				}
				if s.deliver(p.slack) != nil {
					s.metrics.SlackFailed.Add(1)
				} else {
					s.metrics.SlackSent.Add(1)
				}
			}
		}()
	}
	go func() { wg.Wait(); close(s.done) }()
	return s, nil
}

// Offer is bounded and nonblocking, suitable for the scheduler's observer.
func (s *Service) Offer(i incident.Incident) {
	p := build(i, s.settings.MaxReportBytes, s.session)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	if s.jsonQueue != nil {
		select {
		case s.jsonQueue <- p:
		default:
			s.metrics.JSONDropped.Add(1)
		}
	}
	if s.slackQueue != nil {
		select {
		case s.slackQueue <- p:
		default:
			s.metrics.SlackDropped.Add(1)
		}
	}
}
func (s *Service) Close(ctx context.Context) error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		if s.jsonQueue != nil {
			close(s.jsonQueue)
		}
		if s.slackQueue != nil {
			close(s.slackQueue)
		}
	}
	s.mu.Unlock()
	select {
	case <-s.done:
		s.cancel()
		return nil
	case <-ctx.Done():
		s.cancel()
		return ctx.Err()
	}
}
func sanitize(v any) any {
	switch x := v.(type) {
	case string:
		x = parsing.Redact(x)
		if len(x) > 1024 {
			x = x[:1024]
		}
		return x
	case []any:
		for i, v := range x {
			x[i] = sanitize(v)
		}
	case map[string]any:
		for k, v := range x {
			x[k] = sanitize(v)
		}
	}
	return v
}
func build(i incident.Incident, maxBytes int, session ...string) payload {
	sessionID := ""
	if len(session) > 0 {
		sessionID = session[0]
	}
	// Bound collections before serializing; incidents may have much larger buffers.
	truncated := false
	if len(i.Observations) > 16 {
		i.Observations = i.Observations[:16]
		truncated = true
	}
	if len(i.Result.Checks) > 32 {
		i.Result.Checks = i.Result.Checks[:32]
		truncated = true
	}
	raw, _ := json.Marshal(i)
	var doc map[string]any
	json.Unmarshal(raw, &doc)
	sanitize(doc)
	envelope := map[string]any{"schemaVersion": 1, "sessionID": sessionID, "type": "incident-report", "incident": doc, "truncated": truncated}
	b, _ := json.Marshal(envelope)
	if len(b) > maxBytes {
		// Preserve valid JSON and essential incident facts rather than cutting bytes.
		envelope["truncated"] = true
		delete(doc, "Observations")
		delete(doc, "Result")
		doc["Classification"] = sanitize(i.Result.Classification)
		doc["Reason"] = sanitize(i.Result.Reason)
		b, _ = json.Marshal(envelope)
	}
	if len(b) > maxBytes {
		safeID := parsing.Redact(i.ID)
		if len(safeID) > 128 {
			safeID = safeID[:128]
		}
		b, _ = json.Marshal(map[string]any{"schemaVersion": 1, "sessionID": sessionID, "type": "incident-report", "truncated": true, "incident": map[string]any{"ID": safeID, "Count": i.Count, "Partial": i.Result.Partial}})
	}
	text := fmt.Sprintf("CD Snoop %s: %s; observations=%d; suspected classification=%s; partial=%t. See the JSON incident report for evidence and coverage limits.", i.ID, i.State, i.Count, i.Result.Classification, i.Result.Partial)
	text = html.EscapeString(parsing.Redact(text))
	if len(text) > 2000 {
		text = text[:2000]
	}
	return payload{b, text}
}
func (s *Service) deliver(text string) error {
	body, _ := json.Marshal(map[string]any{"text": text, "unfurl_links": false, "unfurl_media": false})
	ctx, cancel := context.WithTimeout(s.ctx, s.settings.DeliveryTimeout.Value())
	defer cancel()
	for attempt := 0; attempt < 3; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.webhook, bytes.NewReader(body))
		if err != nil {
			return errors.New("Slack request failed")
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := s.client.Do(req)
		retry := err != nil
		if resp != nil {
			io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				return nil
			}
			retry = resp.StatusCode == 429 || resp.StatusCode >= 500
		}
		if !retry || attempt == 2 {
			return errors.New("Slack delivery failed")
		}
		timer := time.NewTimer(time.Duration(attempt+1) * 100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return errors.New("Slack delivery failed")
}
