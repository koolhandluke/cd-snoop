package reporter

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cd-snoop/internal/config"
	"cd-snoop/internal/incident"
	"cd-snoop/internal/models"
)

type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestReportRedactionAndBound(t *testing.T) {
	i := incident.Incident{ID: "CDS-1", State: "partial", Count: 100, Observations: []models.ParsedEvent{{DiagnosticEvent: models.DiagnosticEvent{Error: "Authorization: Bearer topsecret https://u:pw@host/path?token=query-secret"}}}, Result: incident.Result{Partial: true, Checks: []incident.Check{{Stdout: "password=secret-two"}}, Classification: "inconclusive"}}
	p := build(i, 65536)
	for _, s := range []string{"topsecret", "u:pw", "query-secret", "secret-two"} {
		if strings.Contains(string(p.json), s) {
			t.Fatalf("secret leaked: %s", s)
		}
	}
	i.ID = strings.Repeat("long", 2000)
	i.Result.Checks = make([]incident.Check, 50)
	for n := range i.Result.Checks {
		i.Result.Checks[n].Stdout = strings.Repeat("evidence", 1000)
	}
	p = build(i, 1024)
	if len(p.json) > 1024 || !json.Valid(p.json) || !strings.Contains(string(p.json), `"truncated":true`) {
		t.Fatal("invalid or oversized JSON report")
	}
}
func TestJSONCompletionAndLateUpdates(t *testing.T) {
	c := config.Defaults()
	var out bytes.Buffer
	m := &Metrics{}
	s, err := New(c.Reporting, &out, m)
	if err != nil {
		t.Fatal(err)
	}
	e, err := incident.New(c.Controller, func(context.Context, incident.Incident) (incident.Result, error) {
		return incident.Result{Partial: true, Reason: "limited_coverage", Checks: []incident.Check{{Name: "curl", Outcome: "unavailable", Stderr: "token=sensitive"}}}, nil
	}, s.Offer)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); e.Run(ctx) }()
	observation := models.ParsedEvent{DiagnosticEvent: models.DiagnosticEvent{ID: "one", TargetCluster: "target", Error: "token=secret", Workflow: "connectivity"}}
	e.Submit(observation)
	deadline := time.Now().Add(time.Second)
	for m.JSONSent.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if m.JSONSent.Load() == 0 {
		t.Fatal("completion was not reported")
	}
	observation.Update = true
	observation.Final = true
	observation.Error = "expanded evidence token=secret"
	e.Submit(observation)
	cancel()
	<-done
	closeCtx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	if err := s.Close(closeCtx); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if !strings.Contains(out.String(), `"sessionID":"`) {
		t.Fatal("missing process report identity")
	}
	if len(lines) != 2 {
		t.Fatalf("expected completion and update reports: %d", len(lines))
	}
	for _, line := range lines {
		if !json.Valid([]byte(line)) || strings.Contains(line, "sensitive") || strings.Contains(line, "token=secret") {
			t.Fatal("unsafe report")
		}
	}
}
func TestSlackRetriesAndSecretHandling(t *testing.T) {
	c := config.Defaults().Reporting
	c.Slack.Enabled = true
	c.JSON.Enabled = false
	c.Slack.WebhookFile = filepath.Join(t.TempDir(), "webhook")
	os.WriteFile(c.Slack.WebhookFile, []byte("https://webhook.invalid/private-token"), 0600)
	m := &Metrics{}
	s, err := New(c, io.Discard, m)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	s.client.Transport = transport(func(r *http.Request) (*http.Response, error) {
		b, _ := io.ReadAll(r.Body)
		if strings.Contains(string(b), "<@here>") || strings.Contains(string(b), "private-token") {
			t.Error("unsafe Slack text")
		}
		status := 200
		if calls.Add(1) < 3 {
			status = 429
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader("ignored secret response")), Header: make(http.Header)}, nil
	})
	s.Offer(incident.Incident{ID: "CDS-1", State: "partial", Result: incident.Result{Classification: "<@here>"}})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 3 || m.SlackSent.Load() != 1 {
		t.Fatal("bounded Slack retries failed")
	}
	os.WriteFile(c.Slack.WebhookFile, []byte("http://unsafe.invalid/secret"), 0600)
	if _, err := New(c, io.Discard, m); err == nil {
		t.Fatal("plaintext webhook accepted")
	}
}
func TestMetricsFiniteLabelsAndHealth(t *testing.T) {
	m := &Metrics{Stats: func() incident.Stats {
		return incident.Stats{States: map[string]int{"partial": 2}, Started: 3, Completed: 2, Queue: 1}
	}}
	m.Records.Add(42)
	m.Notice("stream_opened")
	m.Notice("stream_closed")
	m.Notice("stream_reconnecting")
	for _, path := range []string{"/metrics", "/healthz", "/readyz"} {
		r := httptest.NewRecorder()
		m.Handler().ServeHTTP(r, httptest.NewRequest("GET", path, nil))
		if r.Code != 200 {
			t.Fatal("endpoint failed")
		}
		if path == "/metrics" && (!strings.Contains(r.Body.String(), "cd_snoop_records_received_total 42") || !strings.Contains(r.Body.String(), `state="partial"} 2`)) {
			t.Fatal("metrics absent")
		}
	}
}

func TestSlowSlackCannotBlockJSONOrScheduling(t *testing.T) {
	c := config.Defaults().Reporting
	c.Slack.Enabled = true
	c.QueueSize = 1
	c.Slack.WebhookFile = filepath.Join(t.TempDir(), "webhook")
	os.WriteFile(c.Slack.WebhookFile, []byte("https://webhook.invalid/private-token"), 0600)
	var out bytes.Buffer
	m := &Metrics{}
	s, err := New(c, &out, m)
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{}, 1)
	s.client.Transport = transport(func(r *http.Request) (*http.Response, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-r.Context().Done()
		return nil, r.Context().Err()
	})
	s.Offer(incident.Incident{ID: "one", State: "partial"})
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("Slack worker not started")
	}
	offered := make(chan struct{})
	go func() { s.Offer(incident.Incident{ID: "two"}); s.Offer(incident.Incident{ID: "three"}); close(offered) }()
	select {
	case <-offered:
	case <-time.After(time.Second):
		t.Fatal("slow Slack blocked incident observer")
	}
	deadline := time.Now().Add(time.Second)
	for m.JSONSent.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if m.JSONSent.Load() == 0 || m.SlackDropped.Load() == 0 {
		t.Fatal("JSON blocked or queue bound not observable")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	s.Close(ctx)
	select {
	case <-s.done:
	case <-time.After(time.Second):
		t.Fatal("report workers ignored shutdown")
	}
}
