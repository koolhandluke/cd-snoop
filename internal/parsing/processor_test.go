package parsing

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"cd-snoop/internal/config"
	"cd-snoop/internal/matcher"
	"cd-snoop/internal/models"
)

func rule() []matcher.Rule {
	return []matcher.Rule{{Name: "openapi", Category: "network-connectivity", Workflow: "cluster-connectivity", MatchAll: []string{"/openapi/"}, MatchAny: []string{"timeout", "unexpected EOF", "connection reset"}}}
}
func record(platform, pod, message string) models.LogRecord {
	return models.LogRecord{Parser: platform, Source: platform, Cluster: "management", Namespace: "cd", Pod: pod, PodUID: pod, Container: "controller", StreamID: "start-1", Timestamp: time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC), Message: message}
}
func TestPlatformParityAndImmediateMultilineUpdates(t *testing.T) {
	for _, platform := range []string{"spinnaker", "argocd"} {
		t.Run(platform, func(t *testing.T) {
			var got []models.ParsedEvent
			p := New(config.Defaults().Parsing, rule(), func(alias string) (string, bool) { return "target", alias == "prod" }, func(e models.ParsedEvent) { got = append(got, e) }, nil)
			header := `2026-12-13 12:00:00.000 ERROR 1 --- [thread] Clouddriver : account=prod GET https://api.invalid/openapi/v2 timeout`
			if platform == "argocd" {
				header = `time="2026-12-13T12:00:00Z" level=error msg="GET https://api.invalid/openapi/v2 timeout" cluster=prod application=demo`
			}
			now := time.Now()
			if err := p.PushAt(context.Background(), record(platform, "pod", header), now); err != nil {
				t.Fatal(err)
			}
			if len(got) != 1 || got[0].Update || got[0].Final || got[0].TargetCluster != "target" {
				t.Fatalf("no immediate normalized event: %+v", got)
			}
			p.PushAt(context.Background(), record(platform, "pod", "\tat client.fetch(Client.java:42)"), now.Add(time.Millisecond))
			p.PushAt(context.Background(), record(platform, "pod", "Caused by: java.net.SocketException: connection reset"), now.Add(2*time.Millisecond))
			if len(got) != 3 || got[2].ID != got[0].ID || !got[2].Update || got[2].Lines != 3 {
				t.Fatalf("multiline updates lost: %+v", got)
			}
			p.Expire(now.Add(3 * time.Second))
			if len(got) != 4 || !got[3].Final || got[3].ID != got[0].ID {
				t.Fatal("idle finalization missing")
			}
			if got[0].SourceContainer != "controller" || got[0].SourcePodUID != "pod" || got[0].ConnectionMode != "unknown" {
				t.Fatal("source context lost")
			}
		})
	}
}
func TestJSONErrorsAndEndpointContextForBothPlatforms(t *testing.T) {
	for _, platform := range []string{"spinnaker", "argocd"} {
		t.Run(platform, func(t *testing.T) {
			var got []models.ParsedEvent
			p := New(config.Defaults().Parsing, rule(), nil, func(e models.ParsedEvent) { got = append(got, e) }, nil)
			p.Push(context.Background(), record(platform, "p", `{"level":"error","msg":"request failed","error":"unexpected EOF\n  stack frame","server":"https://user:password@api.invalid/openapi/v3?token=sensitive","application":"demo","executionId":"123"}`))
			if len(got) != 1 || got[0].TargetEndpoint != "https://api.invalid/openapi/v3" || got[0].ExecutionID != "123" || got[0].Lines != 3 {
				t.Fatalf("JSON context missing: %+v", got)
			}
		})
	}
}
func TestUnrelatedStreamsHealthyLogsAndBoundaries(t *testing.T) {
	var got []models.ParsedEvent
	p := New(config.Defaults().Parsing, rule(), nil, func(e models.ParsedEvent) { got = append(got, e) }, nil)
	p.Push(context.Background(), record("spinnaker", "one", "INFO fetched /openapi/v2 successfully"))
	p.Push(context.Background(), record("argocd", "two", "  unexpected EOF"))
	p.Push(context.Background(), record("spinnaker", "one", "INFO unrelated application timeout"))
	p.Flush()
	if len(got) != 0 {
		t.Fatal("healthy or cross-pod messages matched")
	}
	p.Push(context.Background(), record("spinnaker", "one", "ERROR GET /openapi/v2 failed"))
	r := record("spinnaker", "one", "  unexpected EOF")
	r.StreamID = "restart-2"
	p.Push(context.Background(), r)
	p.Flush()
	if len(got) != 0 {
		t.Fatal("container restart joined unrelated records")
	}
}
func TestContinuationCanSupplyFirstMatch(t *testing.T) {
	var got []models.ParsedEvent
	p := New(config.Defaults().Parsing, rule(), nil, func(e models.ParsedEvent) { got = append(got, e) }, nil)
	p.Push(context.Background(), record("spinnaker", "p", "ERROR GET /openapi/v2 failed"))
	if len(got) != 0 {
		t.Fatal("matched before error pattern")
	}
	p.Push(context.Background(), record("spinnaker", "p", "Caused by: java.net.SocketException: unexpected EOF"))
	if len(got) != 1 || got[0].Update || got[0].Lines != 2 {
		t.Fatal("continuation did not trigger")
	}
}
func TestBoundsExpiryAndRedaction(t *testing.T) {
	limits := config.Defaults().Parsing
	limits.MaxStreams = 1
	limits.MaxLines = 2
	limits.MaxBytes = 1024
	var got []models.ParsedEvent
	var notices []string
	p := New(limits, rule(), nil, func(e models.ParsedEvent) { got = append(got, e) }, func(s string) { notices = append(notices, s) })
	p.Push(context.Background(), record("argocd", "one", `level=error msg="GET /openapi/v2 timeout Authorization: Bearer abc123 token=xyz password=\"hello world\" https://u:pw@api.invalid/openapi/v2?api_key=query"`))
	p.Push(context.Background(), record("argocd", "one", "\t"+strings.Repeat("x", 2000)))
	p.Push(context.Background(), record("argocd", "two", `level=error msg="GET /openapi/v2 timeout"`))
	p.Flush()
	if len(p.streams) != 0 || len(notices) < 2 {
		t.Fatal("bounds not enforced")
	}
	for _, e := range got {
		b, _ := json.Marshal(e)
		for _, secret := range []string{"abc123", "xyz", "hello world", "u:pw", "api_key=query"} {
			if strings.Contains(string(b), secret) {
				t.Fatalf("leaked %s", secret)
			}
		}
		if len(e.Error) > limits.MaxBytes || e.Lines > limits.MaxLines {
			t.Fatal("message exceeds configured limit")
		}
	}
}
func TestConcurrentPushAndExpiry(t *testing.T) {
	p := New(config.Defaults().Parsing, rule(), nil, nil, nil)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 30 {
				p.Push(context.Background(), record("argocd", fmt.Sprint(i), "ERROR /openapi/v2 timeout"))
				p.Expire(time.Now())
				_ = j
			}
		}()
	}
	wg.Wait()
	p.Flush()
}
func TestRedactionAndSafeEndpoint(t *testing.T) {
	input := `Authorization: Bearer secret-one
{"password":"secret two", "token":"secret-three"}
Cookie: secret-four
https://user:pass@api.invalid/path?token=secret-five#secret-six
Bearer abc.def.ghi
-----BEGIN PRIVATE KEY-----
secret-seven`
	out := Redact(input)
	for _, s := range []string{"secret-one", "secret two", "secret-three", "secret-four", "user:pass", "secret-five", "secret-six", "abc.def.ghi", "secret-seven"} {
		if strings.Contains(out, s) {
			t.Fatalf("secret not redacted: %s in %s", s, out)
		}
	}
	if SafeEndpoint("file:///etc/passwd") != "" {
		t.Fatal("non-HTTP endpoint accepted")
	}
}

func TestAmbiguousIdentityAndRuleIsolation(t *testing.T) {
	var got []models.ParsedEvent
	rules := append(rule(), matcher.Rule{Name: "other", Category: "network", Workflow: "other", MatchAll: []string{"/openapi/"}, MatchAny: []string{"timeout"}})
	p := New(config.Defaults().Parsing, rules, func(s string) (string, bool) {
		if s == "prod" {
			return "one", true
		}
		if s == "https://api.invalid/openapi/v2" {
			return "two", true
		}
		return "", false
	}, func(e models.ParsedEvent) { got = append(got, e) }, nil)
	p.Push(context.Background(), record("argocd", "p", `level=error cluster=prod server=https://api.invalid/openapi/v2 msg=timeout`))
	if len(got) != 2 || got[0].ID == got[1].ID || got[0].TargetCluster != "" {
		t.Fatal("ambiguous attribution or colliding rule IDs")
	}
}

func TestEndpointBaseAlias(t *testing.T) {
	var got []models.ParsedEvent
	p := New(config.Defaults().Parsing, rule(), func(s string) (string, bool) { return "target", s == "https://api.invalid:6443" }, func(e models.ParsedEvent) { got = append(got, e) }, nil)
	p.Push(context.Background(), record("argocd", "p", `level=error msg="GET https://api.invalid:6443/openapi/v2 timeout"`))
	if len(got) != 1 || got[0].TargetCluster != "target" {
		t.Fatal("API path did not resolve to base endpoint alias")
	}
}
