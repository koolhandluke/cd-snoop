package diagnostic

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cd-snoop/internal/cluster"
	"cd-snoop/internal/config"
	"cd-snoop/internal/incident"
	"cd-snoop/internal/models"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	api "k8s.io/client-go/tools/clientcmd/api"
	utilexec "k8s.io/client-go/util/exec"
)

func tlsServer(t *testing.T, h http.HandlerFunc) (*httptest.Server, *rest.Config) {
	t.Helper()
	s := httptest.NewUnstartedServer(h)
	s.Config.ErrorLog = log.New(io.Discard, "", 0)
	s.StartTLS()
	t.Cleanup(s.Close)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw})
	return s, &rest.Config{Host: s.URL, TLSClientConfig: rest.TLSClientConfig{CAData: ca}, BearerToken: "test-secret"}
}
func TestHTTPFaultsAuthenticationAndBounds(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		body    string
		partial bool
		want    string
	}{{"healthy", 200, "data", false, "pass"}, {"gateway", 502, "failure", false, "fail"}, {"forbidden", 403, "secret-body", false, "unavailable"}, {"partial", 200, "abc", true, "fail"}, {"large", 200, strings.Repeat("x", 100), false, "unavailable"}} {
		t.Run(tc.name, func(t *testing.T) {
			_, cfg := tlsServer(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer test-secret" {
					t.Error("missing kubeconfig auth")
				}
				if r.URL.Path != "/openapi/v2" {
					t.Error("wrong API path")
				}
				if tc.partial {
					w.Header().Set("Content-Length", "100")
				}
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			})
			c := probe(context.Background(), cfg, "/openapi/v2", false, 32)
			if c.Outcome != tc.want || c.StatusCode != tc.status {
				t.Fatalf("unexpected result %+v", c)
			}
			if strings.Contains(c.Detail, "secret") || c.Stdout != "" {
				t.Fatal("response body leaked")
			}
		})
	}
}
func TestRedirectTLSDeadlineAndPathRejection(t *testing.T) {
	var redirected atomic.Int32
	sink := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { redirected.Add(1) }))
	defer sink.Close()
	_, cfg := tlsServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(time.Second):
			}
		}
		http.Redirect(w, r, sink.URL, http.StatusFound)
	})
	if c := probe(context.Background(), cfg, "/version", false, 100); c.StatusCode != 302 || redirected.Load() != 0 {
		t.Fatal("redirect followed")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if c := probe(ctx, cfg, "/readyz", false, 100); c.Outcome != "timeout" {
		t.Fatalf("deadline ignored %+v", c)
	}
	if c := probe(context.Background(), cfg, "/evil", false, 100); c.Outcome != "unavailable" {
		t.Fatal("invalid path accepted")
	}
	bad := rest.CopyConfig(cfg)
	bad.CAData = nil
	if c := probe(context.Background(), bad, "/version", false, 100); c.Outcome != "fail" {
		t.Fatal("untrusted TLS accepted")
	}
}
func readyPod() *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "collector", Namespace: "cd-snoop", Labels: map[string]string{"app": "cd-snoop-network-tools"}}, Spec: corev1.PodSpec{NodeName: "worker", Containers: []corev1.Container{{Name: "network-tools"}}}, Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}, ContainerStatuses: []corev1.ContainerStatus{{Name: "network-tools", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}}}
}
func TestCollectorAllowlistLocationExitAndOutput(t *testing.T) {
	for _, tool := range []string{"dig", "curl", "openssl", "ss", "nstat", "ip-link", "ip-route", "mtr"} {
		args, err := command(tool, "https://api.invalid:6443", time.Second, 100)
		if err != nil || len(args) == 0 {
			t.Fatal(tool, err)
		}
		if args[0] == "sh" {
			t.Fatal("shell command")
		}
	}
	for _, tool := range []string{"sh", "curl;rm -rf /", "tcpdump"} {
		if _, err := command(tool, "https://api.invalid", time.Second, 100); err == nil {
			t.Fatal("non-allowlisted tool accepted")
		}
	}
	if _, err := command("curl", "https://user:pass@api.invalid?token=secret", time.Second, 100); err == nil {
		t.Fatal("unsafe target accepted")
	}
	d := config.Defaults().Diagnostics
	e := cluster.Entry{ID: "source", Client: fake.NewSimpleClientset(readyPod())}
	fakeExec := func(ctx context.Context, _ *rest.Config, ns, pod, container string, args []string, out, stderr io.Writer) error {
		if ns != "cd-snoop" || pod != "collector" || container != "network-tools" {
			t.Error("wrong exec location")
		}
		io.WriteString(out, "token=sensitive\n")
		return nil
	}
	c := collector(context.Background(), e, &rest.Config{}, d, "https://api.invalid", "ss", fakeExec)
	if c.Outcome != "pass" || c.Node != "worker" || c.Pod != "collector" || strings.Contains(c.Stdout, "sensitive") {
		t.Fatalf("bad evidence %+v", c)
	}
	c = collector(context.Background(), e, &rest.Config{}, d, "https://api.invalid", "ss", func(context.Context, *rest.Config, string, string, string, []string, io.Writer, io.Writer) error {
		return utilexec.CodeExitError{Err: fmt.Errorf("missing"), Code: 127}
	})
	if c.Outcome != "unsupported" || c.ExitCode != 127 {
		t.Fatal("missing tool misreported")
	}
	c = collector(context.Background(), e, &rest.Config{}, d, "https://api.invalid", "ss", func(_ context.Context, _ *rest.Config, _, _, _ string, _ []string, out, stderr io.Writer) error {
		io.WriteString(out, strings.Repeat("x", d.MaxOutputBytes+100))
		return nil
	})
	if len(c.Stdout) > d.MaxOutputBytes || c.Outcome != "unavailable" {
		t.Fatal("output unbounded")
	}
	e.Client = fake.NewSimpleClientset()
	if c := collector(context.Background(), e, &rest.Config{}, d, "https://api.invalid", "ss", fakeExec); c.Outcome != "unavailable" {
		t.Fatal("missing collector not reported")
	}
}
func writeKube(t *testing.T, dir, id string, cfg *rest.Config) {
	t.Helper()
	raw := api.Config{CurrentContext: "default", Clusters: map[string]*api.Cluster{"c": {Server: cfg.Host, CertificateAuthorityData: cfg.CAData}}, AuthInfos: map[string]*api.AuthInfo{"u": {Token: cfg.BearerToken}}, Contexts: map[string]*api.Context{"default": {Cluster: "c", AuthInfo: "u"}}}
	data, err := clientcmd.Write(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, id+".yaml"), data, 0600); err != nil {
		t.Fatal(err)
	}
}
func TestRunbookTrustedTopologyAndComparison(t *testing.T) {
	var calls atomic.Int32
	server, cfg := tlsServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if strings.HasPrefix(r.URL.Path, "/k8s/clusters/c-test/openapi") {
			w.WriteHeader(502)
			return
		}
		io.WriteString(w, "{}")
	})
	dir := t.TempDir()
	direct := rest.CopyConfig(cfg)
	direct.Host = server.URL + "/direct"
	writeKube(t, dir, "target", direct)
	proxy := rest.CopyConfig(cfg)
	proxy.Host = server.URL + "/k8s/clusters/c-test"
	writeKube(t, dir, "proxy", proxy)
	reg := cluster.New(config.Clusters{KubeconfigDirectory: dir, Identities: map[string]config.Identity{"target": {IndependentAccess: true}}}, func(*rest.Config) (kubernetes.Interface, error) { return fake.NewSimpleClientset(readyPod()), nil })
	if err := reg.Rescan(); err != nil {
		t.Fatal(err)
	}
	settings := config.Defaults().Diagnostics
	settings.Rancher = map[string]config.Rancher{"target": {ProxyCluster: "proxy", ClusterID: "c-test", ManagementCluster: "target", ServerNamespace: "cattle-system", ServerSelector: "app=rancher", AgentNamespace: "cattle-system", AgentSelector: "app=cattle-cluster-agent"}}
	runner := Runner{Registry: reg, Settings: settings, Exec: func(_ context.Context, _ *rest.Config, _, _, _ string, args []string, out, stderr io.Writer) error {
		switch args[0] {
		case "nstat":
			io.WriteString(out, "TcpRetransSegs 5\nTcpOutSegs 100\nTcpInSegs 100\n")
		case "curl":
			io.WriteString(out, "status=401 dns=0.1 tcp=0.2 tls=0.3 ttfb=0.4 total=0.5 bytes=0")
		}
		return nil
	}}
	observation := models.ParsedEvent{DiagnosticEvent: models.DiagnosticEvent{TargetCluster: "target", SourceCluster: "target", Workflow: "rancher-connectivity", TargetEndpoint: proxy.Host + "/openapi/v2"}}
	result, err := runner.Investigate(context.Background(), incident.Incident{FirstSeen: time.Now(), Observations: []models.ParsedEvent{observation}})
	if err != nil || result.Classification != "suspected_proxy_or_tunnel" || !result.Partial {
		t.Fatalf("unexpected report %+v %v", result, err)
	}
	found := false
	for _, c := range result.Checks {
		if strings.HasSuffix(c.Name, "nstat-delta") {
			found = true
			if c.Stdout == "" || c.Pod != "collector" {
				t.Fatal("counter evidence missing")
			}
		}
	}
	if !found {
		t.Fatal("same-cluster collector was skipped")
	}
	n := calls.Load()
	observation.TargetEndpoint = "https://untrusted.invalid/openapi/v2"
	result, _ = runner.Investigate(context.Background(), incident.Incident{Observations: []models.ParsedEvent{observation}})
	if calls.Load() != n || result.Checks[0].Name != "target-validation" {
		t.Fatal("untrusted log endpoint executed")
	}
	snapshot, _ := reg.Connection("target")
	snapshot.CAData[0] = 'X'
	again, _ := reg.Connection("target")
	if again.CAData[0] == 'X' {
		t.Fatal("private TLS config exposed")
	}
}

func TestNetworkPhasesAndCancellation(t *testing.T) {
	_, cfg := tlsServer(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "{}") })
	for _, kind := range []string{"dns", "tcp", "tls"} {
		if c := network(context.Background(), cfg, kind); c.Outcome != "pass" {
			t.Fatalf("%s: %+v", kind, c)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if c := network(ctx, cfg, "tcp"); c.Outcome != "timeout" {
		t.Fatal("cancelled network probe did not stop")
	}
	if c := safeTask(context.Background(), func(context.Context) incident.Check { panic("sensitive") }); c.Outcome != "unavailable" || strings.Contains(c.Detail, "sensitive") {
		t.Fatal("check panic not isolated")
	}
}
func TestPartialResultsPreservedThroughScheduler(t *testing.T) {
	_, cfg := tlsServer(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/openapi/v2") {
			w.WriteHeader(503)
			return
		}
		io.WriteString(w, "{}")
	})
	dir := t.TempDir()
	writeKube(t, dir, "target", cfg)
	reg := cluster.New(config.Clusters{KubeconfigDirectory: dir, Identities: map[string]config.Identity{"target": {IndependentAccess: true}}}, func(*rest.Config) (kubernetes.Interface, error) { return fake.NewSimpleClientset(), nil })
	if err := reg.Rescan(); err != nil {
		t.Fatal(err)
	}
	r := Runner{Registry: reg, Settings: config.Defaults().Diagnostics}
	engine, err := incident.New(config.Defaults().Controller, r.Investigate)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); engine.Run(ctx) }()
	_, err = engine.Submit(models.ParsedEvent{DiagnosticEvent: models.DiagnosticEvent{ID: "one", TargetCluster: "target", SourceCluster: "target", Workflow: "cluster-connectivity"}})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	finished := false
	for time.Now().Before(deadline) {
		i := engine.Snapshot()[0]
		if i.State == "partial" {
			if len(i.Result.Checks) < 7 || i.Result.Classification == "" || len(i.Result.Limitations) == 0 {
				t.Fatal("scheduler lost diagnostic evidence")
			}
			finished = true
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
	if !finished {
		t.Fatal("diagnostic scheduling did not finish")
	}
}

func TestRealExecTransportAndComponentEvidence(t *testing.T) {
	var execCalls atomic.Int32
	_, cfg := tlsServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-secret" {
			t.Error("missing API credentials")
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/exec"):
			execCalls.Add(1)
			if r.Method != "POST" || r.URL.Query().Get("container") != "network-tools" || r.URL.Query()["command"][0] != "ss" {
				t.Error("invalid exec subresource options")
			}
			http.Error(w, "forbidden", 403)
		case strings.HasSuffix(r.URL.Path, "/log"):
			if r.URL.Query().Get("tailLines") != "100" || r.URL.Query().Get("sinceTime") == "" {
				t.Error("unbounded component logs")
			}
			io.WriteString(w, "2026-12-15T12:00:00Z reconnect token=secret-value\n")
		default:
			p := readyPod()
			p.Namespace = "cattle-system"
			p.Status.ContainerStatuses[0].RestartCount = 2
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(corev1.PodList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PodList"}, Items: []corev1.Pod{*p}})
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := SPDYExec(ctx, cfg, "cd-snoop", "collector", "network-tools", []string{"ss", "-ti"}, io.Discard, io.Discard)
	if err == nil || execCalls.Load() != 1 {
		t.Fatal("real exec transport did not honor API response")
	}
	dir := t.TempDir()
	writeKube(t, dir, "management", cfg)
	reg := cluster.New(config.Clusters{KubeconfigDirectory: dir}, nil)
	if err := reg.Rescan(); err != nil {
		t.Fatal(err)
	}
	r := Runner{Registry: reg, Settings: config.Defaults().Diagnostics}
	c := r.podEvidence(ctx, "management", "cattle-system", "app=rancher", time.Now())
	if c.Outcome != "pass" || !strings.Contains(c.Detail, "restarts=2") || strings.Contains(c.Stdout, "secret-value") {
		t.Fatalf("component evidence missing/unsafe: %+v", c)
	}
}
