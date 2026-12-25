package diagnostic

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"cd-snoop/internal/cluster"
	"cd-snoop/internal/config"
	"cd-snoop/internal/incident"
	"cd-snoop/internal/parsing"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/client-go/util/exec"
)

type ExecTransport func(context.Context, *rest.Config, string, string, string, []string, io.Writer, io.Writer) error

func SPDYExec(ctx context.Context, cfg *rest.Config, ns, pod, container string, args []string, out, stderr io.Writer) error {
	c, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return err
	}
	req := c.CoreV1().RESTClient().Post().Resource("pods").Namespace(ns).Name(pod).SubResource("exec").VersionedParams(&corev1.PodExecOptions{Container: container, Command: args, Stdout: true, Stderr: true}, scheme.ParameterCodec)
	e, err := remotecommand.NewSPDYExecutor(cfg, http.MethodPost, req.URL())
	if err != nil {
		return err
	}
	return e.StreamWithContext(ctx, remotecommand.StreamOptions{Stdout: out, Stderr: stderr})
}

type boundedWriter struct {
	mu        sync.Mutex
	b         []byte
	limit     int
	truncated bool
}

func (w *boundedWriter) Write(b []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := len(b)
	space := max(0, w.limit-len(w.b))
	w.b = append(w.b, b[:min(space, n)]...)
	if n > space {
		w.truncated = true
	}
	return n, nil
}
func command(tool, endpoint string, timeout time.Duration, maxBytes int64) ([]string, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || strings.HasPrefix(u.Hostname(), "-") {
		return nil, fmt.Errorf("invalid target")
	}
	host := u.Hostname()
	port := u.Port()
	if port == "" {
		port = "443"
	}
	addr := net.JoinHostPort(host, port)
	switch tool {
	case "dig":
		return []string{"dig", "+time=2", "+tries=1", host}, nil
	case "ss":
		return []string{"ss", "-ti"}, nil
	case "nstat":
		return []string{"nstat", "-az", "TcpRetransSegs", "TcpOutSegs", "TcpInSegs"}, nil
	case "ip-link":
		return []string{"ip", "-s", "link"}, nil
	case "ip-route":
		return []string{"ip", "route"}, nil
	case "mtr":
		return []string{"mtr", "--tcp", "--report", "--report-cycles", "3", "--port", port, "--", host}, nil
	case "openssl":
		return []string{"openssl", "s_client", "-brief", "-verify_return_error", "-connect", addr, "-servername", host}, nil
	case "curl":
		return []string{"curl", "--silent", "--show-error", "--output", "/dev/null", "--write-out", "status=%{http_code} dns=%{time_namelookup} tcp=%{time_connect} tls=%{time_appconnect} ttfb=%{time_starttransfer} total=%{time_total} bytes=%{size_download}", "--connect-timeout", "5", "--max-time", strconv.FormatFloat(max(1, timeout.Seconds()), 'f', 3, 64), "--max-filesize", strconv.FormatInt(maxBytes, 10), "--proto", "=https", "--max-redirs", "0", "--", strings.TrimRight(endpoint, "/") + "/version"}, nil
	default:
		return nil, fmt.Errorf("command not allowlisted")
	}
}
func collector(ctx context.Context, entry cluster.Entry, cfg *rest.Config, d config.Diagnostics, endpoint, tool string, exec ExecTransport) incident.Check {
	result := incident.Check{Cluster: entry.ID, Perspective: "separate-collector-pod", ExitCode: -1, Outcome: "unavailable", Namespace: d.Namespace, Container: d.Container}
	args, err := command(tool, endpoint, d.CommandTimeout.Value(), d.MaxResponseBytes)
	if err != nil {
		result.Detail = "command or target rejected"
		return result
	}
	pods, err := entry.Client.CoreV1().Pods(d.Namespace).List(ctx, metav1.ListOptions{LabelSelector: d.PodSelector, Limit: 100})
	if err != nil {
		result.Detail = "collector discovery unavailable"
		return result
	}
	sort.Slice(pods.Items, func(i, j int) bool { return pods.Items[i].Name < pods.Items[j].Name })
	for _, p := range pods.Items {
		if p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodRunning || !podReady(p) {
			continue
		}
		for _, cs := range p.Status.ContainerStatuses {
			if cs.Name == d.Container && cs.Ready && cs.State.Running != nil {
				result.Pod = p.Name
				result.PodUID = string(p.UID)
				result.Node = p.Spec.NodeName
				break
			}
		}
		if result.Pod != "" {
			break
		}
	}
	if result.Pod == "" {
		result.Detail = "ready collector unavailable"
		return result
	}
	out, stderr := &boundedWriter{limit: d.MaxOutputBytes}, &boundedWriter{limit: d.MaxOutputBytes}
	if exec == nil {
		exec = SPDYExec
	}
	err = exec(ctx, cfg, d.Namespace, result.Pod, d.Container, args, out, stderr)
	result.Stdout = parsing.Redact(string(out.b))
	result.Stderr = parsing.Redact(string(stderr.b))
	result.ExitCode = 0
	result.Outcome = "pass"
	if err != nil {
		result.Outcome = "unavailable"
		result.Detail = "exec transport or tool permissions unavailable"
		if e, ok := err.(utilexec.ExitError); ok {
			result.ExitCode = e.ExitStatus()
			result.Outcome = "fail"
			result.Detail = "diagnostic command failed"
		} else {
			result.ExitCode = -1
		}
	}
	if result.ExitCode == 127 || result.ExitCode == 126 {
		result.Outcome = "unsupported"
		result.Detail = "tool unavailable"
	}
	low := strings.ToLower(result.Stderr)
	if strings.Contains(low, "operation not permitted") || strings.Contains(low, "permission denied") {
		result.Outcome = "unavailable"
		result.Detail = "tool runtime permissions unavailable"
	}
	if tool == "dig" && (strings.Contains(result.Stdout, "status: NXDOMAIN") || strings.Contains(result.Stdout, "status: SERVFAIL")) {
		result.Outcome = "fail"
		result.Detail = "DNS resolution failed"
	}
	if out.truncated || stderr.truncated {
		result.Outcome = "unavailable"
		result.Detail = "collector output truncated"
	}
	if ctx.Err() != nil {
		result.Outcome = "timeout"
		result.Detail = "collector deadline"
	}
	if tool == "curl" && err == nil {
		for _, field := range strings.Fields(result.Stdout) {
			if strings.HasPrefix(field, "status=") {
				result.StatusCode, _ = strconv.Atoi(strings.TrimPrefix(field, "status="))
			}
		}
		values := map[string]float64{}
		for _, field := range strings.Fields(result.Stdout) {
			k, v, ok := strings.Cut(field, "=")
			if ok {
				values[k], _ = strconv.ParseFloat(v, 64)
			}
		}
		duration := func(k string) time.Duration { return time.Duration(values[k] * float64(time.Second)) }
		result.DNS = duration("dns")
		result.TCP = max(0, duration("tcp")-duration("dns"))
		result.TLS = max(0, duration("tls")-duration("tcp"))
		result.TTFB = duration("ttfb")
		result.Transfer = max(0, duration("total")-duration("ttfb"))
		result.Bytes = int64(values["bytes"])
		if result.StatusCode == 401 || result.StatusCode == 403 {
			result.Outcome = "unavailable"
			result.Detail = "unauthenticated collector request denied"
		} else if result.StatusCode < 200 || result.StatusCode >= 300 {
			result.Outcome = "fail"
			result.Detail = "collector HTTP status failure"
		}
	}
	return result
}
