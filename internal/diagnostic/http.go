package diagnostic

import (
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync"
	"time"

	"cd-snoop/internal/incident"
	"k8s.io/client-go/rest"
)

var apiPaths = map[string]bool{"/version": true, "/readyz": true, "/openapi/v2": true, "/openapi/v3": true}

// probe only accepts catalog paths on a trusted kubeconfig endpoint. The HTTP
// client uses that kubeconfig's credentials/CA and never follows redirects.
func probe(ctx context.Context, cfg *rest.Config, path string, management bool, maxBytes int64) (c incident.Check) {
	c = incident.Check{Outcome: "unavailable", Perspective: "controller", ExitCode: -1}
	if cfg.Insecure {
		c.Detail = "TLS verification must be enabled"
		return c
	}
	if !apiPaths[path] && !(management && (path == "/ping" || strings.HasPrefix(path, "/v3/clusters/"))) {
		c.Detail = "path rejected"
		return c
	}
	u, err := url.Parse(cfg.Host)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		c.Detail = "endpoint rejected"
		return c
	}
	if management {
		u.Path = path
	} else {
		u.Path = strings.TrimRight(u.Path, "/") + path
	}
	u.RawPath = ""
	client, err := rest.HTTPClientFor(cfg)
	if err != nil {
		c.Detail = "credential transport unavailable"
		return c
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	var mu sync.Mutex
	var metrics incident.Check
	defer func() {
		mu.Lock()
		c.DNS = metrics.DNS
		c.TCP = metrics.TCP
		c.TLS = metrics.TLS
		c.TTFB = metrics.TTFB
		c.RemoteIP = metrics.RemoteIP
		mu.Unlock()
	}()
	started := time.Now()
	var dns, tcp, tlsStart, firstByte time.Time
	trace := &httptrace.ClientTrace{
		DNSStart: func(httptrace.DNSStartInfo) { mu.Lock(); dns = time.Now(); mu.Unlock() }, DNSDone: func(httptrace.DNSDoneInfo) {
			mu.Lock()
			if !dns.IsZero() {
				metrics.DNS = time.Since(dns)
			}
			mu.Unlock()
		},
		ConnectStart: func(string, string) { mu.Lock(); tcp = time.Now(); mu.Unlock() }, ConnectDone: func(_, addr string, _ error) {
			mu.Lock()
			if !tcp.IsZero() {
				metrics.TCP = time.Since(tcp)
			}
			metrics.RemoteIP = addr
			mu.Unlock()
		},
		TLSHandshakeStart: func() { mu.Lock(); tlsStart = time.Now(); mu.Unlock() }, TLSHandshakeDone: func(tls.ConnectionState, error) { mu.Lock(); metrics.TLS = time.Since(tlsStart); mu.Unlock() },
		GotFirstResponseByte: func() { mu.Lock(); firstByte = time.Now(); metrics.TTFB = time.Since(started); mu.Unlock() },
	}
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), http.MethodGet, u.String(), nil)
	if err != nil {
		c.Detail = "invalid request"
		return c
	}
	resp, err := client.Do(req)
	if err != nil {
		mu.Lock()
		c.Outcome = "fail"
		c.Detail = "connection, DNS or TLS failure"
		if ctx.Err() != nil {
			c.Outcome = "timeout"
			c.Detail = "probe deadline"
		}
		mu.Unlock()
		return c
	}
	defer resp.Body.Close()
	n, readErr := io.Copy(io.Discard, io.LimitReader(resp.Body, maxBytes+1))
	mu.Lock()
	defer mu.Unlock()
	c.StatusCode = resp.StatusCode
	c.Bytes = n
	if !firstByte.IsZero() {
		c.Transfer = time.Since(firstByte)
	}
	c.Outcome = "pass"
	c.Detail = "HTTP response read completely"
	switch {
	case readErr != nil:
		c.Outcome = "fail"
		c.Detail = "incomplete response transfer"
	case n > maxBytes:
		c.Outcome = "unavailable"
		c.Detail = "response size limit reached"
	case resp.StatusCode == 401 || resp.StatusCode == 403:
		c.Outcome = "unavailable"
		c.Detail = "probe authorization denied"
	case resp.StatusCode < 200 || resp.StatusCode >= 300:
		c.Outcome = "fail"
		c.Detail = "HTTP status failure"
	}
	if ctx.Err() != nil {
		c.Outcome = "timeout"
		c.Detail = "probe deadline"
	}
	return c
}
