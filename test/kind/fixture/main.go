// Test-only fault proxy. Never linked into either product image. The harness
// copies this binary into a tools-image pod with an isolated network namespace.
package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type profile struct {
	Direct        string `json:"direct"`
	Proxy         string `json:"proxy"`
	DelayMS       int    `json:"delayMS"`
	PayloadBytes  int    `json:"payloadBytes"`
	OutageSeconds int    `json:"outageSeconds"`
	CutLog        bool   `json:"cutLog"`
}
type stats struct {
	Requests    map[string]int `json:"requests"`
	Resets      int            `json:"resets"`
	Disconnects int            `json:"disconnects"`
	Execs       int            `json:"execs"`
	Netem       string         `json:"netem"`
	Profile     profile        `json:"profile"`
}
type fixture struct {
	mu             sync.Mutex
	profile        profile
	counts         stats
	until          time.Time
	token          string
	source, target http.Handler
	tc             func(context.Context, ...string) ([]byte, error)
}

func defaultTC(ctx context.Context, args ...string) ([]byte, error) {
	return exec.CommandContext(ctx, "tc", args...).CombinedOutput()
}
func (f *fixture) admin(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+f.token {
		http.Error(w, "denied", 403)
		return
	}
	switch r.URL.Path {
	case "/reset":
		f.cleanup()
		f.mu.Lock()
		f.profile = profile{}
		f.until = time.Time{}
		f.counts = stats{Requests: map[string]int{}}
		f.mu.Unlock()
		w.WriteHeader(204)
	case "/profile":
		var p profile
		if r.Method != "POST" || json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&p) != nil || p.DelayMS < 0 || p.DelayMS > 10000 || p.PayloadBytes < 0 || p.PayloadBytes > 8*1024*1024 || p.OutageSeconds < 0 || p.OutageSeconds > 30 {
			http.Error(w, "invalid profile", 400)
			return
		}
		for _, mode := range []string{p.Direct, p.Proxy} {
			switch mode {
			case "", "healthy", "gateway", "gateway504", "reset", "partial", "slow", "hold", "outage":
			default:
				http.Error(w, "unknown fault", 400)
				return
			}
		}
		f.mu.Lock()
		f.profile = p
		if p.OutageSeconds > 0 {
			f.until = time.Now().Add(time.Duration(p.OutageSeconds) * time.Second)
		}
		f.mu.Unlock()
		w.WriteHeader(204)
	case "/netem":
		var p struct {
			Loss     int `json:"loss"`
			DelayMS  int `json:"delayMS"`
			JitterMS int `json:"jitterMS"`
			RateKbit int `json:"rateKbit"`
		}
		if r.Method != "POST" || json.NewDecoder(io.LimitReader(r.Body, 1024)).Decode(&p) != nil || (p.Loss != 0 && p.Loss != 5 && p.Loss != 10) || p.DelayMS < 0 || p.DelayMS > 1000 || p.JitterMS < 0 || p.JitterMS > 200 || p.RateKbit < 0 || p.RateKbit > 100000 {
			http.Error(w, "invalid netem profile", 400)
			return
		}
		f.cleanup()
		args := []string{"qdisc", "add", "dev", "eth0", "root", "handle", "1:", "prio", "bands", "3"}
		if _, err := f.tc(r.Context(), args...); err != nil {
			http.Error(w, "cannot create isolated qdisc", 500)
			return
		}
		args = []string{"qdisc", "add", "dev", "eth0", "parent", "1:3", "handle", "30:", "netem"}
		if p.Loss > 0 {
			args = append(args, "loss", fmt.Sprintf("%d%%", p.Loss), "seed", "42")
		}
		if p.DelayMS > 0 {
			args = append(args, "delay", fmt.Sprintf("%dms", p.DelayMS))
			if p.JitterMS > 0 {
				args = append(args, fmt.Sprintf("%dms", p.JitterMS))
			}
		}
		if p.RateKbit > 0 {
			args = append(args, "rate", fmt.Sprintf("%dkbit", p.RateKbit))
		}
		if len(args) == 9 {
			f.cleanup()
			w.WriteHeader(204)
			return
		}
		if _, err := f.tc(r.Context(), args...); err != nil {
			f.cleanup()
			http.Error(w, "cannot configure netem", 500)
			return
		}
		if _, err := f.tc(r.Context(), "filter", "add", "dev", "eth0", "protocol", "ip", "parent", "1:", "prio", "1", "u32", "match", "ip", "sport", "8443", "0xffff", "flowid", "1:3"); err != nil {
			f.cleanup()
			http.Error(w, "cannot scope netem filter", 500)
			return
		}
		w.WriteHeader(204)
	case "/stats":
		f.mu.Lock()
		copy := f.counts
		copy.Requests = make(map[string]int, len(f.counts.Requests))
		for k, v := range f.counts.Requests {
			copy.Requests[k] = v
		}
		copy.Profile = f.profile
		f.mu.Unlock()
		out, _ := f.tc(r.Context(), "-s", "qdisc", "show", "dev", "eth0")
		copy.Netem = string(out)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(copy)
	default:
		http.NotFound(w, r)
	}
}
func (f *fixture) cleanup() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	f.tc(ctx, "qdisc", "del", "dev", "eth0", "root")
}
func (f *fixture) serve(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/payload" {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"payload":"`+strings.Repeat("x", 2*1024*1024)+`"}`)
		return
	}
	if r.Header.Get("Authorization") != "Bearer "+f.token {
		http.Error(w, "denied", 403)
		return
	}
	f.mu.Lock()
	p := f.profile
	f.counts.Requests[r.URL.Path]++
	if strings.HasSuffix(r.URL.Path, "/exec") {
		f.counts.Execs++
	}
	until := f.until
	f.mu.Unlock()

	if strings.HasPrefix(r.URL.Path, "/source/") {
		copy := r.Clone(r.Context())
		copy.URL.Path = strings.TrimPrefix(r.URL.Path, "/source")
		copy.URL.RawPath = ""
		if strings.HasSuffix(r.URL.Path, "/log") && r.URL.Query().Get("follow") == "true" {
			f.source.ServeHTTP(&disconnectWriter{ResponseWriter: w, f: f}, copy)
		} else {
			f.source.ServeHTTP(w, copy)
		}
		return
	}
	if r.URL.Path == "/ping" || strings.HasPrefix(r.URL.Path, "/v3/clusters/") {
		io.WriteString(w, `{"healthy":true}`)
		return
	}
	path := r.URL.Path
	backend := f.target
	mode := p.Direct
	if strings.HasPrefix(path, "/k8s/clusters/c-test/") {
		mode = p.Proxy
		path = strings.TrimPrefix(path, "/k8s/clusters/c-test")
	} else if strings.HasPrefix(path, "/management/") {
		path = strings.TrimPrefix(path, "/management")
		backend = f.source
	} else if strings.HasPrefix(path, "/direct/") {
		path = strings.TrimPrefix(path, "/direct")
	} else {
		http.NotFound(w, r)
		return
	}
	api := path == "/version" || path == "/readyz" || strings.HasPrefix(path, "/openapi/")
	if api && mode == "outage" && time.Now().After(until) {
		mode = "healthy"
	}
	if api && mode == "outage" {
		f.reset(w)
		return
	}
	if strings.HasPrefix(path, "/openapi/") {
		switch mode {
		case "gateway":
			http.Error(w, "test gateway", 502)
			return
		case "gateway504":
			http.Error(w, "test gateway", 504)
			return
		case "reset":
			f.reset(w)
			return
		case "partial":
			w.Header().Set("Content-Length", "2048")
			w.WriteHeader(200)
			io.WriteString(w, strings.Repeat("x", 128))
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			return
		case "slow", "hold":
			if mode == "slow" {
				w.Header().Set("Content-Length", "2048")
				w.WriteHeader(200)
				io.WriteString(w, strings.Repeat("x", 1024))
				w.(http.Flusher).Flush()
			}
			delay := time.Duration(p.DelayMS) * time.Millisecond
			if delay == 0 {
				delay = 500 * time.Millisecond
			}
			select {
			case <-r.Context().Done():
				return
			case <-time.After(delay):
			}
			if mode == "slow" {
				io.WriteString(w, strings.Repeat("x", 1024))
				return
			}
		}
		if p.PayloadBytes > 0 {
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"schema":"`+strings.Repeat("x", p.PayloadBytes)+`"}`)
			return
		}
	}
	copy := r.Clone(r.Context())
	copy.URL.Path = path
	copy.URL.RawPath = ""
	backend.ServeHTTP(w, copy)
}
func (f *fixture) reset(w http.ResponseWriter) {
	f.mu.Lock()
	f.counts.Resets++
	f.mu.Unlock()
	h, ok := w.(http.Hijacker)
	if !ok {
		return
	}
	conn, _, err := h.Hijack()
	if err != nil {
		return
	}
	if t, ok := conn.(*tls.Conn); ok {
		if tcp, ok := t.NetConn().(*net.TCPConn); ok {
			tcp.SetLinger(0)
			tcp.Close()
			return
		}
	}
	conn.Close()
}

// Abort a real followed source-log response after bytes have reached the client.
// ReverseProxy propagates ErrAbortHandler as a broken transport, not clean EOF.
type disconnectWriter struct {
	http.ResponseWriter
	f *fixture
}

func (w *disconnectWriter) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	w.f.mu.Lock()
	cut := w.f.profile.CutLog && n > 0
	if cut {
		w.f.profile.CutLog = false
		w.f.counts.Disconnects++
	}
	w.f.mu.Unlock()
	if cut {
		w.ResponseWriter.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}
	return n, err
}
func (w *disconnectWriter) Flush() { w.ResponseWriter.(http.Flusher).Flush() }
func upstream(path string) (http.Handler, error) {
	cfg, err := clientcmd.BuildConfigFromFlags("", path)
	if err != nil {
		return nil, err
	}
	u, err := url.Parse(cfg.Host)
	if err != nil {
		return nil, err
	}
	// Exec uses an HTTP/1.1 connection upgrade; HTTP/2 cannot carry SPDY.
	cfg.NextProtos = []string{"http/1.1"}
	transport, err := rest.TransportFor(cfg)
	if err != nil {
		return nil, err
	}
	p := httputil.NewSingleHostReverseProxy(u)
	director := p.Director
	p.Director = func(r *http.Request) { director(r); r.Header.Del("Authorization"); r.Host = u.Host }
	p.Transport = transport
	p.FlushInterval = -1
	p.ErrorLog = log.New(io.Discard, "", 0)
	p.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) { http.Error(w, "test upstream unavailable", 502) }
	return p, nil
}
func certs(dir, ip string) error {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return err
	}
	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	ca := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: "CD Snoop isolated E2E CA"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(48 * time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &key.PublicKey, key)
	if err != nil {
		return err
	}
	root, err := x509.ParseCertificate(der)
	if err != nil {
		return err
	}
	leafKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return err
	}
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "fault fixture"}, NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, KeyUsage: x509.KeyUsageDigitalSignature, IPAddresses: []net.IP{net.ParseIP(ip), net.ParseIP("127.0.0.1")}}
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, root, &leafKey.PublicKey, key)
	if err != nil {
		return err
	}
	os.MkdirAll(dir, 0700)
	for name, b := range map[string][]byte{"ca.crt": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), "tls.crt": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), "tls.key": pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(leafKey)})} {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0600); err != nil {
			return err
		}
	}
	return nil
}
func run() error {
	mode := flag.String("mode", "serve", "serve or certs")
	dir := flag.String("dir", "/secrets", "secret directory")
	ip := flag.String("ip", "127.0.0.1", "test node IP")
	flag.Parse()
	if *mode == "certs" {
		return certs(*dir, *ip)
	}
	token, err := os.ReadFile(filepath.Join(*dir, "token"))
	if err != nil {
		return errors.New("fixture token unavailable")
	}
	source, err := upstream(filepath.Join(*dir, "source.yaml"))
	if err != nil {
		return errors.New("source credentials unavailable")
	}
	target, err := upstream(filepath.Join(*dir, "target.yaml"))
	if err != nil {
		return errors.New("target credentials unavailable")
	}
	f := &fixture{token: strings.TrimSpace(string(token)), source: source, target: target, tc: defaultTC, counts: stats{Requests: map[string]int{}}}
	defer f.cleanup()
	admin := &http.Server{Addr: ":8080", Handler: http.HandlerFunc(f.admin), ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, ErrorLog: log.New(io.Discard, "", 0)}
	server := &http.Server{Addr: ":8443", Handler: http.HandlerFunc(f.serve), ReadHeaderTimeout: 10 * time.Second, TLSNextProto: map[string]func(*http.Server, *tls.Conn, http.Handler){}, ErrorLog: log.New(io.Discard, "", 0)}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	errs := make(chan error, 2)
	go func() { errs <- admin.ListenAndServe() }()
	go func() {
		errs <- server.ListenAndServeTLS(filepath.Join(*dir, "tls.crt"), filepath.Join(*dir, "tls.key"))
	}()
	select {
	case <-ctx.Done():
	case <-errs:
	}
	admin.Close()
	server.Close()
	return nil
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
