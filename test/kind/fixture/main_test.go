package main

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"io"
	"k8s.io/client-go/tools/clientcmd"
	api "k8s.io/client-go/tools/clientcmd/api"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func fixtureForTest() *fixture {
	return &fixture{token: "fixture-token", counts: stats{Requests: map[string]int{}}, source: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "source") }), target: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "target") }), tc: func(context.Context, ...string) ([]byte, error) { return []byte("netem isolated test output"), nil }}
}
func TestProfilesAlterOnlyCatalogPaths(t *testing.T) {
	for _, tc := range []struct {
		mode   string
		status int
	}{{"gateway", 502}, {"gateway504", 504}, {"partial", 200}} {
		t.Run(tc.mode, func(t *testing.T) {
			f := fixtureForTest()
			f.profile.Proxy = tc.mode
			req := httptest.NewRequest("GET", "https://fixture/k8s/clusters/c-test/openapi/v2", nil)
			req.Header.Set("Authorization", "Bearer fixture-token")
			w := httptest.NewRecorder()
			f.serve(w, req)
			if w.Code != tc.status {
				t.Fatal("wrong injected status")
			}
			if tc.mode == "partial" && (w.Header().Get("Content-Length") != "2048" || w.Body.Len() != 128) {
				t.Fatal("partial response is not actually truncated")
			}
			req = httptest.NewRequest("GET", "https://fixture/direct/version", nil)
			req.Header.Set("Authorization", "Bearer fixture-token")
			w = httptest.NewRecorder()
			f.serve(w, req)
			if w.Body.String() != "target" {
				t.Fatal("proxy-only fault affected independent direct path")
			}
		})
	}
}
func TestAdminScopesNetemToFixtureEgressPort(t *testing.T) {
	f := fixtureForTest()
	var commands [][]string
	f.tc = func(_ context.Context, args ...string) ([]byte, error) {
		commands = append(commands, append([]string(nil), args...))
		return nil, nil
	}
	req := httptest.NewRequest("POST", "http://admin/netem", strings.NewReader(`{"loss":5}`))
	req.Header.Set("Authorization", "Bearer fixture-token")
	w := httptest.NewRecorder()
	f.admin(w, req)
	if w.Code != 204 {
		t.Fatal(w.Body.String())
	}
	all := ""
	for _, args := range commands {
		all += strings.Join(args, " ") + "\n"
	}
	if !strings.Contains(all, "dev eth0") || !strings.Contains(all, "sport 8443 0xffff") || !strings.Contains(all, "loss 5% seed 42") {
		t.Fatalf("unscoped fault setup: %s", all)
	}
	n := len(commands)
	req = httptest.NewRequest("POST", "http://admin/netem", strings.NewReader(`{"loss":100}`))
	req.Header.Set("Authorization", "Bearer fixture-token")
	w = httptest.NewRecorder()
	f.admin(w, req)
	if w.Code != 400 || len(commands) != n {
		t.Fatal("invalid profile ran tc")
	}
	req = httptest.NewRequest("POST", "http://admin/reset", nil)
	w = httptest.NewRecorder()
	f.admin(w, req)
	if w.Code != 403 || len(commands) != n {
		t.Fatal("unauthorized admin ran tc")
	}
}
func TestAdminRejectsInvalidBoundsAndDoesNotExposeToken(t *testing.T) {
	f := fixtureForTest()
	for _, body := range []string{`{"direct":"shell"}`, `{"delayMS":100000}`, `{"outageSeconds":100}`, `{"payloadBytes":100000000}`} {
		req := httptest.NewRequest("POST", "http://admin/profile", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer fixture-token")
		w := httptest.NewRecorder()
		f.admin(w, req)
		if w.Code != 400 {
			t.Fatal("unbounded fixture fault accepted")
		}
	}
	req := httptest.NewRequest("GET", "http://admin/stats", nil)
	req.Header.Set("Authorization", "Bearer fixture-token")
	w := httptest.NewRecorder()
	f.admin(w, req)
	if !json.Valid(w.Body.Bytes()) || strings.Contains(w.Body.String(), "fixture-token") {
		t.Fatal("invalid/secret-bearing fixture stats")
	}
}

func TestUpstreamKeepsExecUpgradeOnHTTP1(t *testing.T) {
	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 1 || r.Header.Get("Upgrade") != "SPDY/3.1" || r.Header.Get("Authorization") != "Bearer backend-token" {
			http.Error(w, "bad upgrade or credential forwarding", 400)
			return
		}
		w.WriteHeader(418)
	}))
	backend.EnableHTTP2 = true
	backend.StartTLS()
	defer backend.Close()
	raw := api.Config{CurrentContext: "default", Clusters: map[string]*api.Cluster{"c": {Server: backend.URL, CertificateAuthorityData: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: backend.Certificate().Raw})}}, AuthInfos: map[string]*api.AuthInfo{"u": {Token: "backend-token"}}, Contexts: map[string]*api.Context{"default": {Cluster: "c", AuthInfo: "u"}}}
	data, err := clientcmd.Write(raw)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "upstream.yaml")
	os.WriteFile(path, data, 0600)
	handler, err := upstream(path)
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewServer(handler)
	defer front.Close()
	req, _ := http.NewRequest("POST", front.URL+"/api/v1/namespaces/test/pods/collector/exec", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "SPDY/3.1")
	req.Header.Set("Authorization", "Bearer incoming-fixture-token")
	response, err := front.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != 418 {
		t.Fatalf("exec upgrade did not reach HTTP/1 backend: status %d", response.StatusCode)
	}
}

func TestManagementTargetUsesTheOtherRealCluster(t *testing.T) {
	f := fixtureForTest()
	req := httptest.NewRequest("GET", "https://fixture/management/version", nil)
	req.Header.Set("Authorization", "Bearer fixture-token")
	w := httptest.NewRecorder()
	f.serve(w, req)
	if w.Code != 200 || w.Body.String() != "source" {
		t.Fatal("management target did not route to independent second API backend")
	}
}

func TestDisconnectCanBeArmedAfterLogStreamStarts(t *testing.T) {
	f := fixtureForTest()
	f.source = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "first heartbeat\n")
		f.mu.Lock()
		f.profile.CutLog = true
		f.mu.Unlock()
		io.WriteString(w, "next heartbeat\n")
	})
	req := httptest.NewRequest("GET", "https://fixture/source/api/v1/namespaces/test/pods/source/log?follow=true", nil)
	req.Header.Set("Authorization", "Bearer fixture-token")
	aborted := false
	func() {
		defer func() {
			if recover() == http.ErrAbortHandler {
				aborted = true
			}
		}()
		f.serve(httptest.NewRecorder(), req)
	}()
	if !aborted || f.counts.Disconnects != 1 {
		t.Fatal("arming the fault did not interrupt the existing log stream")
	}
}
