package adapters

import "testing"

func TestFormatsAndContinuationBoundaries(t *testing.T) {
	for _, platform := range []string{"spinnaker", "argocd"} {
		t.Run(platform, func(t *testing.T) {
			cases := []struct {
				input, msg, level string
				continuation      bool
			}{
				{`{"level":"error","message":"failed","error":"unexpected EOF"}`, "failed\nunexpected EOF", "error", false},
				{`time="2026-12-13T12:00:00Z" level=error msg="failed \"request\"" application=demo`, "failed \"request\"", "error", false},
				{"2026-12-13 12:00:00.000 ERROR 1 --- Clouddriver: failed", "2026-12-13 12:00:00.000 ERROR 1 --- Clouddriver: failed", "error", false},
				{"Caused by: error reading /openapi/v2", "Caused by: error reading /openapi/v2", "", true},
				{"java.net.SocketException: connection reset", "java.net.SocketException: connection reset", "", true},
				{"\tat client.call(Client.java:12)", "\tat client.call(Client.java:12)", "", true},
			}
			for _, tc := range cases {
				f := Parse(platform, tc.input)
				if f.Message != tc.msg || f.Level != tc.level || f.Continuation != tc.continuation {
					t.Errorf("input %q: %+v", tc.input, f)
				}
			}
		})
	}
}

func TestLocalSourceInformedFields(t *testing.T) {
	argo := Parse("argocd", `time="2026-12-13T12:00:00Z" level=error msg="Failed to get application from informer index" application=demo app-namespace=argocd project=default error="unexpected EOF"`)
	if argo.Application != "demo" || argo.Level != "error" {
		t.Fatal("Argo application context lost")
	}
	spin := Parse("spinnaker", "2026-12-13 12:00:00.000 WARN Error fetching metrics for account test-account: i/o timeout")
	if spin.TargetAlias != "test-account" || spin.Level != "warn" {
		t.Fatalf("Clouddriver account context lost: %+v", spin)
	}
	spin = Parse("spinnaker", `{"level":"ERROR","message":"failed","accountName":"test-account"}`)
	if spin.TargetAlias != "test-account" {
		t.Fatal("JSON accountName missing")
	}
}
