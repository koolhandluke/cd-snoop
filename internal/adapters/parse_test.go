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
