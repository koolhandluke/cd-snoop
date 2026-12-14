package matcher

import "testing"

func TestLiteralPatterns(t *testing.T) {
	r := Rule{MatchAll: []string{"/openapi/"}, MatchAny: []string{"TIMEOUT", "unexpected EOF"}}
	for _, tc := range []struct {
		s    string
		want bool
	}{{"GET /openapi/v2 timeout", true}, {"GET /OPENAPI/v3 unexpected EOF", true}, {"application timeout", false}, {"GET /openapi/v2 succeeded", false}} {
		if Match(r, tc.s) != tc.want {
			t.Errorf("unexpected match for %q", tc.s)
		}
	}
	if Match(Rule{}, "anything") {
		t.Fatal("empty rule matches")
	}
	if !Match(Rule{MatchAll: []string{"[literal]"}}, "[literal]") {
		t.Fatal("literal pattern treated as regex")
	}
}
