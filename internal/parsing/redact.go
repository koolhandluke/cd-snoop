package parsing

import (
	"net/url"
	"regexp"
	"strings"
)

var urls = regexp.MustCompile(`https?://[^\s<>"'\\]+`)
var authorization = regexp.MustCompile(`(?i)(authorization["']?\s*[:=]\s*["']?)(?:bearer|basic)\s+[^\s,"';]+`)
var credentials = regexp.MustCompile(`(?i)((?:["']?)(?:access[_-]?token|refresh[_-]?token|id[_-]?token|token|password|passwd|secret|api[_-]?key|client[_-]?secret|cookie|set-cookie|authorization)(?:["']?)\s*[:=]\s*)("(?:[^"\\]|\\.)*"|'[^']*'|[^\s,;]+)`)
var bearer = regexp.MustCompile(`(?i)\b(bearer|basic)\s+[A-Za-z0-9_+/=.~-]+`)
var pem = regexp.MustCompile(`(?s)-----BEGIN [^-]*(?:PRIVATE KEY|CERTIFICATE)-----.*`)
var jwt = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b`)

// SafeEndpoint drops userinfo, query and fragment. It is metadata only: callers
// must still allowlist any destination before using it for a network probe.
func SafeEndpoint(s string) string {
	u, err := url.Parse(strings.TrimRight(s, ".,);]"))
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return ""
	}
	u.User = nil
	u.RawQuery = ""
	u.ForceQuery = false
	u.Fragment = ""
	return u.String()
}
func Redact(s string) string {
	s = pem.ReplaceAllString(s, "[REDACTED PEM]")
	s = urls.ReplaceAllStringFunc(s, func(v string) string {
		safe := SafeEndpoint(v)
		if safe == "" {
			return "[REDACTED URL]"
		}
		return safe
	})
	s = authorization.ReplaceAllString(s, "${1}[REDACTED]")
	s = credentials.ReplaceAllString(s, "${1}[REDACTED]")
	s = bearer.ReplaceAllString(s, "[REDACTED AUTH]")
	return jwt.ReplaceAllString(s, "[REDACTED JWT]")
}
