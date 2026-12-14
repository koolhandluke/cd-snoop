// Package matcher selects known failures using shared, case-insensitive YAML rules.
package matcher

import "strings"

type Rule struct {
	Name     string   `json:"name"`
	Category string   `json:"category"`
	Workflow string   `json:"workflow"`
	MatchAll []string `json:"matchAll"`
	MatchAny []string `json:"matchAny"`
}

func Match(r Rule, message string) bool {
	message = strings.ToLower(message)
	for _, p := range r.MatchAll {
		if !strings.Contains(message, strings.ToLower(p)) {
			return false
		}
	}
	if len(r.MatchAny) == 0 {
		return len(r.MatchAll) > 0
	}
	for _, p := range r.MatchAny {
		if strings.Contains(message, strings.ToLower(p)) {
			return true
		}
	}
	return false
}
